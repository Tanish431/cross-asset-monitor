package main

import (
	"context"
	"log"
	"math"
	"sort"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

var horizons = []int{5, 10, 20}

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "regime-events", "forwardreturns-group")
	defer consumer.Close()

	ctx := context.Background()

	// backfill on startup
	backfill(ctx, database)

	log.Println("forward returns service listening on regime-events...")
	for {
		var event models.RegimeEvent
		if _, err := consumer.Decode(ctx, &event); err != nil {
			log.Printf("decode error: %v", err)
			continue
		}
		log.Printf("computing forward returns for %s/%s", event.SymbolA, event.SymbolB)
		computeForPair(ctx, database, event.SymbolA, event.SymbolB, event.WindowDays)
	}
}

func backfill(ctx context.Context, db_ *sqlx.DB) {
	log.Println("starting forward returns backfill...")

	// load pairs from episodes table — not raw correlations
	type pair struct {
		SymbolA    string `db:"symbol_a"`
		SymbolB    string `db:"symbol_b"`
		WindowDays int    `db:"window_days"`
	}
	var pairs []pair
	err := db_.SelectContext(ctx, &pairs, `
		SELECT DISTINCT a.symbol as symbol_a, b.symbol as symbol_b, ae.window_days
		FROM anomaly_episodes ae
		JOIN assets a ON a.id = ae.asset_a_id
		JOIN assets b ON b.id = ae.asset_b_id
		ORDER BY symbol_a, symbol_b, window_days
	`)
	if err != nil || len(pairs) == 0 {
		log.Println("no episodes found — run episodes service first")
		return
	}

	log.Printf("computing forward returns for %d pair-windows...", len(pairs))
	for _, p := range pairs {
		computeForPair(ctx, db_, p.SymbolA, p.SymbolB, p.WindowDays)
	}
	log.Println("forward returns backfill complete")
}

func computeForPair(ctx context.Context, db_ *sqlx.DB, symbolA, symbolB string, windowDays int) {
	// use episode start dates only — one signal per episode
	type episodeRow struct {
		EpisodeStart time.Time `db:"episode_start"`
		AssetAID     int       `db:"asset_a_id"`
		AssetBID     int       `db:"asset_b_id"`
	}
	var episodes []episodeRow
	err := db_.SelectContext(ctx, &episodes, `
		SELECT ae.episode_start, ae.asset_a_id, ae.asset_b_id
		FROM anomaly_episodes ae
		JOIN assets a ON a.id = ae.asset_a_id
		JOIN assets b ON b.id = ae.asset_b_id
		WHERE a.symbol = $1 AND b.symbol = $2
		  AND ae.window_days = $3
		ORDER BY ae.episode_start ASC
	`, symbolA, symbolB, windowDays)
	if err != nil || len(episodes) == 0 {
		return
	}

	assetAID := episodes[0].AssetAID
	assetBID := episodes[0].AssetBID

	var allAssets []models.Asset
	db_.SelectContext(ctx, &allAssets, `SELECT * FROM assets ORDER BY id`)

	priceMap := map[int]map[time.Time]float64{}
	for _, a := range allAssets {
		var rows []struct {
			Time  time.Time `db:"time"`
			Close float64   `db:"close"`
		}
		db_.SelectContext(ctx, &rows,
			`SELECT time, close FROM prices WHERE asset_id = $1 ORDER BY time ASC`, a.ID)
		priceMap[a.ID] = map[time.Time]float64{}
		for _, r := range rows {
			priceMap[a.ID][r.Time.Truncate(24*time.Hour)] = r.Close
		}
	}

	for _, triggeredID := range []int{assetAID, assetBID} {
		prices := priceMap[triggeredID]

		var dates []time.Time
		for d := range prices {
			dates = append(dates, d)
		}
		sort.Slice(dates, func(i, j int) bool { return dates[i].Before(dates[j]) })

		dateIdx := map[time.Time]int{}
		for i, d := range dates {
			dateIdx[d] = i
		}

		for _, horizon := range horizons {
			var fwdReturns []float64

			for _, ep := range episodes {
				evDate := ep.EpisodeStart.Truncate(24 * time.Hour)
				idx, ok := dateIdx[evDate]
				if !ok {
					continue
				}
				futureIdx := idx + horizon
				if futureIdx >= len(dates) {
					continue
				}
				entryPrice := prices[evDate]
				exitPrice := prices[dates[futureIdx]]
				if entryPrice <= 0 {
					continue
				}
				ret := math.Log(exitPrice / entryPrice)
				fwdReturns = append(fwdReturns, ret)
			}

			if len(fwdReturns) < 2 {
				continue
			}

			fr := models.ForwardReturn{
				TriggeredAsset: triggeredID,
				HorizonDays:    horizon,
				WindowDays:     windowDays,
				AvgReturn:      mean(fwdReturns),
				MedianReturn:   medianF(fwdReturns),
				WinRate:        winRateF(fwdReturns),
				SampleCount:    len(fwdReturns),
			}

			db_.ExecContext(ctx, `
				INSERT INTO forward_returns
				(triggered_asset, horizon_days, window_days,
				 avg_return, median_return, win_rate, sample_count)
				VALUES ($1,$2,$3,$4,$5,$6,$7)
				ON CONFLICT (triggered_asset, horizon_days, window_days) DO UPDATE SET
					avg_return    = (forward_returns.avg_return * forward_returns.sample_count
					                 + EXCLUDED.avg_return * EXCLUDED.sample_count)
					                / (forward_returns.sample_count + EXCLUDED.sample_count),
					win_rate      = (forward_returns.win_rate * forward_returns.sample_count
					                 + EXCLUDED.win_rate * EXCLUDED.sample_count)
					                / (forward_returns.sample_count + EXCLUDED.sample_count),
					sample_count  = forward_returns.sample_count + EXCLUDED.sample_count,
					median_return = EXCLUDED.median_return
			`, fr.TriggeredAsset, fr.HorizonDays, fr.WindowDays,
				fr.AvgReturn, fr.MedianReturn, fr.WinRate, fr.SampleCount)
		}
	}

	log.Printf("✓ forward returns: %s/%s %dd (%d episodes)",
		symbolA, symbolB, windowDays, len(episodes))
}
func medianF(s []float64) float64 {
	c := make([]float64, len(s))
	copy(c, s)
	sort.Float64s(c)
	n := len(c)
	if n%2 == 0 {
		return (c[n/2-1] + c[n/2]) / 2
	}
	return c[n/2]
}
func mean(s []float64) float64 {
	var sum float64
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s))
}
func winRateF(s []float64) float64 {
	var wins int
	for _, v := range s {
		if v > 0 {
			wins++
		}
	}
	return float64(wins) / float64(len(s))
}
