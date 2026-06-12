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

	// load all pairs that have ever had a regime event
	type pair struct {
		SymbolA    string `db:"symbol_a"`
		SymbolB    string `db:"symbol_b"`
		WindowDays int    `db:"window_days"`
	}
	var pairs []pair
	err := db_.SelectContext(ctx, &pairs, `
		SELECT DISTINCT a.symbol as symbol_a, b.symbol as symbol_b, c.window_days
		FROM correlations c
		JOIN assets a ON a.id = c.asset_a_id
		JOIN assets b ON b.id = c.asset_b_id
		WHERE ABS(c.zscore) > 2.0
		ORDER BY symbol_a, symbol_b, window_days
	`)
	if err != nil {
		log.Fatalf("failed to load pairs: %v", err)
	}

	log.Printf("computing forward returns for %d anomalous pairs...", len(pairs))
	for _, p := range pairs {
		computeForPair(ctx, db_, p.SymbolA, p.SymbolB, p.WindowDays)
	}
	log.Println("forward returns backfill complete")
}

func computeForPair(ctx context.Context, db_ *sqlx.DB, symbolA, symbolB string, windowDays int) {
	type eventRow struct {
		Time     time.Time `db:"time"`
		AssetAID int       `db:"asset_a_id"`
		AssetBID int       `db:"asset_b_id"`
		ZScore   float64   `db:"zscore"`
	}
	var events []eventRow
	err := db_.SelectContext(ctx, &events, `
		SELECT c.time, c.asset_a_id, c.asset_b_id, c.zscore
		FROM correlations c
		JOIN assets a ON a.id = c.asset_a_id
		JOIN assets b ON b.id = c.asset_b_id
		WHERE a.symbol = $1 AND b.symbol = $2
		  AND c.window_days = $3
		  AND ABS(c.zscore) > 2.0
		ORDER BY c.time ASC
	`, symbolA, symbolB, windowDays)
	if err != nil || len(events) == 0 {
		return
	}

	assetAID := events[0].AssetAID
	assetBID := events[0].AssetBID

	var allAssets []models.Asset
	db_.SelectContext(ctx, &allAssets, `SELECT * FROM assets ORDER BY id`)

	// load prices for every asset into a map: assetID → time → close
	priceMap := map[int]map[time.Time]float64{}
	for _, a := range allAssets {
		var rows []struct {
			Time  time.Time `db:"time"`
			Close float64   `db:"close"`
		}
		db_.SelectContext(ctx, &rows,
			`SELECT time, close FROM prices WHERE asset_id = $1 ORDER BY time ASC`, a.ID,
		)
		priceMap[a.ID] = map[time.Time]float64{}
		for _, r := range rows {
			priceMap[a.ID][r.Time.Truncate(24*time.Hour)] = r.Close
		}
	}

	for _, triggeredID := range []int{assetAID, assetBID} {
		prices := priceMap[triggeredID]

		// collect sorted dates for this asset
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

			for _, ev := range events {
				evDate := ev.Time.Truncate(24 * time.Hour)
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

			if len(fwdReturns) < 3 {
				continue
			}

			avg := mean(fwdReturns)
			median := medianF(fwdReturns)
			winRate := winRateF(fwdReturns)

			fr := models.ForwardReturn{
				Time:           time.Now().UTC().Truncate(24 * time.Hour),
				AssetAID:       assetAID,
				AssetBID:       assetBID,
				WindowDays:     windowDays,
				TriggeredAsset: triggeredID,
				HorizonDays:    horizon,
				AvgReturn:      avg,
				MedianReturn:   median,
				WinRate:        winRate,
				SampleCount:    len(fwdReturns),
			}

			db_.ExecContext(ctx, `
				INSERT INTO forward_returns
				(time, asset_a_id, asset_b_id, window_days, triggered_asset, horizon_days,
				 avg_return, median_return, win_rate, sample_count)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
				ON CONFLICT (time, asset_a_id, asset_b_id, window_days, triggered_asset, horizon_days)
				DO UPDATE SET
					avg_return    = EXCLUDED.avg_return,
					median_return = EXCLUDED.median_return,
					win_rate      = EXCLUDED.win_rate,
					sample_count  = EXCLUDED.sample_count
			`, fr.Time, fr.AssetAID, fr.AssetBID, fr.WindowDays,
				fr.TriggeredAsset, fr.HorizonDays,
				fr.AvgReturn, fr.MedianReturn, fr.WinRate, fr.SampleCount,
			)
		}
	}
	log.Printf("✓ forward returns computed for %s/%s %dd", symbolA, symbolB, windowDays)
}

func mean(s []float64) float64 {
	var sum float64
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s))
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

func winRateF(s []float64) float64 {
	var wins int
	for _, v := range s {
		if v > 0 {
			wins++
		}
	}
	return float64(wins) / float64(len(s))
}
