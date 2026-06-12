package main

import (
	"context"
	"log"
	"time"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "momentum-group")
	defer consumer.Close()

	ctx := context.Background()

	var assets []models.Asset
	if err := database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`); err != nil {
		log.Fatalf("failed to load assets: %v", err)
	}

	// backfill all historical dates first
	backfill(ctx, database, assets)

	// then listen for daily triggers
	log.Println("momentum service listening on normalized-series...")
	seen := map[string]bool{}

	for {
		var ret models.Return
		key, err := consumer.Decode(ctx, &ret)
		if err != nil {
			log.Printf("decode error: %v", err)
			continue
		}

		seen[key] = true
		if len(seen) < len(assets) {
			continue
		}

		log.Println("live trigger — computing signals...")
		runSignalPass(ctx, database, assets, time.Now().UTC().Truncate(24*time.Hour))
		seen = map[string]bool{}
	}
}

func backfill(ctx context.Context, db_ *sqlx.DB, assets []models.Asset) {
	log.Println("starting momentum backfill...")

	var dates []time.Time
	if err := db_.SelectContext(ctx, &dates,
		`SELECT DISTINCT time FROM returns ORDER BY time ASC`,
	); err != nil {
		log.Fatalf("failed to load dates: %v", err)
	}

	// need at least 252 days of history before computing signals
	if len(dates) < 252 {
		log.Println("not enough history for backfill yet")
		return
	}

	for di, date := range dates {
		if di < 252 {
			continue
		}
		runSignalPass(ctx, db_, assets, date)
		if di%50 == 0 {
			log.Printf("  backfilled up to %s (%d/%d)", date.Format("2006-01-02"), di, len(dates))
		}
	}
	log.Println("momentum backfill complete")
}

func runSignalPass(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, date time.Time) {
	type assetData struct {
		asset   models.Asset
		prices  []float64
		returns []float64
	}

	data := make([]assetData, 0, len(assets))

	for _, a := range assets {
		var closes []struct {
			Close float64 `db:"close"`
		}
		if err := db_.SelectContext(ctx, &closes,
			`SELECT close FROM prices
			 WHERE asset_id = $1 AND time <= $2
			 ORDER BY time ASC`, a.ID, date,
		); err != nil {
			continue
		}

		var rets []struct {
			LogReturn float64 `db:"log_return"`
		}
		if err := db_.SelectContext(ctx, &rets,
			`SELECT log_return FROM returns
			 WHERE asset_id = $1 AND time <= $2
			 ORDER BY time ASC`, a.ID, date,
		); err != nil {
			continue
		}

		if len(closes) < 252 || len(rets) < 252 {
			continue
		}

		prices := make([]float64, len(closes))
		for i, c := range closes {
			prices[i] = c.Close
		}
		returns := make([]float64, len(rets))
		for i, r := range rets {
			returns[i] = r.LogReturn
		}

		data = append(data, assetData{a, prices, returns})
	}

	if len(data) == 0 {
		return
	}

	trendRaw := make([]float64, len(data))
	momentumRaw := make([]float64, len(data))
	volRaw := make([]float64, len(data))

	for i, d := range data {
		trendRaw[i] = trendScore(d.prices)
		momentumRaw[i] = momentumScore(d.prices)
		volRaw[i] = volRegime(d.returns)
	}

	trendZ := crossSectionalZscore(trendRaw)
	momentumZ := crossSectionalZscore(momentumRaw)
	volZ := crossSectionalZscore(volRaw)

	for i, d := range data {
		signals := []models.Signal{
			{date, d.asset.ID, "trend", trendRaw[i], trendZ[i]},
			{date, d.asset.ID, "momentum", momentumRaw[i], momentumZ[i]},
			{date, d.asset.ID, "vol_regime", volRaw[i], volZ[i]},
		}
		for _, s := range signals {
			db_.ExecContext(ctx, `
				INSERT INTO signals (time, asset_id, signal_type, value, normalized)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (time, asset_id, signal_type) DO UPDATE
				SET value = EXCLUDED.value, normalized = EXCLUDED.normalized
			`, s.Time, s.AssetID, s.SignalType, s.Value, s.Normalized)
		}
	}
}
