package main

import (
	"context"
	"log"
	"math"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

var lags = func() []int {
	l := make([]int, 21)
	for i := range l {
		l[i] = i - 20
	}
	return l
}()

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "leadlag-group")
	defer consumer.Close()

	ctx := context.Background()

	backfill(ctx, database)

	log.Println("lead-lag service listening on normalized-series...")

	var assets []models.Asset
	database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)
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

		log.Println("computing lead-lag relationships...")
		runLeadLagPass(ctx, database, assets, time.Now().UTC().Truncate(24*time.Hour))
		seen = map[string]bool{}
	}
}

func backfill(ctx context.Context, db_ *sqlx.DB) {
	log.Println("starting lead-lag backfill...")

	var assets []models.Asset
	db_.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	// only compute for the latest date — lead-lag is stable, no need for full history
	var latest time.Time
	db_.QueryRowContext(ctx, `SELECT MAX(time) FROM returns`).Scan(&latest)

	if latest.IsZero() {
		log.Println("no returns data yet")
		return
	}

	runLeadLagPass(ctx, db_, assets, latest.Truncate(24*time.Hour))
	log.Println("lead-lag backfill complete")
}

func runLeadLagPass(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, date time.Time) {
	type retRow struct {
		AssetID   int       `db:"asset_id"`
		Time      time.Time `db:"time"`
		LogReturn float64   `db:"log_return"`
	}
	var rows []retRow
	db_.SelectContext(ctx, &rows, `
		SELECT asset_id, time, log_return FROM returns 
		WHERE time <= $1 ORDER BY asset_id, time ASC 
	`, date)

	assetReturns := map[int][]float64{}
	for _, r := range rows {
		assetReturns[r.AssetID] = append(assetReturns[r.AssetID], r.LogReturn)
	}

	computed := 0
	for i := 0; i < len(assets); i++ {
		for j := i + 1; j < len(assets); j++ {
			a := assets[i]
			b := assets[j]

			xa := assetReturns[a.ID]
			xb := assetReturns[b.ID]

			if len(xa) < 60 || len(xb) < 60 {
				continue
			}

			// use last 252 days for stability
			window := 252
			if len(xa) > window {
				xa = xa[len(xa)-window:]
			}
			if len(xb) > window {
				xb = xb[len(xb)-window:]
			}

			// trim to same length
			minLen := len(xa)
			if len(xb) < minLen {
				minLen = len(xb)
			}
			xa = xa[len(xa)-minLen:]
			xb = xb[len(xb)-minLen:]

			for _, lag := range lags {
				corr := laggedCorrelation(xa, xb, lag)
				if math.IsNaN(corr) {
					continue
				}
				db_.ExecContext(ctx, `
					INSERT INTO lead_lag (time, asset_a_id, asset_b_id, lag_days, correlation)
					VALUES ($1, $2, $3, $4, $5)
					ON CONFLICT (time, asset_a_id, asset_b_id, lag_days) DO UPDATE
					SET correlation = EXCLUDED.correlation
				`, date, a.ID, b.ID, lag, corr)

				computed++
			}
		}
	}
	log.Printf("✓ lead-lag computed: %d pair-lag combinations", computed)
}

func laggedCorrelation(xa, xb []float64, lag int) float64 {
	n := len(xa)
	absLag := lag
	if absLag < 0 {
		absLag = -absLag
	}
	if absLag >= n {
		return 0
	}

	var a, b []float64
	if lag < 0 {
		// A leads B: correlate xa[0:n-lag] with xb[lag:n]
		a = xa[:n-absLag]
		b = xb[absLag:]
	} else if lag > 0 {
		// B leads A: correlate xa[lag:n] with xb[0:n-lag]
		a = xa[absLag:]
		b = xb[:n-absLag]
	} else {
		a = xa
		b = xb
	}

	return pearson(a, b)
}

func pearson(x, y []float64) float64 {
	n := len(x)
	if n < 2 || n != len(y) {
		return 0
	}
	var sumX, sumY, sumXY, sumX2, sumY2 float64
	for i := 0; i < n; i++ {
		sumX += x[i]
		sumY += y[i]
		sumXY += x[i] * y[i]
		sumX2 += x[i] * x[i]
		sumY2 += y[i] * y[i]
	}
	fn := float64(n)
	num := fn*sumXY - sumX*sumY
	den := math.Sqrt((fn*sumX2 - sumX*sumX) * (fn*sumY2 - sumY*sumY))
	if den == 0 {
		return 0
	}
	return num / den
}
