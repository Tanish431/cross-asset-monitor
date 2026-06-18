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

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "changepoint-group")
	defer consumer.Close()

	ctx := context.Background()

	var assets []models.Asset
	database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	// run on startup
	for _, w := range []int{20, 60, 252} {
		runChangepointPass(ctx, database, assets, w)
	}

	log.Println("change-point service listening on normalized-series...")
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
		seen[key] = true
		if len(seen) < len(assets) {
			continue
		}
		for _, w := range []int{20, 60, 252} {
			runChangepointPass(ctx, database, assets, w)
		}
		seen = map[string]bool{}
	}
}

func runChangepointPass(ctx context.Context, db_ *sqlx.DB, asseets []models.Asset, windowDays int) {
	log.Printf("running change-point detection (window=%dd)...", windowDays)

	type corrRow struct {
		Time     time.Time `db:"time"`
		AssetAID int       `db:"asset_a_id"`
		AssetBID int       `db:"asset_b_id"`
		ZScore   float64   `db:"zscore"`
	}

	var rows []corrRow
	if err := db_.SelectContext(ctx, &rows, `
		SELECT time, asset_a_id, asset_b_id, COALESCE(zscore, 0) as zscore
		FROM correlations
		WHERE window_days = $1
		ORDER BY asset_a_id, asset_b_id, time ASC
	`, windowDays); err != nil {
		log.Printf("error loading correlations: %v", err)
		return
	}

	type pairKey struct{ a, b int }
	type pairData struct {
		dates   []time.Time
		zscores []float64
	}

	pairs := map[pairKey]*pairData{}
	for _, r := range rows {
		k := pairKey{r.AssetAID, r.AssetBID}
		if pairs[k] == nil {
			pairs[k] = &pairData{}
		}
		pairs[k].dates = append(pairs[k].dates, r.Time)
		pairs[k].zscores = append(pairs[k].zscores, r.ZScore)
	}

	now := time.Now().UTC()
	totalCP := 0

	// clear old change points for this window
	db_.ExecContext(ctx, `
		DELETE FROM change_points WHERE window_days = $1
	`, windowDays)

	for k, pd := range pairs {
		if len(pd.zscores) < 30 {
			continue
		}
		sigma := stddev(pd.zscores)
		penalty := adaptivePenalty(len(pd.zscores), sigma)

		cpIndices := pelt(pd.zscores, penalty)
		if len(cpIndices) == 0 {
			continue
		}

		for _, idx := range cpIndices {
			lookback := 20
			start := idx - lookback
			if start < 0 {
				start = 0
			}
			end := idx + lookback
			if end > len(pd.zscores) {
				end = len(pd.zscores)
			}

			before := segmentMean(pd.zscores, start, idx)
			after := segmentMean(pd.zscores, idx, end)
			magnitude := math.Abs(after - before)

			if magnitude < 0.8 {
				continue // too small to be meaningful
			}

			cp := models.ChangePoint{
				DetectedAt:   now,
				AssetAID:     k.a,
				AssetBID:     k.b,
				WindowDays:   windowDays,
				ChangeDate:   pd.dates[idx],
				ZScoreBefore: before,
				ZScoreAfter:  after,
				Magnitude:    magnitude,
			}

			db_.ExecContext(ctx, `
				INSERT INTO change_points
				(detected_at, asset_a_id, asset_b_id, window_days,
				 change_date, zscore_before, zscore_after, magnitude)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
			`, cp.DetectedAt, cp.AssetAID, cp.AssetBID, cp.WindowDays,
				cp.ChangeDate, cp.ZScoreBefore, cp.ZScoreAfter, cp.Magnitude)

			totalCP++
		}
	}
	log.Printf("✓ change-point detection complete — %d breakpoints found (%dd window)", totalCP, windowDays)
}
