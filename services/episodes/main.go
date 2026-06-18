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

const minGapDays = 5

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "episodes-group")
	defer consumer.Close()

	ctx := context.Background()

	var assets []models.Asset
	database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	for _, w := range []int{20, 60, 252} {
		buildEpisodes(ctx, database, w)
	}

	log.Println("episode service listening on normalized-series...")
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
		for _, w := range []int{20, 60, 252} {
			buildEpisodes(ctx, database, w)
		}
		seen = map[string]bool{}
	}
}

func buildEpisodes(ctx context.Context, db_ *sqlx.DB, windowDays int) {
	log.Printf("building anomaly episodes (window=%dd)...", windowDays)

	type corrRow struct {
		Time     time.Time `db:"time"`
		AssetAID int       `db:"asset_a_id"`
		AssetBID int       `db:"asset_b_id"`
		ZScore   float64   `db:"zscore"`
	}

	var rows []corrRow
	if err := db_.SelectContext(ctx, &rows, `
		SELECT time, asset_a_id, asset_b_id, zscore
		FROM correlations
		WHERE window_days = $1
		  AND ABS(zscore) > 2.0
		ORDER BY asset_a_id, asset_b_id, time ASC
	`, windowDays); err != nil {
		log.Printf("error loading correlations: %v", err)
		return
	}

	type pairKey struct{ a, b int }
	pairRows := map[pairKey][]corrRow{}
	for _, r := range rows {
		k := pairKey{r.AssetAID, r.AssetBID}
		pairRows[k] = append(pairRows[k], r)
	}

	db_.ExecContext(ctx, `
		DELETE FROM anomaly_episode WHERE window_days = $1
	`, windowDays)

	totalEpisodes := 0

	for k, prows := range pairRows {
		if len(prows) == 0 {
			continue
		}

		episodes := []models.AnomalyEpisode{}
		current := models.AnomalyEpisode{
			AssetAID:     k.a,
			AssetBID:     k.b,
			WindowDays:   windowDays,
			EpisodeStart: prows[0].Time,
			EpisodeEnd:   prows[0].Time,
			PeakZScore:   prows[0].ZScore,
		}

		for i := 1; i < len(prows); i++ {
			gap := prows[i].Time.Sub(prows[i-1].Time)
			gapDays := int(gap.Hours() / 24)

			if gapDays <= minGapDays {
				// same episode — extend it
				current.EpisodeEnd = prows[i].Time
				if math.Abs(prows[i].ZScore) > math.Abs(current.PeakZScore) {
					current.PeakZScore = prows[i].ZScore
				}
			} else {
				// gap too large — save current episode, start new one
				current.DurationDays = int(
					current.EpisodeEnd.Sub(current.EpisodeStart).Hours()/24,
				) + 1
				episodes = append(episodes, current)
				current = models.AnomalyEpisode{
					AssetAID:     k.a,
					AssetBID:     k.b,
					WindowDays:   windowDays,
					EpisodeStart: prows[i].Time,
					EpisodeEnd:   prows[i].Time,
					PeakZScore:   prows[i].ZScore,
				}
			}
		}

		current.DurationDays = int(
			current.EpisodeEnd.Sub(current.EpisodeStart).Hours()/24,
		) + 1
		episodes = append(episodes, current)

		for _, ep := range episodes {
			db_.ExecContext(ctx, `
				INSERT INTO anomaly_episodes
				(asset_a_id, asset_b_id, window_days, episode_start,
				 episode_end, peak_zscore, duration_days)
				VALUES ($1,$2,$3,$4,$5,$6,$7)
				ON CONFLICT (asset_a_id, asset_b_id, window_days, episode_start)
				DO UPDATE SET
					episode_end   = EXCLUDED.episode_end,
					peak_zscore   = EXCLUDED.peak_zscore,
					duration_days = EXCLUDED.duration_days
			`, ep.AssetAID, ep.AssetBID, ep.WindowDays,
				ep.EpisodeStart, ep.EpisodeEnd,
				ep.PeakZScore, ep.DurationDays)
			totalEpisodes++
		}
	}
	log.Printf("✓ %d episodes built (%dd window)", totalEpisodes, windowDays)
}
