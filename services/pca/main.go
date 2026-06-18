package main

import (
	"context"
	"fmt"
	"log"
	"sort"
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
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "pca-group")
	defer consumer.Close()

	ctx := context.Background()

	var assets []models.Asset
	database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	for _, w := range []int{20, 60, 252} {
		runPCAPass(ctx, database, w)
	}

	log.Println("PCA service listening on normalized-series...")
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
			runPCAPass(ctx, database, w)
		}
		seen = map[string]bool{}
	}
}

func runPCAPass(ctx context.Context, db_ *sqlx.DB, windowDays int) {
	log.Printf("running PCA (window=%dd)...", windowDays)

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
			ORDER BY time ASC, asset_a_id, asset_b_id
		`, windowDays); err != nil {
		log.Printf("error loading correlations: %v", err)
		return
	}

	if len(rows) == 0 {
		return
	}

	pairKeySet := map[string]bool{}
	var pairKeys []string
	for _, r := range rows {
		k := pairKey(r.AssetAID, r.AssetBID)
		if !pairKeySet[k] {
			pairKeys = append(pairKeys, k)
			pairKeySet[k] = true
		}
	}
	sort.Strings(pairKeys)

	type dayEntry struct {
		date   time.Time
		values map[string]float64
	}
	dayMap := map[time.Time]*dayEntry{}
	for _, r := range rows {
		d := r.Time.Truncate(24 * time.Hour)
		if dayMap[d] == nil {
			dayMap[d] = &dayEntry{
				date:   d,
				values: map[string]float64{},
			}
		}
		k := pairKey(r.AssetAID, r.AssetBID)
		dayMap[d].values[k] = r.ZScore
	}
	var dates []time.Time
	for d := range dayMap {
		dates = append(dates, d)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i].Before(dates[j]) })

	minPairs := len(pairKeys) / 2
	var matrix [][]float64
	var validDates []time.Time

	for _, d := range dates {
		entry := dayMap[d]
		if len(entry.values) < minPairs {
			continue
		}
		row := make([]float64, len(pairKeys))
		for i, k := range pairKeys {
			row[i] = entry.values[k]
		}
		matrix = append(matrix, row)
		validDates = append(validDates, d)
	}
	if len(matrix) < 10 {
		log.Printf("not enough data for PCA (%d days)", len(matrix))
		return
	}

	projected, explainedVar, _ := runPCA(matrix)
	log.Printf("PCA variance explained: PC1=%.1f%% PC2=%.1f%%",
		explainedVar[0]*100, explainedVar[1]*100)

	// load cluster assignments for coloring
	clusterMap := map[time.Time]int{}
	type clusterRow struct {
		Time      time.Time `db:"time"`
		ClusterID int       `db:"cluster_id"`
	}
	var clusters []clusterRow
	db_.SelectContext(ctx, &clusters, `
			SELECT time, cluster_id FROM regime_clusters
			WHERE window_days = $1
		`, windowDays)
	for _, c := range clusters {
		clusterMap[c.Time.Truncate(24*time.Hour)] = c.ClusterID
	}
	db_.ExecContext(ctx, `
			DELETE FROM pca_points WHERE window_days = $1
		`, windowDays)

	for i, d := range validDates {
		clusterID := clusterMap[d]
		db_.ExecContext(ctx, `
				INSERT INTO pca_points (time, window_days, pc1, pc2, cluster_id)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (time, window_days) DO UPDATE
				SET pc1 = EXCLUDED.pc1, pc2 = EXCLUDED.pc2,
				    cluster_id = EXCLUDED.cluster_id
			`, d, windowDays, projected[i][0], projected[i][1], clusterID)
	}

	// store explained variance
	db_.ExecContext(ctx, `
			INSERT INTO pca_variance (window_days, pc1_variance, pc2_variance)
			VALUES ($1, $2, $3)
			ON CONFLICT (window_days) DO UPDATE
			SET pc1_variance = EXCLUDED.pc1_variance,
			    pc2_variance = EXCLUDED.pc2_variance
		`, windowDays, explainedVar[0], explainedVar[1])

	log.Printf("✓ PCA complete: %d points stored (%dd window)", len(validDates), windowDays)
}

func pairKey(a, b int) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("%d_%d", a, b)
}
