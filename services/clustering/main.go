package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"time"

	_ "github.com/lib/pq"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

const K = 4
const maxIter = 100

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "clustering-group")
	defer consumer.Close()

	ctx := context.Background()

	for _, w := range []int{20, 60, 252} {
		runClustering(ctx, database, w)
	}

	log.Println("clustering service listening on correlation-results...")

	var assets []models.Asset
	database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	for {
		var msg struct{}
		if _, err := consumer.Decode(ctx, &msg); err != nil {
			log.Printf("decode error: %v", err)
			continue
		}
		for _, w := range []int{20, 60, 252} {
			runClustering(ctx, database, w)
		}
	}
}

func runClustering(ctx context.Context, db_ *sqlx.DB, windowDays int) {
	log.Printf("running K-Means clustering (k=%d, window=%dd)...", K, windowDays)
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

	type dayEntry struct {
		date   time.Time
		values map[string]float64
	}

	dayMap := map[time.Time]*dayEntry{}
	var pairKeys []string
	pairKeySet := map[string]bool{}

	for _, r := range rows {
		d := r.Time.Truncate(24 * time.Hour)
		if _, ok := dayMap[d]; !ok {
			dayMap[d] = &dayEntry{date: d, values: map[string]float64{}}
		}
		key := pairKey(r.AssetAID, r.AssetBID)
		dayMap[d].values[key] = r.ZScore
		if !pairKeySet[key] {
			pairKeys = append(pairKeys, key)
			pairKeySet[key] = true
		}
	}
	sort.Strings(pairKeys)
	var dates []time.Time
	for d := range dayMap {
		dates = append(dates, d)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i].Before(dates[j]) })

	data := make([]vector, 0, len(dates))
	validDates := []time.Time{}
	for _, d := range dates {
		entry := dayMap[d]
		if len(entry.values) < len(pairKeys)/2 {
			continue // skip sparse days
		}
		vec := make(vector, len(pairKeys))
		for i, k := range pairKeys {
			vec[i] = entry.values[k]
		}
		data = append(data, vec)
		validDates = append(validDates, d)
	}
	if len(data) < K*3 {
		log.Printf("not enough data for clustering (%d days)", len(data))
		return
	}

	var bestAssignments []int
	var bestCentroids []vector
	bestInertia := -1.0

	for attempt := 0; attempt < 5; attempt++ {
		assignments, centroids := kMeans(data, K, maxIter)
		inertia := computeInertia(data, assignments, centroids)
		if bestInertia < 0 || inertia < bestInertia {
			bestInertia = inertia
			bestAssignments = assignments
			bestCentroids = centroids
		}
	}
	// sort clusters so 0=calmest, K-1=most stressed
	bestAssignments = sortClusterByAvgZscore(bestAssignments, bestCentroids, K)

	// recompute centroids after remapping for correct labeling
	dim := len(pairKeys)
	newCentroids := make([]vector, K)
	counts := make([]int, K)
	for c := range newCentroids {
		newCentroids[c] = make(vector, dim)
	}
	for i, a := range bestAssignments {
		counts[a]++
		for d, v := range data[i] {
			newCentroids[a][d] += v
		}
	}
	for c := range newCentroids {
		if counts[c] > 0 {
			for d := range newCentroids[c] {
				newCentroids[c][d] /= float64(counts[c])
			}
		}
	}

	// store cluster assignments
	for i, date := range validDates {
		db_.ExecContext(ctx, `
			INSERT INTO regime_clusters (time, cluster_id, window_days)
			VALUES ($1, $2, $3)
			ON CONFLICT (time, window_days) DO UPDATE
			SET cluster_id = EXCLUDED.cluster_id
		`, date, bestAssignments[i], windowDays)
	}

	// store cluster profiles
	for c := 0; c < K; c++ {
		label, desc := labelCluster(newCentroids[c], pairKeys)
		var avgZ float64
		for _, v := range newCentroids[c] {
			if v < 0 {
				avgZ -= v
			} else {
				avgZ += v
			}
		}
		avgZ /= float64(len(newCentroids[c]))

		db_.ExecContext(ctx, `
			INSERT INTO cluster_profiles (cluster_id, window_days, label, description, avg_zscore, sample_count)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (cluster_id, window_days) DO UPDATE
			SET label = EXCLUDED.label,
			    description = EXCLUDED.description,
			    avg_zscore = EXCLUDED.avg_zscore,
			    sample_count = EXCLUDED.sample_count
		`, c, windowDays, label, desc, avgZ, counts[c])

		log.Printf("  cluster %d [%s]: %d days, avg|z|=%.2f", c, label, counts[c], avgZ)
	}

	log.Printf("✓ clustering complete for %dd window", windowDays)
}

func pairKey(a, b int) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("%d_%d", a, b)
}

func computeInertia(data []vector, assignments []int, centroids []vector) float64 {
	var inertia float64
	for i, point := range data {
		d := euclidean(point, centroids[assignments[i]])
		inertia += d * d
	}
	return inertia
}
