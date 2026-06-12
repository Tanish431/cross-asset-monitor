package main

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

var windows = []int{20, 60, 252}

var (
	mu          sync.Mutex
	seenSymbols = map[string]bool{}
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "correlation-group")
	producer := kafka.NewProducer(cfg.KafkaBroker, "regime-events")
	defer consumer.Close()
	defer producer.Close()

	log.Println("correlation engine listening on normalized-series...")

	ctx := context.Background()

	assets, err := loadAllAssets(ctx, database)
	if err != nil {
		log.Fatalf("failed to load assets: %v", err)
	}
	totalAssets := len(assets)
	log.Printf("tracking %d assets, %d pairs", totalAssets, totalAssets*(totalAssets-1)/2)

	backfill(ctx, database, assets, producer)

	for {
		var ret models.Return
		key, err := consumer.Decode(ctx, &ret)
		if err != nil {
			log.Printf("decode error: %v", err)
			continue
		}

		mu.Lock()
		seenSymbols[key] = true
		ready := len(seenSymbols) >= totalAssets
		mu.Unlock()

		log.Printf("received normalized %s (%d/%d ready)", key, len(seenSymbols), totalAssets)

		if !ready {
			continue
		}

		log.Println("all assets normalized — running correlation pass...")
		runCorrelationPass(ctx, database, assets, producer)

		mu.Lock()
		seenSymbols = map[string]bool{}
		mu.Unlock()
	}
}

func runCorrelationPass(
	ctx context.Context,
	db_ *sqlx.DB,
	assets []models.Asset,
	producer *kafka.Producer,
) {
	// db_ := database.(*sqlx.DB)

	// load returns for all assets
	allReturns := make([]assetReturns, len(assets))
	for i, a := range assets {
		ar, err := loadReturns(ctx, db_, a.ID)
		if err != nil {
			log.Printf("error loading returns for %s: %v", a.Symbol, err)
			return
		}
		ar.asset = a
		allReturns[i] = ar
	}

	now := time.Now().UTC().Truncate(24 * time.Hour)
	anomalies := 0

	for i := 0; i < len(allReturns); i++ {
		for j := i + 1; j < len(allReturns); j++ {
			a := allReturns[i]
			b := allReturns[j]

			xa, xb := alignReturns(a, b)
			if len(xa) < windows[len(windows)-1] {
				log.Printf("not enough aligned data for %s/%s", a.asset.Symbol, b.asset.Symbol)
				continue
			}
			for _, w := range windows {
				rolling := rollingCorrelations(xa, xb, w)
				if len(rolling) == 0 {
					continue
				}
				z := zscore(rolling)
				latest := rolling[len(rolling)-1]
				c := models.Correlation{
					Time:        now,
					AssetAID:    a.asset.ID,
					AssetBID:    b.asset.ID,
					WindowDays:  w,
					Correlation: latest,
					ZScore:      z,
				}

				if err := upsertCorrelation(ctx, db_, c); err != nil {
					continue
				}

				// flag regime anomalies
				if z > 2.0 || z < -2.0 {
					anomalies++
					event := models.RegimeEvent{
						Time:        now,
						SymbolA:     a.asset.Symbol,
						SymbolB:     b.asset.Symbol,
						WindowDays:  w,
						Correlation: latest,
						ZScore:      z,
					}
					if err := producer.Publish(ctx, a.asset.Symbol+"/"+b.asset.Symbol, event); err != nil {
						log.Printf("regime event publish error: %v", err)
					}
				}
			}
		}
	}
	log.Printf("✓ correlation pass complete — %d pairs × %d windows, %d anomalies flagged",
		len(assets)*(len(assets)-1)/2, len(windows), anomalies)
}

func backfill(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, producer *kafka.Producer) {
	log.Println("starting historical backfill...")

	var dates []time.Time
	err := db_.SelectContext(ctx, &dates,
		`SELECT DISTINCT time FROM returns ORDER BY time ASC`,
	)
	if err != nil {
		log.Fatalf("failed to load dates: %v", err)
	}

	// load all returns once upfront
	allReturns := make([]assetReturns, len(assets))
	for i, a := range assets {
		ar, err := loadReturns(ctx, db_, a.ID)
		if err != nil {
			log.Fatalf("failed to load returns for %s: %v", a.Symbol, err)
		}
		ar.asset = a
		allReturns[i] = ar
	}

	maxWindow := windows[len(windows)-1]

	for di, date := range dates {
		if di < maxWindow {
			continue
		}

		for i := 0; i < len(allReturns); i++ {
			for j := i + 1; j < len(allReturns); j++ {
				a := allReturns[i]
				b := allReturns[j]

				// slice returns up to and including this date
				xa, xb := alignReturnsBefore(a, b, date)
				if len(xa) < maxWindow {
					continue
				}

				for _, w := range windows {
					if len(xa) < w {
						continue
					}

					corr := latestWindowCorrelation(xa, xb, w)

					// zscore: compute rolling corrs up to this date, score last value
					rolling := rollingCorrelations(xa, xb, w)
					if len(rolling) == 0 {
						continue
					}
					z := zscore(rolling)
					c := models.Correlation{
						Time:        date,
						AssetAID:    a.asset.ID,
						AssetBID:    b.asset.ID,
						WindowDays:  w,
						Correlation: corr,
						ZScore:      z,
					}
					upsertCorrelation(ctx, db_, c)
				}
			}
		}
		if di%50 == 0 {
			log.Printf("  backfilled up to %s (%d/%d)", date.Format("2006-01-02"), di, len(dates))
		}
		log.Println("backfill complete")
	}
}
