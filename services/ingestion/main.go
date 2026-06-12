package main

import (
	"context"
	"log"
	"time"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func main() {
	cfg := config.Load()
	ensureTopics(cfg.KafkaBroker, []string{
		"raw-prices",
		"normalized-series",
		"correlation-results",
		"regime-events",
		"alerts",
	})
	database := db.Connect(cfg.DBURL)
	producer := kafka.NewProducer(cfg.KafkaBroker, "raw-prices")
	defer producer.Close()

	ctx := context.Background()

	log.Println("running initial ingestion...")
	runIngestion(ctx, database, producer)

	for {
		next := nextRunTime()
		log.Printf("next ingestion scheduled at %s (in %s)",
			next.Format("2006-01-02 15:04:05"),
			time.Until(next).Round(time.Minute),
		)
		time.Sleep(time.Until(next))
		log.Println("scheduled ingestion starting...")
		runIngestion(ctx, database, producer)
	}
	// assets, err := loadAssets(ctx, database)
	// if err != nil {
	// 	log.Fatalf("failed to load assets: %v", err)
	// }
	// log.Printf("loaded %d assets to ingest", len(assets))

	// // fetch 2 years of history on first run
	// to := time.Now().UTC()
	// from := to.AddDate(-2, 0, 0)

	// for _, asset := range assets {
	// 	log.Printf("fetching %s...", asset.Symbol)

	// 	prices, err := fetchYahoo(asset.Symbol, from, to)
	// 	if err != nil {
	// 		log.Printf("error fetching %s: %v", asset.Symbol, err)
	// 		continue
	// 	}

	// 	if err := upsertPrices(ctx, database, asset.ID, prices); err != nil {
	// 		log.Printf("error storing %s: %v", asset.Symbol, err)
	// 		continue
	// 	}

	// 	// publish the most recent close to kafka
	// 	if len(prices) > 0 {
	// 		latest := prices[len(prices)-1]
	// 		msg := models.PriceMessage{
	// 			Symbol: asset.Symbol,
	// 			Time:   latest.Time,
	// 			Close:  latest.Close,
	// 		}
	// 		if err := producer.Publish(ctx, asset.Symbol, msg); err != nil {
	// 			log.Printf("kafka publish failed for %s: %v", asset.Symbol, err)
	// 		}
	// 	}

	// 	log.Printf("✓ %s: %d rows stored", asset.Symbol, len(prices))
	// 	time.Sleep(500 * time.Millisecond) // be polite to Yahoo
	// }

	// log.Println("ingestion complete")
}

func ensureTopics(broker string, topics []string) {
	conn, err := kafkago.Dial("tcp", broker)
	if err != nil {
		log.Fatalf("failed to connect to kafka: %v", err)
	}
	defer conn.Close()

	specs := make([]kafkago.TopicConfig, len(topics))
	for i, t := range topics {
		specs[i] = kafkago.TopicConfig{
			Topic:             t,
			NumPartitions:     1,
			ReplicationFactor: 1,
		}
	}
	if err := conn.CreateTopics(specs...); err != nil {
		log.Printf("topic create note: %v", err)
	}
	log.Println("kafka topics ready")
}

func nextRunTime() time.Time {
	ist, _ := time.LoadLocation("Asia/Kolkata")
	now := time.Now().In(ist)

	next := time.Date(now.Year(), now.Month(), now.Day(), 2, 0, 0, 0, ist)
	if now.After(next) {
		next = next.Add(24 * time.Hour)
	}
	return next
}

func runIngestion(ctx context.Context, database interface{}, producer *kafka.Producer) {
	db_ := database.(*sqlx.DB)

	assets, err := loadAssets(ctx, db_)
	if err != nil {
		log.Printf("failed to load assets: %v", err)
		return
	}
	log.Printf("ingesting %d assets...", len(assets))

	to := time.Now().UTC()
	from := to.AddDate(0, 0, -5)

	for _, asset := range assets {
		log.Printf("fetching %s...", asset.Symbol)

		prices, err := fetchYahoo(asset.Symbol, from, to)
		if err != nil {
			log.Printf("error fetching %s: %v", asset.Symbol, err)
			continue
		}

		if err := upsertPrices(ctx, db_, asset.ID, prices); err != nil {
			log.Printf("error storing %s: %v", asset.Symbol, err)
			continue
		}

		if len(prices) > 0 {
			latest := prices[len(prices)-1]
			msg := models.PriceMessage{
				Symbol: asset.Symbol,
				Time:   latest.Time,
				Close:  latest.Close,
			}
			if err := producer.Publish(ctx, asset.Symbol, msg); err != nil {
				log.Printf("kafka publish failed for %s: %v", asset.Symbol, err)
			}
		}

		log.Printf("✓ %s: %d rows", asset.Symbol, len(prices))
		time.Sleep(500 * time.Millisecond)
	}
	log.Println("ingestion run complete")
}
