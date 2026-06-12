package main

import (
	"context"
	"log"
	"math"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "raw-prices", "normalizer-group")
	producer := kafka.NewProducer(cfg.KafkaBroker, "normalized-series")
	defer consumer.Close()
	defer producer.Close()

	log.Println("normalizer listening on raw-prices...")

	ctx := context.Background()

	for {
		var msg models.PriceMessage
		if _, err := consumer.Decode(ctx, &msg); err != nil {
			log.Printf("error reading message: %v", err)
			continue
		}

		log.Printf("normalizing %s", msg.Symbol)

		assetID, err := getAssetID(ctx, database, msg.Symbol)
		if err != nil {
			log.Printf("asset not found for symbol %s: %v", msg.Symbol, err)
			continue
		}

		prices, err := fetchPrices(ctx, database, assetID)
		if err != nil {
			log.Printf("error fetching prices for %s: %v", msg.Symbol, err)
			continue
		}

		if len(prices) < 2 {
			log.Printf("not enough prices for %s", msg.Symbol)
			continue
		}

		returns := computeLogReturns(prices)

		if err := upsertReturns(ctx, database, assetID, returns); err != nil {
			log.Printf("error storing returns for %s: %v", msg.Symbol, err)
			continue
		}

		// publish latest return to normalized-series
		latest := returns[len(returns)-1]
		if err := producer.Publish(ctx, msg.Symbol, latest); err != nil {
			log.Printf("kafka publish error for %s: %v", msg.Symbol, err)
		}

		log.Printf("✓ %s: %d returns computed", msg.Symbol, len(returns))
	}
}

func getAssetID(ctx context.Context, database *sqlx.DB, symbol string) (int, error) {
	var id int
	err := database.QueryRowContext(ctx,
		`SELECT id FROM assets WHERE symbol = $1`, symbol,
	).Scan(&id)
	return id, err
}

func fetchPrices(ctx context.Context, database *sqlx.DB, assetID int) ([]models.Price, error) {
	var prices []models.Price
	err := database.SelectContext(ctx, &prices,
		`SELECT time, asset_id, close FROM prices
		 WHERE asset_id = $1 ORDER BY time ASC`,
		assetID,
	)
	return prices, err
}

func computeLogReturns(prices []models.Price) []models.Return {
	returns := make([]models.Return, 0, len(prices)-1)
	for i := 1; i < len(prices); i++ {
		prev := prices[i-1].Close
		curr := prices[i].Close
		if prev <= 0 || curr <= 0 {
			continue
		}
		returns = append(returns, models.Return{
			Time:      prices[i].Time,
			AssetID:   prices[i].AssetID,
			LogReturn: math.Log(curr / prev),
		})
	}
	return returns
}

func upsertReturns(ctx context.Context, database *sqlx.DB, assetID int, returns []models.Return) error {
	query := `
		INSERT INTO returns (time, asset_id, log_return)
		VALUES ($1, $2, $3)
		ON CONFLICT (time, asset_id) DO NOTHING
	`
	for _, r := range returns {
		if _, err := database.ExecContext(ctx, query, r.Time, assetID, r.LogReturn); err != nil {
			log.Printf("upsert return error at %s: %v", r.Time, err)
		}
	}
	return nil
}
