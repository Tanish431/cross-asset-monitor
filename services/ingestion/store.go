package main

import (
	"context"
	"log"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func upsertPrices(ctx context.Context, db *sqlx.DB, assetID int, prices []models.Price) error {
	query := `
        INSERT INTO prices (time, asset_id, open, high, low, close, volume)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (time, asset_id) DO NOTHING
    `
	for _, p := range prices {
		_, err := db.ExecContext(ctx, query,
			p.Time, assetID, p.Open, p.High, p.Low, p.Close, p.Volume,
		)
		if err != nil {
			log.Printf("upsert error for asset %d at %s: %v", assetID, p.Time, err)
		}
	}
	return nil
}

func loadAssets(ctx context.Context, db *sqlx.DB) ([]models.Asset, error) {
	var assets []models.Asset
	err := db.SelectContext(ctx, &assets, `SELECT * FROM assets WHERE source = 'yahoo'`)
	return assets, err
}
