package main

import (
	"context"
	"log"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

type assetReturns struct {
	asset   models.Asset
	times   []time.Time
	returns []float64
}

func loadAllAssets(ctx context.Context, db *sqlx.DB) ([]models.Asset, error) {
	var assets []models.Asset
	err := db.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)
	return assets, err
}

func loadReturns(ctx context.Context, db *sqlx.DB, assetID int) (assetReturns, error) {
	type row struct {
		Time      time.Time `db:"time"`
		LogReturn float64   `db:"log_return"`
	}
	var rows []row
	err := db.SelectContext(ctx, &rows,
		`SELECT time, log_return FROM returns
		 WHERE asset_id = $1 ORDER BY time ASC`,
		assetID,
	)
	if err != nil {
		return assetReturns{}, err
	}

	ar := assetReturns{}

	for _, r := range rows {
		ar.times = append(ar.times, r.Time)
		ar.returns = append(ar.returns, r.LogReturn)
	}
	return ar, nil
}

// alignReturns trims two return series so they share the same date range
func alignReturns(a, b assetReturns) ([]float64, []float64) {
	// build a map of date→return for b
	bMap := make(map[time.Time]float64, len(b.times))
	for i, t := range b.times {
		bMap[t.Truncate(24*time.Hour)] = b.returns[i]
	}

	var xa, xb []float64
	for i, t := range a.times {
		key := t.Truncate(24 * time.Hour)
		if val, ok := bMap[key]; ok {
			xa = append(xa, a.returns[i])
			xb = append(xb, val)
		}
	}
	return xa, xb
}

func upsertCorrelation(ctx context.Context, db *sqlx.DB, c models.Correlation) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO correlations (time, asset_a_id, asset_b_id, window_days, correlation, zscore)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (time, asset_a_id, asset_b_id, window_days) DO UPDATE
		SET correlation = EXCLUDED.correlation,
		    zscore      = EXCLUDED.zscore
	`, c.Time, c.AssetAID, c.AssetBID, c.WindowDays, c.Correlation, c.ZScore)
	if err != nil {
		log.Printf("upsert correlation error: %v", err)
	}
	return err
}

// alignReturnsBefore returns aligned returns for both assets up to and including the given date
func alignReturnsBefore(a, b assetReturns, before time.Time) ([]float64, []float64) {
	bMap := make(map[time.Time]float64, len(b.times))
	for i, t := range b.times {
		key := t.Truncate(24 * time.Hour)
		if !key.After(before.Truncate(24 * time.Hour)) {
			bMap[key] = b.returns[i]
		}
	}

	var xa, xb []float64
	for i, t := range a.times {
		key := t.Truncate(24 * time.Hour)
		if key.After(before.Truncate(24 * time.Hour)) {
			break
		}
		if val, ok := bMap[key]; ok {
			xa = append(xa, a.returns[i])
			xb = append(xb, val)
		}
	}
	return xa, xb
}
