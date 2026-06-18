package main

import (
	"context"
	"log"
	"math"
	"time"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"

	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "factorexposure-group")
	defer consumer.Close()

	ctx := context.Background()

	backfill(ctx, database)

	log.Println("factor exposure service listening on normalized-series...")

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
		log.Println("computing factor exposures...")
		runFactorPass(ctx, database, assets, time.Now().UTC().Truncate(24*time.Hour))
		seen = map[string]bool{}
	}
}

func backfill(ctx context.Context, db_ *sqlx.DB) {
	log.Println("starting factor exposure backfill...")

	var assets []models.Asset
	db_.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`)

	// only compute for latest date — factor exposures are updated daily
	var latest time.Time
	db_.QueryRowContext(ctx, `SELECT MAX(time) FROM signals`).Scan(&latest)
	if latest.IsZero() {
		log.Println("no signals data yet — run momentum service first")
		return
	}

	runFactorPass(ctx, db_, assets, latest.Truncate(24*time.Hour))
	log.Println("factor exposure backfill complete")
}

func runFactorPass(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, date time.Time) {
	var spyID int
	db_.QueryRowContext(ctx, `SELECT id FROM assets WHERE symbol = 'SPY'`).Scan(&spyID)
	var vixID int
	db_.QueryRowContext(ctx, `SELECT id FROM assets WHERE symbol = '^VIX'`).Scan(&vixID)

	type retRow struct {
		Time      time.Time `db:"time"`
		LogReturn float64   `db:"log_return"`
	}
	type priceRow struct {
		Time  time.Time `db:"time"`
		Close float64   `db:"close"`
	}

	// load SPY and VIX returns
	loadReturns := func(assetID int) map[time.Time]float64 {
		var rows []retRow
		db_.SelectContext(ctx, &rows, `
			SELECT time, log_return FROM returns
			WHERE asset_id = $1 AND time <= $2
			ORDER BY time ASC
		`, assetID, date)
		m := map[time.Time]float64{}
		for _, r := range rows {
			m[r.Time.Truncate(24*time.Hour)] = r.LogReturn
		}
		return m
	}

	spyMap := loadReturns(spyID)
	vixMap := loadReturns(vixID)

	for _, a := range assets {
		if a.ID == spyID {
			continue
		}

		// load returns
		var rets []retRow
		db_.SelectContext(ctx, &rets, `
			SELECT time, log_return FROM returns
			WHERE asset_id = $1 AND time <= $2
			ORDER BY time ASC
		`, a.ID, date)

		if len(rets) < 60 {
			continue
		}

		// use last 252 days
		if len(rets) > 252 {
			rets = rets[len(rets)-252:]
		}

		// load prices for drawdown
		var prices []priceRow
		db_.SelectContext(ctx, &prices, `
			SELECT time, close FROM prices
			WHERE asset_id = $1 AND time <= $2
			ORDER BY time ASC
		`, a.ID, date)
		if len(prices) > 252 {
			prices = prices[len(prices)-252:]
		}

		// align returns with SPY for market beta
		var y, spyX []float64
		for _, r := range rets {
			t := r.Time.Truncate(24 * time.Hour)
			if spy, ok := spyMap[t]; ok {
				y = append(y, r.LogReturn)
				spyX = append(spyX, spy)
			}
		}

		// market beta via OLS
		var marketBeta, rSquared float64
		if len(y) >= 30 {
			X := make([][]float64, len(y))
			for i, v := range spyX {
				X[i] = []float64{v}
			}
			betas, r2 := olsRegression(X, y)
			if betas != nil {
				marketBeta = betas[0]
				rSquared = r2
			}
		}

		// VIX correlation (60-day)
		var assetRets60, vixRets60 []float64
		for _, r := range rets {
			t := r.Time.Truncate(24 * time.Hour)
			if vix, ok := vixMap[t]; ok {
				assetRets60 = append(assetRets60, r.LogReturn)
				vixRets60 = append(vixRets60, vix)
			}
		}
		var vixCorr float64
		if len(assetRets60) >= 20 {
			// use last 60
			if len(assetRets60) > 60 {
				assetRets60 = assetRets60[len(assetRets60)-60:]
				vixRets60 = vixRets60[len(vixRets60)-60:]
			}
			vixCorr = pearson(assetRets60, vixRets60)
		}

		// realized vol ratio (20d / 252d)
		var allRets []float64
		for _, r := range rets {
			allRets = append(allRets, r.LogReturn)
		}
		var volRatio float64
		if len(allRets) >= 20 {
			vol20 := realizedVol(allRets[len(allRets)-20:])
			vol252 := realizedVol(allRets)
			if vol252 > 0 {
				volRatio = vol20 / vol252
			}
		}

		// max drawdown over 252 days
		var maxDD float64
		if len(prices) > 0 {
			peak := prices[0].Close
			for _, p := range prices {
				if p.Close > peak {
					peak = p.Close
				}
				dd := (peak - p.Close) / peak
				if dd > maxDD {
					maxDD = dd
				}
			}
		}

		metrics := map[string]float64{
			"market_beta":  marketBeta,
			"vix_corr":     vixCorr,
			"vol_ratio":    volRatio,
			"max_drawdown": maxDD,
		}

		for factor, value := range metrics {
			db_.ExecContext(ctx, `
				INSERT INTO factor_exposures (time, asset_id, factor, beta, r_squared)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (time, asset_id, factor) DO UPDATE
				SET beta = EXCLUDED.beta, r_squared = EXCLUDED.r_squared
			`, date, a.ID, factor, value, rSquared)
		}

		log.Printf("✓ %s R²=%.3f  mkt_β=%.2f  vix_corr=%.2f  vol_ratio=%.2f  maxDD=%.1f%%",
			a.Symbol, rSquared, marketBeta, vixCorr, volRatio, maxDD*100)
	}
}

func pearson(x, y []float64) float64 {
	n := len(x)
	if n < 2 || n != len(y) {
		return 0
	}
	var sumX, sumY, sumXY, sumX2, sumY2 float64
	for i := range n {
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

func realizedVol(returns []float64) float64 {
	n := len(returns)
	if n < 2 {
		return 0
	}
	var sum float64
	for _, r := range returns {
		sum += r
	}
	m := sum / float64(n)
	var variance float64
	for _, r := range returns {
		diff := r - m
		variance += diff * diff
	}
	return math.Sqrt(variance/float64(n-1)) * math.Sqrt(252)
}
