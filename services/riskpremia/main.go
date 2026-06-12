package main

import (
	"context"
	"log"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

const vixSymbol = "^VIX"

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	consumer := kafka.NewConsumer(cfg.KafkaBroker, "normalized-series", "riskpremia-group")
	defer consumer.Close()

	ctx := context.Background()
	var assets []models.Asset
	if err := database.SelectContext(ctx, &assets, `SELECT * FROM assets ORDER BY id`); err != nil {
		log.Fatalf("failed to load assets: %v", err)
	}

	backfill(ctx, database, assets)

	log.Println("risk premia service listening on normalized-series...")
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
		log.Println("live trigger — computing risk premia...")
		runPremiaPass(ctx, database, assets, time.Now().UTC().Truncate(24*time.Hour))
		seen = map[string]bool{}
	}
}

func backfill(ctx context.Context, db_ *sqlx.DB, assets []models.Asset) {
	log.Println("starting risk premia backfill...")

	var dates []time.Time
	if err := db_.SelectContext(ctx, &dates,
		`SELECT DISTINCT time FROM returns ORDER BY time ASC`,
	); err != nil {
		log.Fatalf("failed to load dates: %v", err)
	}

	if len(dates) < 252 {
		log.Println("not enough history for backfill")
		return
	}

	for di, date := range dates {
		if di < 252 {
			continue
		}
		runPremiaPass(ctx, db_, assets, date)
		if di%50 == 0 {
			log.Printf("  backfilled up to %s (%d/%d)", date.Format("2006-01-02"), di, len(dates))
		}
	}
	log.Println("risk premia backfill complete")
}

type assetData struct {
	asset   models.Asset
	prices  []float64
	returns []float64
}

func loadAssetData(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, date time.Time) []assetData {
	result := make([]assetData, 0, len(assets))
	for _, a := range assets {
		var closes []struct {
			Close float64 `db:"close"`
		}
		if err := db_.SelectContext(ctx, &closes,
			`SELECT close FROM prices WHERE asset_id = $1 AND time <= $2 ORDER BY time ASC`,
			a.ID, date,
		); err != nil {
			continue
		}

		var rets []struct {
			LogReturn float64 `db:"log_return"`
		}
		if err := db_.SelectContext(ctx, &rets,
			`SELECT log_return FROM returns WHERE asset_id = $1 AND time <= $2 ORDER BY time ASC`,
			a.ID, date,
		); err != nil {
			continue
		}

		if len(closes) < 252 || len(rets) < 252 {
			continue
		}

		prices := make([]float64, len(closes))
		for i, c := range closes {
			prices[i] = c.Close
		}
		returns := make([]float64, len(rets))
		for i, r := range rets {
			returns[i] = r.LogReturn
		}
		result = append(result, assetData{a, prices, returns})
	}
	return result
}

func runPremiaPass(ctx context.Context, db_ *sqlx.DB, assets []models.Asset, date time.Time) {
	data := loadAssetData(ctx, db_, assets, date)
	if len(data) == 0 {
		return
	}

	var vixReturns []float64
	for _, d := range data {
		if d.asset.Symbol == vixSymbol {
			vixReturns = d.returns
			break
		}
	}

	carryRaw := make([]float64, len(data))
	defensiveRaw := make([]float64, len(data))
	lowVolRaw := make([]float64, len(data))

	for i, d := range data {
		carryRaw[i] = carryScore(d.prices, d.returns)
		lowVolRaw[i] = lowVolScore(d.returns)
		if len(vixReturns) > 0 {
			minLen := len(d.returns)
			if len(vixReturns) < minLen {
				minLen = len(vixReturns)
			}
			defensiveRaw[i] = defensiveScore(
				d.returns[len(d.returns)-minLen:],
				vixReturns[len(vixReturns)-minLen:],
			)
		}
	}
	carryZ := crossSectionalZscore(carryRaw)
	defensiveZ := crossSectionalZscore(defensiveRaw)
	lowVolZ := crossSectionalZscore(lowVolRaw)

	carryRanks := rankScores(carryRaw)
	defensiveRanks := rankScores(defensiveRaw)
	lowVolRanks := rankScores(lowVolRaw)

	for i, d := range data {
		premia := []models.RiskPremia{
			{date, d.asset.ID, "carry", carryRaw[i], carryZ[i], carryRanks[i]},
			{date, d.asset.ID, "defensive", defensiveRaw[i], defensiveZ[i], defensiveRanks[i]},
			{date, d.asset.ID, "low_vol", lowVolRaw[i], lowVolZ[i], lowVolRanks[i]},
		}
		for _, p := range premia {
			_, err := db_.ExecContext(ctx, `
                INSERT INTO risk_premia (time, asset_id, factor, raw_score, zscore, rank)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (time, asset_id, factor) DO UPDATE
                SET raw_score = EXCLUDED.raw_score,
                    zscore    = EXCLUDED.zscore,
                    rank      = EXCLUDED.rank
            `, p.Time, p.AssetID, p.Factor, p.RawScore, p.ZScore, p.Rank)
			if err != nil {
				log.Printf("risk premia insert error %s/%s: %v", d.asset.Symbol, p.Factor, err)
			}
		}
	}
}
