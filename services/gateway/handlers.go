package main

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jmoiron/sqlx"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func handleAssets(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var assets []struct {
			ID         int    `db:"id" json:"id"`
			Symbol     string `db:"symbol" json:"symbol"`
			Name       string `db:"name" json:"name"`
			AssetClass string `db:"asset_class" json:"asset_class"`
		}
		if err := db.Select(&assets, `SELECT id, symbol, name, asset_class FROM assets ORDER BY id`); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, assets)
	}
}

func handleCorrelationMatrix(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		window := 60
		if q := r.URL.Query().Get("window"); q != "" {
			if v, err := strconv.Atoi(q); err == nil {
				window = v
			}
		}

		var rows []struct {
			SymbolA     string  `db:"symbol_a"    json:"symbol_a"`
			SymbolB     string  `db:"symbol_b"    json:"symbol_b"`
			WindowDays  int     `db:"window_days" json:"window_days"`
			Correlation float64 `db:"correlation" json:"correlation"`
			ZScore      float64 `db:"zscore"      json:"zscore"`
		}
		err := db.Select(&rows, `
			SELECT a.symbol as symbol_a,
					b.symbol as symbol_b,
					c.window_days,
					c.correlation,
					c.zscore
			FROM correlations c
			JOIN assets a ON a.id = c.asset_a_id
			JOIN assets b ON b.id = c.asset_b_id
			WHERE c.window_days = $1
				AND c.time = (SELECT MAX(time) FROM correlations)
			ORDER BY a.symbol, b.symbol
		`, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handlePairHistory(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		symbolA := chi.URLParam(r, "symbolA")
		symbolB := chi.URLParam(r, "symbolB")
		window := 60
		if q := r.URL.Query().Get("window"); q != "" {
			if v, err := strconv.Atoi(q); err == nil {
				window = v
			}
		}
		var rows []struct {
			Time        string  `db:"time"        json:"time"`
			Correlation float64 `db:"correlation" json:"correlation"`
			ZScore      float64 `db:"zscore"      json:"zscore"`
		}
		err := db.Select(&rows, `
			SELECT to_char(c.time, 'YYYY-MM-DD') as time,
			       c.correlation,
			       c.zscore
			FROM correlations c
			JOIN assets a ON a.id = c.asset_a_id
			JOIN assets b ON b.id = c.asset_b_id
			WHERE ((a.symbol = $1 AND b.symbol = $2)
			   OR (a.symbol = $2 AND b.symbol = $1))
			  AND c.window_days = $3
			ORDER BY c.time ASC
		`, symbolA, symbolB, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleRegimeEvents(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var rows []struct {
			Time        string  `db:"time" json:"time"`
			SymbolA     string  `db:"symbol_a" json:"symbol_a"`
			SymbolB     string  `db:"symbol_b" json:"symbol_b"`
			WindowDays  int     `db:"window_days" json:"window_days"`
			Correlation float64 `db:"correlation" json:"correlation"`
			ZScore      float64 `db:"zscore" json:"zscore"`
		}
		err := db.Select(&rows, `
			SELECT to_char(c.time, 'YYYY-MM-DD') as time,
			       a.symbol as symbol_a,
			       b.symbol as symbol_b,
			       c.window_days,
			       c.correlation,
			       c.zscore
			FROM correlations c
			JOIN assets a ON a.id = c.asset_a_id
			JOIN assets b ON b.id = c.asset_b_id
			WHERE ABS(c.zscore) > 2.0
			ORDER BY c.time DESC, ABS(c.zscore) DESC
			LIMIT 50
		`)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleSignals(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var rows []struct {
			Symbol     string  `db:"symbol"      json:"symbol"`
			SignalType string  `db:"signal_type" json:"signal_type"`
			Value      float64 `db:"value"       json:"value"`
			Normalized float64 `db:"normalized"  json:"normalized"`
		}
		err := db.Select(&rows, `
			SELECT a.symbol, s.signal_type, s.value, s.normalized
			FROM signals s
			JOIN assets a ON a.id = s.asset_id
			WHERE s.time = (SELECT MAX(time) FROM signals)
			ORDER BY a.symbol, s.signal_type
		`)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleRiskPremia(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var rows []struct {
			Symbol   string  `db:"symbol"    json:"symbol"`
			Factor   string  `db:"factor"    json:"factor"`
			RawScore float64 `db:"raw_score" json:"raw_score"`
			ZScore   float64 `db:"zscore"    json:"zscore"`
			Rank     int     `db:"rank"      json:"rank"`
		}
		err := db.Select(&rows, `
            SELECT DISTINCT ON (a.symbol, r.factor)
                   a.symbol, r.factor, r.raw_score, r.zscore, r.rank
            FROM risk_premia r
            JOIN assets a ON a.id = r.asset_id
            ORDER BY a.symbol, r.factor, r.time DESC
        `)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleAnalogues(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		// load full correlation zscore history for this window
		type corrRow struct {
			Time     time.Time `db:"time"`
			AssetAID int       `db:"asset_a_id"`
			AssetBID int       `db:"asset_b_id"`
			ZScore   float64   `db:"zscore"`
		}
		var rows []corrRow
		if err := db.Select(&rows, `
			SELECT time, asset_a_id, asset_b_id, COALESCE(zscore, 0) as zscore
			FROM correlations
			WHERE window_days = $1
			ORDER BY time ASC, asset_a_id, asset_b_id
		`, window); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}

		if len(rows) == 0 {
			writeJSON(w, 200, []any{})
			return
		}

		// build consistent pair key ordering
		pairKeySet := map[string]bool{}
		var pairKeys []string
		for _, r := range rows {
			k := fmt.Sprintf("%d_%d", r.AssetAID, r.AssetBID)
			if !pairKeySet[k] {
				pairKeys = append(pairKeys, k)
				pairKeySet[k] = true
			}
		}
		sort.Strings(pairKeys)

		// group rows by date → zscore vector
		type dayEntry struct {
			date   time.Time
			values map[string]float64
		}
		dayMap := map[time.Time]*dayEntry{}
		var latestDate time.Time

		for _, r := range rows {
			d := r.Time.Truncate(24 * time.Hour)
			if _, ok := dayMap[d]; !ok {
				dayMap[d] = &dayEntry{date: d, values: map[string]float64{}}
			}
			k := fmt.Sprintf("%d_%d", r.AssetAID, r.AssetBID)
			dayMap[d].values[k] = r.ZScore
			if d.After(latestDate) {
				latestDate = d
			}
		}

		todayEntry, ok := dayMap[latestDate]
		if !ok || len(todayEntry.values) == 0 {
			writeJSON(w, 200, []any{})
			return
		}

		// convert today's values to a slice using consistent key order
		toSlice := func(entry *dayEntry) []float64 {
			v := make([]float64, len(pairKeys))
			for i, k := range pairKeys {
				v[i] = entry.values[k]
			}
			return v
		}

		todaySlice := toSlice(todayEntry)

		// compute today's vector magnitude for cosine similarity
		var todayMag float64
		for _, v := range todaySlice {
			todayMag += v * v
		}
		todayMag = math.Sqrt(todayMag)
		if todayMag == 0 {
			writeJSON(w, 200, []any{})
			return
		}

		type candidate struct {
			date       time.Time
			similarity float64
		}

		// compute cosine similarity for all historical days
		var candidates []candidate
		minPairs := len(pairKeys) / 2

		for d, entry := range dayMap {
			if d.Equal(latestDate) {
				continue
			}
			if len(entry.values) < minPairs {
				continue
			}

			vec := toSlice(entry)

			var dot, mag float64
			for i, v := range vec {
				dot += todaySlice[i] * v
				mag += v * v
			}
			mag = math.Sqrt(mag)

			if mag == 0 || todayMag == 0 {
				continue
			}

			sim := dot / (todayMag * mag)
			candidates = append(candidates, candidate{d, sim})
		}

		if len(candidates) == 0 {
			writeJSON(w, 200, []any{})
			return
		}

		// sort by similarity descending
		sort.Slice(candidates, func(i, j int) bool {
			return candidates[i].similarity > candidates[j].similarity
		})

		// greedily pick top 10 with minimum 90-day separation
		minSeparation := 45 * 24 * time.Hour
		var selected []candidate

		for _, c := range candidates {
			tooClose := false
			for _, s := range selected {
				diff := c.date.Sub(s.date)
				if diff < 0 {
					diff = -diff
				}
				if diff < minSeparation {
					tooClose = true
					break
				}
			}
			if !tooClose {
				selected = append(selected, c)
			}
			if len(selected) >= 10 {
				break
			}
		}
		// format output
		type result struct {
			Date       string  `json:"date"`
			Similarity float64 `json:"similarity"`
		}
		out := make([]result, len(selected))
		for i, s := range selected {
			out[i] = result{
				Date:       s.date.Format("2006-01-02"),
				Similarity: s.similarity,
			}
		}

		writeJSON(w, 200, out)
	}
}

func handleSubscribe(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid requiest"})
			return
		}
		if body.Email == "" {
			writeJSON(w, 400, map[string]string{"error": "email required"})
			return
		}
		_, err := db.Exec(`
			INSERT INTO alert_subscribers (email)
			VALUES ($1)
			ON CONFLICT (email) DO UPDATE SET active = true
		`, body.Email)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]string{"status": "subscribed", "email": body.Email})
	}
}

func handleUnsubscribe(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid request"})
			return
		}
		db.Exec(`UPDATE alert_subscribers SET active = false WHERE email = $1`, body.Email)
		writeJSON(w, 200, map[string]string{"status": "unsubscribed"})
	}
}

func handleForwardReturns(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		var summary []struct {
			Symbol       string  `db:"symbol"        json:"symbol"`
			HorizonDays  int     `db:"horizon_days"  json:"horizon_days"`
			AvgReturn    float64 `db:"avg_return"    json:"avg_return"`
			MedianReturn float64 `db:"median_return" json:"median_return"`
			WinRate      float64 `db:"win_rate"      json:"win_rate"`
			SampleCount  int     `db:"sample_count"  json:"sample_count"`
		}
		err := db.Select(&summary, `
            SELECT a.symbol, fr.horizon_days,
                   fr.avg_return, fr.median_return,
                   fr.win_rate,   fr.sample_count
            FROM forward_returns fr
            JOIN assets a ON a.id = fr.triggered_asset
            WHERE fr.window_days = $1
            ORDER BY a.symbol, fr.horizon_days
        `, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"summary": summary, "events": []any{}})
	}
}

func handleLeadLag(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		symbolA := chi.URLParam(r, "symbolA")
		symbolB := chi.URLParam(r, "symbolB")

		var rows []struct {
			LagDays     int     `db:"lag_days" json:"lag_days"`
			Correlation float64 `db:"correlation" json:"correlation"`
		}
		err := db.Select(&rows, `
			SELECT ll.lag_days, ll.correlation
			FROM lead_lag ll
			JOIN assets a ON a.id = ll.asset_a_id
			JOIN assets b ON b.id = ll.asset_b_id
			WHERE (a.symbol = $1 AND b.symbol = $2)
			   OR (a.symbol = $2 AND b.symbol = $1)
			  AND ll.time = (SELECT MAX(time) FROM lead_lag)
			ORDER BY ll.lag_days ASC
		`, symbolA, symbolB)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleRegimeClusters(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		// current regime
		var current struct {
			ClusterID int    `db:"cluster_id" json:"cluster_id"`
			Label     string `db:"label"      json:"label"`
			Desc      string `db:"description" json:"description"`
		}
		db.QueryRowxContext(r.Context(), `
			SELECT rc.cluster_id, cp.label, cp.description
			FROM regime_clusters rc
			JOIN cluster_profiles cp ON cp.cluster_id = rc.cluster_id
			  AND cp.window_days = rc.window_days
			WHERE rc.window_days = $1
			ORDER BY rc.time DESC LIMIT 1
		`, window).StructScan(&current)

		// timeline: last 252 days
		var timeline []struct {
			Time      string `db:"time"       json:"time"`
			ClusterID int    `db:"cluster_id" json:"cluster_id"`
			Label     string `db:"label"      json:"label"`
		}
		db.SelectContext(r.Context(), &timeline, `
			SELECT to_char(rc.time, 'YYYY-MM-DD') as time,
			       rc.cluster_id,
			       cp.label
			FROM regime_clusters rc
			JOIN cluster_profiles cp ON cp.cluster_id = rc.cluster_id
			  AND cp.window_days = rc.window_days
			WHERE rc.window_days = $1
			ORDER BY rc.time DESC
			LIMIT 252
		`, window)

		// profiles
		var profiles []struct {
			ClusterID   int     `db:"cluster_id"   json:"cluster_id"`
			Label       string  `db:"label"        json:"label"`
			Description string  `db:"description"  json:"description"`
			AvgZScore   float64 `db:"avg_zscore"   json:"avg_zscore"`
			SampleCount int     `db:"sample_count" json:"sample_count"`
		}
		db.SelectContext(r.Context(), &profiles, `
			SELECT cluster_id, label, description, avg_zscore, sample_count
			FROM cluster_profiles
			WHERE window_days = $1
			ORDER BY cluster_id
		`, window)

		writeJSON(w, 200, map[string]any{
			"current":  current,
			"timeline": timeline,
			"profiles": profiles,
		})
	}
}

func handlePortfolioStress(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Weights    map[string]float64 `json:"weights"`
			WindowDays int                `json:"window_days"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid request"})
			return
		}
		if req.WindowDays == 0 {
			req.WindowDays = 60
		}

		// validate weights sum to ~1
		var total float64
		for _, w := range req.Weights {
			total += w
		}
		if total < 0.99 || total > 1.01 {
			writeJSON(w, 400, map[string]string{"error": "weights must sum to 1"})
			return
		}

		// load asset IDs for requested symbols
		symbols := make([]string, 0, len(req.Weights))
		for s := range req.Weights {
			symbols = append(symbols, s)
		}

		var assets []struct {
			ID     int    `db:"id"`
			Symbol string `db:"symbol"`
		}
		query, args, err := sqlx.In(
			`SELECT id, symbol FROM assets WHERE symbol IN (?)`, symbols,
		)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		query = db.Rebind(query)
		if err := db.Select(&assets, query, args...); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		if len(assets) == 0 {
			writeJSON(w, 400, map[string]string{"error": "no matching assets found"})
			return
		}

		ctx := r.Context()

		// ── volatilities: fixed 252-day annualized realized vol per asset ──
		type volRow struct {
			Symbol string  `db:"symbol" json:"symbol"`
			Vol    float64 `db:"vol"    json:"vol"`
		}
		var vols []volRow
		volMap := map[string]float64{}

		for _, a := range assets {
			var stddev *float64
			err := db.QueryRowContext(ctx, `
				SELECT STDDEV(log_return) * SQRT(252)
				FROM (
					SELECT log_return FROM returns
					WHERE asset_id = $1
					ORDER BY time DESC
					LIMIT 252
				) sub
			`, a.ID).Scan(&stddev)

			vol := 0.0
			if err == nil && stddev != nil {
				vol = *stddev
			}
			vols = append(vols, volRow{Symbol: a.Symbol, Vol: vol})
			volMap[a.Symbol] = vol
		}

		// ── pairwise correlations at the requested window ──
		corrMap := map[string]float64{}
		for i := 0; i < len(assets); i++ {
			for j := i + 1; j < len(assets); j++ {
				var corr *float64
				db.QueryRowContext(ctx, `
					SELECT c.correlation FROM correlations c
					JOIN assets a ON a.id = c.asset_a_id
					JOIN assets b ON b.id = c.asset_b_id
					WHERE ((a.symbol = $1 AND b.symbol = $2)
					    OR (a.symbol = $2 AND b.symbol = $1))
					  AND c.window_days = $3
					ORDER BY c.time DESC
					LIMIT 1
				`, assets[i].Symbol, assets[j].Symbol, req.WindowDays).Scan(&corr)

				val := 0.0
				if corr != nil {
					val = *corr
				}
				corrMap[assets[i].Symbol+"/"+assets[j].Symbol] = val
				corrMap[assets[j].Symbol+"/"+assets[i].Symbol] = val
			}
		}

		// ── portfolio variance = Σi Σj wi·wj·σi·σj·ρij ──
		var portfolioVariance float64
		for _, ai := range assets {
			for _, aj := range assets {
				wi := req.Weights[ai.Symbol]
				wj := req.Weights[aj.Symbol]
				si := volMap[ai.Symbol]
				sj := volMap[aj.Symbol]
				corr := 1.0
				if ai.Symbol != aj.Symbol {
					corr = corrMap[ai.Symbol+"/"+aj.Symbol]
				}
				portfolioVariance += wi * wj * si * sj * corr
			}
		}
		portfolioVol := math.Sqrt(math.Max(portfolioVariance, 0))

		// ── undiversified vol = weighted sum of individual vols ──
		var undiversifiedVol float64
		for _, a := range assets {
			undiversifiedVol += req.Weights[a.Symbol] * volMap[a.Symbol]
		}

		diversificationRatio := 0.0
		if portfolioVol > 0 {
			diversificationRatio = undiversifiedVol / portfolioVol
		}

		// ── portfolio vol per regime cluster ──
		type regimeVol struct {
			ClusterID int     `json:"cluster_id"`
			Label     string  `json:"label"`
			Vol       float64 `json:"vol"`
		}
		var regimeVols []regimeVol

		var clusters []struct {
			ClusterID int    `db:"cluster_id"`
			Label     string `db:"label"`
		}
		db.SelectContext(ctx, &clusters, `
			SELECT DISTINCT cluster_id, label
			FROM cluster_profiles
			WHERE window_days = $1
			ORDER BY cluster_id
		`, req.WindowDays)

		for _, cluster := range clusters {
			var clusterVar float64
			for _, ai := range assets {
				for _, aj := range assets {
					wi := req.Weights[ai.Symbol]
					wj := req.Weights[aj.Symbol]
					si := volMap[ai.Symbol]
					sj := volMap[aj.Symbol]

					corr := 1.0
					if ai.Symbol != aj.Symbol {
						var avgCorr *float64
						db.QueryRowContext(ctx, `
							SELECT AVG(c.correlation)
							FROM correlations c
							JOIN regime_clusters rc
							  ON rc.time = c.time AND rc.window_days = c.window_days
							JOIN assets a ON a.id = c.asset_a_id
							JOIN assets b ON b.id = c.asset_b_id
							WHERE rc.cluster_id = $1
							  AND rc.window_days = $2
							  AND c.window_days = $2
							  AND ((a.symbol = $3 AND b.symbol = $4)
							   OR  (a.symbol = $4 AND b.symbol = $3))
						`, cluster.ClusterID, req.WindowDays,
							ai.Symbol, aj.Symbol).Scan(&avgCorr)
						if avgCorr != nil {
							corr = *avgCorr
						} else {
							corr = 0
						}
					}
					clusterVar += wi * wj * si * sj * corr
				}
			}
			regimeVols = append(regimeVols, regimeVol{
				ClusterID: cluster.ClusterID,
				Label:     cluster.Label,
				Vol:       math.Sqrt(math.Max(clusterVar, 0)),
			})
		}

		// ── portfolio return on historical analogue dates ──
		type analogueReturn struct {
			Date   string  `json:"date"`
			Return float64 `json:"return"`
		}
		var analogueReturns []analogueReturn

		var analogueDates []struct {
			Time time.Time `db:"time"`
		}
		db.SelectContext(ctx, &analogueDates, `
			WITH today_vec AS (
				SELECT asset_a_id, asset_b_id, zscore
				FROM correlations
				WHERE window_days = $1
				  AND time = (SELECT MAX(time) FROM correlations WHERE window_days = $1)
			),
			similarities AS (
				SELECT c.time,
				       SUM(c.zscore * t.zscore) /
				       NULLIF(SQRT(SUM(c.zscore*c.zscore)) *
				              SQRT(SUM(t.zscore*t.zscore)), 0) as similarity
				FROM correlations c
				JOIN today_vec t ON t.asset_a_id = c.asset_a_id
				  AND t.asset_b_id = c.asset_b_id
				WHERE c.window_days = $1
				GROUP BY c.time
				HAVING COUNT(*) > 10
			)
			SELECT time FROM similarities
			WHERE similarity > 0.85
			  AND time < (SELECT MAX(time) FROM correlations WHERE window_days = $1)
			ORDER BY similarity DESC
			LIMIT 10
		`, req.WindowDays)

		for _, ad := range analogueDates {
			var portReturn float64
			for _, a := range assets {
				var ret *float64
				db.QueryRowContext(ctx, `
					SELECT log_return FROM returns
					WHERE asset_id = $1 AND time > $2
					ORDER BY time ASC LIMIT 1
				`, a.ID, ad.Time).Scan(&ret)
				if ret != nil {
					portReturn += req.Weights[a.Symbol] * (*ret)
				}
			}
			analogueReturns = append(analogueReturns, analogueReturn{
				Date:   ad.Time.Format("2006-01-02"),
				Return: portReturn,
			})
		}

		writeJSON(w, 200, map[string]any{
			"portfolio_vol":         portfolioVol,
			"undiversified_vol":     undiversifiedVol,
			"diversification_ratio": diversificationRatio,
			"asset_vols":            vols,
			"regime_vols":           regimeVols,
			"analogue_returns":      analogueReturns,
		})
	}
}

func handleFactorExposures(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var rows []struct {
			Symbol   string  `db:"symbol"    json:"symbol"`
			Factor   string  `db:"factor"    json:"factor"`
			Beta     float64 `db:"beta"      json:"beta"`
			RSquared float64 `db:"r_squared" json:"r_squared"`
		}
		err := db.Select(&rows, `
			SELECT a.symbol, fe.factor, fe.beta, fe.r_squared
			FROM factor_exposures fe
			JOIN assets a ON a.id = fe.asset_id
			WHERE DATE_TRUNC('day', fe.time) = (
				SELECT DATE_TRUNC('day', MAX(time)) FROM factor_exposures
			)
			ORDER BY a.symbol, fe.factor
		`)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleChangePoints(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		var rows []struct {
			ChangeDate   string  `db:"change_date"   json:"change_date"`
			SymbolA      string  `db:"symbol_a"      json:"symbol_a"`
			SymbolB      string  `db:"symbol_b"      json:"symbol_b"`
			ZScoreBefore float64 `db:"zscore_before" json:"zscore_before"`
			ZScoreAfter  float64 `db:"zscore_after"  json:"zscore_after"`
			Magnitude    float64 `db:"magnitude"     json:"magnitude"`
		}
		err := db.Select(&rows, `
			SELECT
				to_char(cp.change_date, 'YYYY-MM-DD') as change_date,
				a.symbol as symbol_a,
				b.symbol as symbol_b,
				cp.zscore_before,
				cp.zscore_after,
				cp.magnitude
			FROM change_points cp
			JOIN assets a ON a.id = cp.asset_a_id
			JOIN assets b ON b.id = cp.asset_b_id
			WHERE cp.window_days = $1
			ORDER BY cp.magnitude DESC, cp.change_date DESC
			LIMIT 50
		`, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleSystemicRisk(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		var rows []struct {
			Time  string  `db:"time" json:"time"`
			Score float64 `db:"score" json:"score"`
		}
		err := db.Select(&rows, `
    SELECT
        to_char(time, 'YYYY-MM-DD') as time,
        AVG(ABS(c.correlation)) as score
    FROM correlations c
    WHERE c.window_days = $1
    GROUP BY c.time
    ORDER BY c.time ASC
`, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		if len(rows) < 2 {
			writeJSON(w, 200, map[string]any{"history": rows})
			return
		}

		var sum float64
		for _, r := range rows {
			sum += r.Score
		}
		mean := sum / float64(len(rows))

		var variance float64
		for _, r := range rows {
			diff := r.Score - mean
			variance += diff * diff
		}
		stddev := math.Sqrt(variance / float64(len(rows)-1))

		current := rows[len(rows)-1].Score
		zscore := 0.0
		if stddev > 0 {
			zscore = (current - mean) / stddev
		}
		writeJSON(w, 200, map[string]any{
			"current": current,
			"zscore":  zscore,
			"mean":    mean,
			"history": rows,
		})
	}
}

func handleTransitionMatrix(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		type episodeBoundary struct {
			EpisodeEnd   time.Time `db:"episode_end"`
			EpisodeStart time.Time `db:"episode_start"`
		}

		// load cluster sequence in order
		var sequence []struct {
			ClusterID int `db:"cluster_id"`
		}
		if err := db.Select(&sequence, `
			SELECT rc.cluster_id
			FROM regime_clusters rc
			WHERE rc.window_days = $1
			  AND EXTRACT(DOW FROM rc.time) = 1  -- Mondays only
			ORDER BY rc.time ASC
		`, window); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}

		if len(sequence) < 10 {
			sequence = nil
			if err := db.Select(&sequence, `
				WITH numbered AS (
					SELECT cluster_id,
					       ROW_NUMBER() OVER (ORDER BY time ASC) as rn
					FROM regime_clusters
					WHERE window_days = $1
				)
				SELECT cluster_id FROM numbered
				WHERE rn % 5 = 0
				ORDER BY rn ASC
			`, window); err != nil {
				writeJSON(w, 500, map[string]string{"error": err.Error()})
				return
			}
		}

		if len(sequence) < 2 {
			writeJSON(w, 200, map[string]any{
				"probabilities": [][]float64{},
				"counts":        [][]int{},
				"profiles":      []any{},
				"note":          "not enough data",
			})
			return
		}

		type transition struct {
			from int
			to   int
		}
		var transitions []transition
		prev := sequence[0].ClusterID
		for i := 1; i < len(sequence); i++ {
			curr := sequence[i].ClusterID
			if curr != prev {
				transitions = append(transitions, transition{prev, curr})
			}
			prev = curr
		}

		k := 4
		counts := make([][]int, k)
		for i := range counts {
			counts[i] = make([]int, k)
		}
		for _, t := range transitions {
			if t.from < k && t.to < k {
				counts[t.from][t.to]++
			}
		}

		// normalize to probabilities
		probs := make([][]float64, k)
		for i := range probs {
			probs[i] = make([]float64, k)
			var rowSum int
			for j := 0; j < k; j++ {
				rowSum += counts[i][j]
			}
			if rowSum > 0 {
				for j := 0; j < k; j++ {
					probs[i][j] = float64(counts[i][j]) / float64(rowSum)
				}
			}
		}

		// load cluster labels
		var profiles []struct {
			ClusterID int    `db:"cluster_id" json:"cluster_id"`
			Label     string `db:"label"      json:"label"`
		}
		db.Select(&profiles, `
			SELECT cluster_id, label
			FROM cluster_profiles
			WHERE window_days = $1
			ORDER BY cluster_id
		`, window)

		// compute most likely next regime from current
		var currentCluster int
		db.QueryRowContext(r.Context(), `
			SELECT cluster_id FROM regime_clusters
			WHERE window_days = $1
			ORDER BY time DESC LIMIT 1
		`, window).Scan(&currentCluster)

		// find most likely transition from current regime
		mostLikelyNext := -1
		maxProb := 0.0
		for j := 0; j < k; j++ {
			if j != currentCluster && probs[currentCluster][j] > maxProb {
				maxProb = probs[currentCluster][j]
				mostLikelyNext = j
			}
		}

		writeJSON(w, 200, map[string]any{
			"probabilities":    probs,
			"counts":           counts,
			"profiles":         profiles,
			"current_cluster":  currentCluster,
			"most_likely_next": mostLikelyNext,
			"transition_count": len(transitions),
		})
	}
}

func handleEpisodes(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		var rows []struct {
			EpisodeStart string  `db:"episode_start" json:"episode_start"`
			EpisodeEnd   string  `db:"episode_end"   json:"episode_end"`
			SymbolA      string  `db:"symbol_a"      json:"symbol_a"`
			SymbolB      string  `db:"symbol_b"      json:"symbol_b"`
			PeakZScore   float64 `db:"peak_zscore"   json:"peak_zscore"`
			DurationDays int     `db:"duration_days" json:"duration_days"`
		}
		err := db.Select(&rows, `
            SELECT
                to_char(ae.episode_start, 'YYYY-MM-DD') as episode_start,
                to_char(ae.episode_end,   'YYYY-MM-DD') as episode_end,
                a.symbol as symbol_a,
                b.symbol as symbol_b,
                ae.peak_zscore,
                ae.duration_days
            FROM anomaly_episodes ae
            JOIN assets a ON a.id = ae.asset_a_id
            JOIN assets b ON b.id = ae.asset_b_id
            WHERE ae.window_days = $1
            ORDER BY ABS(ae.peak_zscore) DESC
            LIMIT 50
        `, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	}
}

func handleWhatHappensNext(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		horizons := []int{5, 10, 20}

		var assets []struct {
			ID     int    `db:"id"`
			Symbol string `db:"symbol"`
		}
		db.Select(&assets, `SELECT id, symbol FROM assets ORDER BY id`)

		type priceRow struct {
			AssetID int       `db:"asset_id"`
			Time    time.Time `db:"time"`
			Close   float64   `db:"close"`
		}
		var allPrices []priceRow
		db.Select(&allPrices, `
			SELECT asset_id, time, close FROM prices ORDER BY asset_id, time ASC
		`)

		type priceSeries struct {
			dates  []time.Time
			prices map[time.Time]float64
			idx    map[time.Time]int
		}
		seriesMap := map[int]*priceSeries{}
		for _, p := range allPrices {
			if seriesMap[p.AssetID] == nil {
				seriesMap[p.AssetID] = &priceSeries{
					prices: map[time.Time]float64{},
					idx:    map[time.Time]int{},
				}
			}
			t := p.Time.Truncate(24 * time.Hour)
			seriesMap[p.AssetID].prices[t] = p.Close
			seriesMap[p.AssetID].dates = append(seriesMap[p.AssetID].dates, t)
		}
		for _, s := range seriesMap {
			sort.Slice(s.dates, func(i, j int) bool { return s.dates[i].Before(s.dates[j]) })
			for i, d := range s.dates {
				s.idx[d] = i
			}
		}

		fwdReturns := func(signalDate time.Time) map[string]map[int]float64 {
			result := map[string]map[int]float64{}
			for _, a := range assets {
				s := seriesMap[a.ID]
				if s == nil {
					continue
				}
				t := signalDate.Truncate(24 * time.Hour)
				idx, ok := s.idx[t]
				if !ok {
					continue
				}
				result[a.Symbol] = map[int]float64{}
				for _, h := range horizons {
					futureIdx := idx + h
					if futureIdx >= len(s.dates) {
						continue
					}
					entry := s.prices[t]
					exit := s.prices[s.dates[futureIdx]]
					if entry > 0 {
						result[a.Symbol][h] = math.Log(exit / entry)
					}
				}
			}
			return result
		}

		type analogueOutcome struct {
			Date         string                        `json:"date"`
			Similarity   float64                       `json:"similarity"`
			AssetReturns map[string]map[string]float64 `json:"asset_returns"`
		}

		type corrRow struct {
			Time     time.Time `db:"time"`
			AssetAID int       `db:"asset_a_id"`
			AssetBID int       `db:"asset_b_id"`
			ZScore   float64   `db:"zscore"`
		}
		var corrRows []corrRow
		db.Select(&corrRows, `
			SELECT time, asset_a_id, asset_b_id, COALESCE(zscore, 0) as zscore
			FROM correlations
			WHERE window_days = $1
			ORDER BY time ASC, asset_a_id, asset_b_id
		`, window)

		pairKeySet := map[string]bool{}
		var pairKeys []string
		for _, r := range corrRows {
			k := fmt.Sprintf("%d_%d", r.AssetAID, r.AssetBID)
			if !pairKeySet[k] {
				pairKeys = append(pairKeys, k)
				pairKeySet[k] = true
			}
		}
		sort.Strings(pairKeys)

		type dayVec struct {
			date   time.Time
			values map[string]float64
		}
		dayMap := map[time.Time]*dayVec{}
		var latestDate time.Time

		for _, r := range corrRows {
			d := r.Time.Truncate(24 * time.Hour)
			if dayMap[d] == nil {
				dayMap[d] = &dayVec{date: d, values: map[string]float64{}}
			}
			dayMap[d].values[fmt.Sprintf("%d_%d", r.AssetAID, r.AssetBID)] = r.ZScore
			if d.After(latestDate) {
				latestDate = d
			}
		}

		toSlice := func(dv *dayVec) []float64 {
			v := make([]float64, len(pairKeys))
			for i, k := range pairKeys {
				v[i] = dv.values[k]
			}
			return v
		}

		todayEntry := dayMap[latestDate]
		var analogueOutcomes []analogueOutcome

		if todayEntry != nil {
			todaySlice := toSlice(todayEntry)
			var todayMag float64
			for _, v := range todaySlice {
				todayMag += v * v
			}
			todayMag = math.Sqrt(todayMag)

			type cand struct {
				date time.Time
				sim  float64
			}
			var cands []cand
			minPairs := len(pairKeys) / 2

			for d, dv := range dayMap {
				if d.Equal(latestDate) {
					continue
				}
				if len(dv.values) < minPairs {
					continue
				}
				vec := toSlice(dv)
				var dot, mag float64
				for i, v := range vec {
					dot += todaySlice[i] * v
					mag += v * v
				}
				mag = math.Sqrt(mag)
				if mag == 0 || todayMag == 0 {
					continue
				}
				cands = append(cands, cand{d, dot / (todayMag * mag)})
			}
			sort.Slice(cands, func(i, j int) bool {
				return cands[i].sim > cands[j].sim
			})

			minSep := 45 * 24 * time.Hour
			var selected []cand
			for _, c := range cands {
				tooClose := false
				for _, s := range selected {
					diff := c.date.Sub(s.date)
					if diff < 0 {
						diff = -diff
					}
					if diff < minSep {
						tooClose = true
						break
					}
				}
				if !tooClose {
					selected = append(selected, c)
				}
				if len(selected) >= 8 {
					break
				}
			}

			for _, s := range selected {
				fwd := fwdReturns(s.date)
				assetRets := map[string]map[string]float64{}
				for sym, hMap := range fwd {
					assetRets[sym] = map[string]float64{}
					for h, v := range hMap {
						assetRets[sym][fmt.Sprintf("%dd", h)] = v
					}
				}
				analogueOutcomes = append(analogueOutcomes, analogueOutcome{
					Date:         s.date.Format("2006-01-02"),
					Similarity:   s.sim,
					AssetReturns: assetRets,
				})
			}
		}

		type transitionInstance struct {
			TransitionDate string                        `json:"transition_date"`
			FromLabel      string                        `json:"from_label"`
			ToLabel        string                        `json:"to_label"`
			AssetReturns   map[string]map[string]float64 `json:"asset_returns"`
		}

		type transitionSummary struct {
			FromLabel   string                        `json:"from_label"`
			ToLabel     string                        `json:"to_label"`
			Probability float64                       `json:"probability"`
			Instances   []transitionInstance          `json:"instances"`
			AvgReturns  map[string]map[string]float64 `json:"avg_returns"`
		}

		var currentCluster int
		db.QueryRowContext(r.Context(), `
			SELECT cluster_id FROM regime_clusters
			WHERE window_days = $1
			ORDER BY time DESC LIMIT 1
		`, window).Scan(&currentCluster)

		type clusterLabel struct {
			ClusterID int    `db:"cluster_id"`
			Label     string `db:"label"`
		}
		var clusterLabels []clusterLabel
		db.Select(&clusterLabels, `
			SELECT cluster_id, label FROM cluster_profiles
			WHERE window_days = $1 ORDER BY cluster_id
		`, window)
		labelMap := map[int]string{}
		for _, cl := range clusterLabels {
			labelMap[cl.ClusterID] = cl.Label
		}

		var clusterSeq []struct {
			Time      time.Time `db:"time"`
			ClusterID int       `db:"cluster_id"`
		}
		db.Select(&clusterSeq, `
			SELECT time, cluster_id FROM regime_clusters
			WHERE window_days = $1
			  AND EXTRACT(DOW FROM time) = 1
			ORDER BY time ASC
		`, window)

		var tInstances []transitionInstance
		var mostLikelyNext = -1
		nextCounts := map[int]int{}

		for i := 1; i < len(clusterSeq); i++ {
			prev := clusterSeq[i-1]
			curr := clusterSeq[i]
			if prev.ClusterID == currentCluster && curr.ClusterID != currentCluster {
				nextCounts[curr.ClusterID]++
				if mostLikelyNext == -1 || nextCounts[curr.ClusterID] > nextCounts[mostLikelyNext] {
					mostLikelyNext = curr.ClusterID
				}

				fwd := fwdReturns(curr.Time)
				assetRets := map[string]map[string]float64{}
				for sym, hMap := range fwd {
					assetRets[sym] = map[string]float64{}
					for h, v := range hMap {
						assetRets[sym][fmt.Sprintf("%dd", h)] = v
					}
				}
				tInstances = append(tInstances, transitionInstance{
					TransitionDate: curr.Time.Format("2006-01-02"),
					FromLabel:      labelMap[prev.ClusterID],
					ToLabel:        labelMap[curr.ClusterID],
					AssetReturns:   assetRets,
				})
			}
		}

		avgReturns := map[string]map[string]float64{}
		if len(tInstances) > 0 {
			for _, inst := range tInstances {
				for sym, hMap := range inst.AssetReturns {
					if avgReturns[sym] == nil {
						avgReturns[sym] = map[string]float64{}
					}
					for h, v := range hMap {
						avgReturns[sym][h] += v
					}
				}
			}
			n := float64(len(tInstances))
			for sym := range avgReturns {
				for h := range avgReturns[sym] {
					avgReturns[sym][h] /= n
				}
			}
		}

		totalNext := 0
		for _, c := range nextCounts {
			totalNext += c
		}
		prob := 0.0
		if totalNext > 0 && mostLikelyNext >= 0 {
			prob = float64(nextCounts[mostLikelyNext]) / float64(totalNext)
		}

		var tSummary *transitionSummary
		if mostLikelyNext >= 0 {
			tSummary = &transitionSummary{
				FromLabel:   labelMap[currentCluster],
				ToLabel:     labelMap[mostLikelyNext],
				Probability: prob,
				Instances:   tInstances,
				AvgReturns:  avgReturns,
			}
		}

		writeJSON(w, 200, map[string]any{
			"analogues":  analogueOutcomes,
			"transition": tSummary,
			"window":     window,
			"as_of":      latestDate.Format("2006-01-02"),
		})
	}
}

func handlePCA(db *sqlx.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}
		var points []struct {
			Time      string  `db:"time" json:"time"`
			PC1       float64 `db:"pc1" json:"pc1"`
			PC2       float64 `db:"pc2" json:"pc2"`
			ClusterID int     `db:"cluster_id" json:"cluster_id"`
		}
		if err := db.Select(&points, `
			SELECT to_char(time, 'YYYY-MM-DD') as time,
		       pc1, pc2, cluster_id
			FROM pca_points
			WHERE window_days = $1
			ORDER BY time ASC
		`, window); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		var variance struct {
			PC1Variance float64 `db:"pc1_variance" json:"pc1_variance"`
			PC2Variance float64 `db:"pc2_variance" json:"pc2_variance"`
		}
		db.QueryRowxContext(r.Context(), `
			SELECT pc1_variance, pc2_variance
			FROM pca_variance WHERE window_days = $1
		`, window).StructScan(&variance)

		var clusterProfiles []struct {
			ClusterID int    `db:"cluster_id" json:"cluster_id"`
			Label     string `db:"label"      json:"label"`
		}
		db.Select(&clusterProfiles, `
			SELECT cluster_id, label FROM cluster_profiles
			WHERE window_days = $1 ORDER BY cluster_id
		`, window)
		writeJSON(w, 200, map[string]any{
			"points":   points,
			"variance": variance,
			"profiles": clusterProfiles,
		})
	}
}
