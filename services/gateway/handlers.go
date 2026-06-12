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
            SELECT a.symbol, r.factor, r.raw_score, r.zscore, r.rank
            FROM risk_premia r
            JOIN assets a ON a.id = r.asset_id
            WHERE DATE_TRUNC('day', r.time) = (
                SELECT DATE_TRUNC('day', MAX(time)) FROM risk_premia
            )
            ORDER BY r.factor, r.rank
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
		type corrRow struct {
			Time        time.Time `db:"time"`
			AssetAID    int       `db:"asset_a_id"`
			AssetBID    int       `db:"asset_b_id"`
			Correlation float64   `db:"correlation"`
		}
		var rows []corrRow
		err := db.Select(&rows, `
    		SELECT time, asset_a_id, asset_b_id, zscore as correlation
    		FROM correlations
    		WHERE window_days = $1
    		  AND zscore IS NOT NULL
    		ORDER BY time ASC, asset_a_id, asset_b_id
		`, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		if len(rows) == 0 {
			writeJSON(w, 200, []any{})
			return
		}

		// group by date → vector of correlation values
		type dayVector struct {
			date   time.Time
			values map[string]float64
		}

		dayMap := map[time.Time]*dayVector{}
		for _, row := range rows {
			d := row.Time.Truncate(24 * time.Hour)
			if _, ok := dayMap[d]; !ok {
				dayMap[d] = &dayVector{date: d, values: map[string]float64{}}
			}
			key := fmt.Sprintf("%d_%d", row.AssetAID, row.AssetBID)
			dayMap[d].values[key] = row.Correlation
		}
		var today time.Time
		for d := range dayMap {
			if d.After(today) {
				today = d
			}
		}
		todayVec := dayMap[today]
		if todayVec == nil {
			writeJSON(w, 200, []any{})
			return
		}

		// build consistent key ordering
		keys := make([]string, 0, len(todayVec.values))
		for k := range todayVec.values {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		toSlice := func(dv *dayVector) []float64 {
			v := make([]float64, len(keys))
			for i, k := range keys {
				v[i] = dv.values[k]
			}
			return v
		}

		todaySlice := toSlice(todayVec)

		type analogue struct {
			Date       string  `json:"date"`
			Similarity float64 `json:"similarity"`
		}
		var analogues []analogue

		for d, dv := range dayMap {
			if d.Equal(today) {
				continue
			}
			if len(dv.values) < len(keys)/2 {
				continue // skip sparse days
			}
			sim := cosineSimilarity(todaySlice, toSlice(dv))
			analogues = append(analogues, analogue{
				Date:       d.Format("2006-01-02"),
				Similarity: sim,
			})
		}
		sort.Slice(analogues, func(i, j int) bool {
			return analogues[i].Similarity > analogues[j].Similarity
		})
		if len(analogues) > 10 {
			analogues = analogues[:10]
		}

		writeJSON(w, 200, analogues)
	}
}

func cosineSimilarity(a, b []float64) float64 {
	if len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		dot += a[i] * b[i]
		normA += a[i] * a[i]
		normB += b[i] * b[i]
	}
	denom := math.Sqrt(normA) * math.Sqrt(normB)
	if denom == 0 {
		return 0
	}
	return dot / denom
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
		symbolA := chi.URLParam(r, "symbolA")
		symbolB := chi.URLParam(r, "symbolB")
		windowStr := r.URL.Query().Get("window")
		window := 60
		if windowStr != "" {
			if v, err := strconv.Atoi(windowStr); err == nil {
				window = v
			}
		}

		var rows []struct {
			Symbol       string  `db:"symbol"        json:"symbol"`
			HorizonDays  int     `db:"horizon_days"  json:"horizon_days"`
			AvgReturn    float64 `db:"avg_return"    json:"avg_return"`
			MedianReturn float64 `db:"median_return" json:"median_return"`
			WinRate      float64 `db:"win_rate"      json:"win_rate"`
			SampleCount  int     `db:"sample_count"  json:"sample_count"`
		}
		err := db.Select(&rows, `
			SELECT a.symbol, fr.horizon_days,
			       fr.avg_return, fr.median_return,
			       fr.win_rate,   fr.sample_count
			FROM forward_returns fr
			JOIN assets a ON a.id = fr.triggered_asset
			JOIN assets aa ON aa.id = fr.asset_a_id
			JOIN assets ab ON ab.id = fr.asset_b_id
			WHERE (aa.symbol = $1 AND ab.symbol = $2)
			   OR (aa.symbol = $2 AND ab.symbol = $1)
			  AND fr.window_days = $3
			ORDER BY a.symbol, fr.horizon_days
		`, symbolA, symbolB, window)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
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
