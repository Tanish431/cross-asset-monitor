package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/tanish/cross-asset-monitor/internal/models"
)

const yahooURL = "https://query2.finance.yahoo.com/v8/finance/chart/%s?period1=%d&period2=%d&interval=1d&events=history"

type yahooResponse struct {
	Chart struct {
		Result []struct {
			Timestamp  []int64 `json:"timestamp"`
			Indicators struct {
				Quote []struct {
					Open   []float64 `json:"open"`
					High   []float64 `json:"high"`
					Low    []float64 `json:"low"`
					Close  []float64 `json:"close"`
					Volume []float64 `json:"volume"`
				} `json:"quote"`
			} `json:"indicators"`
		} `json:"result"`
		Error *struct {
			Code        string `json:"code"`
			Description string `json:"description"`
		} `json:"error"`
	} `json:"chart"`
}

func fetchYahoo(symbol string, from, to time.Time) ([]models.Price, error) {
	encoded := url.QueryEscape(symbol)
	uri := fmt.Sprintf(yahooURL, encoded, from.Unix(), to.Unix())

	req, err := http.NewRequest("GET", uri, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")
	req.Header.Set("Accept", "application/json")

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)

	if err != nil {
		return nil, fmt.Errorf("http error for %s: %w", symbol, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("yahoo returned %d for %s: %s", resp.StatusCode, symbol, string(body))
	}

	var yr yahooResponse
	if err := json.NewDecoder(resp.Body).Decode(&yr); err != nil {
		return nil, fmt.Errorf("json decode error for %s: %w", symbol, err)
	}

	if yr.Chart.Error != nil {
		return nil, fmt.Errorf("yahoo error for %s: %s", symbol, yr.Chart.Error.Description)
	}
	if len(yr.Chart.Result) == 0 {
		return nil, fmt.Errorf("no data returned for %s", symbol)
	}

	result := yr.Chart.Result[0]
	quote := result.Indicators.Quote[0]
	prices := make([]models.Price, 0, len(result.Timestamp))

	for i, ts := range result.Timestamp {
		if i >= len(quote.Close) || quote.Close[i] == 0 {
			continue
		}
		prices = append(prices, models.Price{
			Time:   time.Unix(ts, 0).UTC(),
			Open:   safeIndex(quote.Open, i),
			High:   safeIndex(quote.High, i),
			Low:    safeIndex(quote.Low, i),
			Close:  quote.Close[i],
			Volume: safeIndex(quote.Volume, i),
		})
	}
	return prices, nil
}

// safeIndex returns 0 if index is out of bounds (yahoo occasionally returns
// shorter slices for some fields like volume on index symbols)
func safeIndex(s []float64, i int) float64 {
	if i < len(s) {
		return s[i]
	}
	return 0
}
