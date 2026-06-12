package main

import "math"

func sma(prices []float64, n int) float64 {
	if len(prices) < n {
		return 0
	}
	slice := prices[len(prices)-n:]
	var sum float64
	for _, v := range slice {
		sum += v
	}
	return sum / float64(n)
}

func trendScore(prices []float64) float64 {
	if len(prices) < 200 {
		return 0
	}
	current := prices[len(prices)-1]
	ma200 := sma(prices, 200)
	if current > ma200 {
		return 1
	}
	return -1
}

func momentumScore(prices []float64) float64 {
	if len(prices) < 252 {
		return 0
	}
	current := prices[len(prices)-1]
	oneMonth := prices[len(prices)-21]
	oneYear := prices[len(prices)-252]

	if oneMonth <= 0 || oneYear <= 0 {
		return 0
	}

	ret12m := math.Log(current / oneYear)
	ret1m := math.Log(current / oneMonth)
	return ret12m - ret1m
}

// volRegime returns ratio of 20-day realized vol to 252-day realized vol

func volRegime(logReturns []float64) float64 {
	if len(logReturns) < 252 {
		return 1
	}

	vol20 := realizedVol(logReturns[len(logReturns)-20:])
	vol252 := realizedVol(logReturns[len(logReturns)-252:])

	if vol252 == 0 {
		return 1
	}
	return vol20 / vol252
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
	mean := sum / float64(n)
	var variance float64
	for _, r := range returns {
		diff := r - mean
		variance += diff * diff
	}
	// annualize: multiply daily vol by sqrt(252)
	return math.Sqrt(variance/float64(n-1)) * math.Sqrt(252)
}

// crossSectionalZscore normalizes a slice of values across assets
func crossSectionalZscore(values []float64) []float64 {
	n := len(values)
	if n < 2 {
		return values
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(n)
	var variance float64
	for _, v := range values {
		diff := v - mean
		variance += diff * diff
	}
	stddev := math.Sqrt(variance / float64(n-1))
	zscores := make([]float64, n)
	if stddev == 0 {
		return zscores
	}
	for i, v := range values {
		zscores[i] = (v - mean) / stddev
	}
	return zscores
}
