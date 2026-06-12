package main

import (
	"math"
	"sort"
)

// carryScore approximates carry as annualized return divided by realized vol
func carryScore(prices []float64, logReturns []float64) float64 {
	if len(prices) < 252 || len(logReturns) < 252 {
		return 0
	}
	// annualized return over last 252 days
	curr := prices[len(prices)-1]
	prev := prices[len(prices)-252]
	if prev <= 0 {
		return 0
	}
	annualReturn := math.Log(curr / prev)

	vol := realizedVol(logReturns[len(logReturns)-252:])
	if prev <= 0 {
		return 0
	}
	return annualReturn / vol
}

// defensiveScore measures how well an asset holds up during stress
// computed as negative correlation to VIX over 60 days
// (assets that go UP when VIX goes up are LESS defensive from equity perspective)
// we want assets uncorrelated or negatively correlated with VIX
func defensiveScore(assetReturns []float64, vixReturns []float64) float64 {
	window := 60
	if len(assetReturns) < window || len(vixReturns) < window {
		return 0
	}
	a := assetReturns[len(assetReturns)-window:]
	v := vixReturns[len(vixReturns)-window:]
	corr := pearson(a, v)
	return -corr
}

// lowVolScore is the inverse of 63-day realized volatility
// normalized so lower vol = higher score
func lowVolScore(logReturns []float64) float64 {
	window := 63
	if len(logReturns) < window {
		return 0
	}
	vol := realizedVol(logReturns[len(logReturns)-window:])
	if vol == 0 {
		return 0
	}
	return 1.0 / vol
}

func maxDrawdown(prices []float64) float64 {
	if len(prices) == 0 {
		return 0
	}
	peak := prices[0]
	maxDD := 0.0
	for _, p := range prices {
		if p > peak {
			peak = p
		}
		dd := (peak - p) / peak
		if dd > maxDD {
			maxDD = dd
		}
	}
	return maxDD
}

func pearson(x, y []float64) float64 {
	n := len(x)
	if n < 2 || n != len(y) {
		return 0
	}
	var sumX, sumY, sumXY, sumX2, sumY2 float64
	for i := 0; i < n; i++ {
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
	mean := sum / float64(n)
	var variance float64
	for _, r := range returns {
		diff := r - mean
		variance += diff * diff
	}
	return math.Sqrt(variance/float64(n-1)) * math.Sqrt(252)
}

func rankScores(scores []float64) []int {
	type indexed struct {
		idx   int
		score float64
	}
	items := make([]indexed, len(scores))
	for i, s := range scores {
		items[i] = indexed{i, s}
	}
	sort.Slice(items, func(a, b int) bool {
		return items[a].score > items[b].score
	})
	ranks := make([]int, len(scores))
	for rank, item := range items {
		ranks[item.idx] = rank + 1
	}
	return ranks
}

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
