package main

import "math"

func pearson(x, y []float64) float64 {
	n := len(x)
	if n < 2 {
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

// rollingCorrelations computes Pearson correlation over a sliding window
func rollingCorrelations(x, y []float64, window int) []float64 {
	if len(x) < window || len(y) < window {
		return nil
	}
	results := make([]float64, len(x)-window+1)
	for i := range results {
		results[i] = pearson(x[i:i+window], y[i:i+window])
	}
	return results
}

func latestWindowCorrelation(x, y []float64, window int) float64 {
	if len(x) < window || len(y) < window {
		return 0
	}
	return pearson(x[len(x)-window:], y[len(y)-window:])
}

func zscore(series []float64) float64 {
	n := len(series)
	if n < 2 {
		return 0
	}
	var sum float64
	for _, v := range series {
		sum += v
	}
	mean := sum / float64(n)

	var variance float64
	for _, v := range series {
		diff := v - mean
		variance += diff * diff
	}
	stddev := math.Sqrt(variance / float64(n-1))
	if stddev == 0 {
		return 0
	}
	// z-score of the most recent value
	return (series[n-1] - mean) / stddev
}
