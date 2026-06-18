package main

import "math"

func pelt(series []float64, penalty float64) []int {
	n := len(series)
	if n < 4 {
		return nil
	}

	// cost[i][j] = cost of segment from i to j (exclusive)
	// using mean-shift cost: sum of squared deviations from segment mean
	segCost := func(start, end int) float64 {
		if end <= start {
			return 0
		}
		seg := series[start:end]
		var sum float64
		for _, v := range seg {
			sum += v
		}
		mean := sum / float64(len(seg))
		var cost float64
		for _, v := range seg {
			diff := v - mean
			cost += diff * diff
		}
		return cost
	}

	F := make([]float64, n+1)
	F[0] = -penalty

	cp := make([]int, n+1)

	R := []int{0}

	for t := 1; t <= n; t++ {
		minCost := math.MaxFloat64
		minIdx := 0

		for _, s := range R {
			cost := F[s] + segCost(s, t) + penalty
			if cost < minCost {
				minCost = cost
				minIdx = s
			}
		}

		F[t] = minCost
		cp[t] = minIdx

		pruned := []int{}
		for _, s := range R {
			if F[s]+segCost(s, t) <= F[t] {
				pruned = append(pruned, s)
			}
		}
		R = append(pruned, t)
	}
	var changePoints []int
	t := n
	for {
		s := cp[t]
		if s == 0 {
			break
		}
		changePoints = append([]int{s}, changePoints...)
		t = s
	}

	return changePoints
}

// adaptivePenalty computes a data-driven penalty using BIC-like criterion
// n = series length, sigma = noise estimate
func adaptivePenalty(n int, sigma float64) float64 {
	if sigma == 0 {
		sigma = 1
	}
	// BIC penalty: log(n) * sigma^2
	return math.Log(float64(n)) * sigma * sigma
}

func stddev(series []float64) float64 {
	n := len(series)
	if n < 2 {
		return 1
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
	return math.Sqrt(variance / float64(n-1))
}

func segmentMean(series []float64, start, end int) float64 {
	if start >= end || end > len(series) {
		return 0
	}
	var sum float64
	for _, v := range series[start:end] {
		sum += v
	}
	return sum / float64(end-start)
}
