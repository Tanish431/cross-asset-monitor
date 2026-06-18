package main

import (
	"math"
	"math/rand"
	"sort"
)

type vector = []float64

func kMeans(data []vector, k, maxIter int) (assignments []int, centroids []vector) {
	n := len(data)
	if n == 0 || k >= n {
		return nil, nil
	}
	dim := len(data[0])

	centroids = kMeansPlusPlus(data, k)
	assignments = make([]int, n)

	for iter := 0; iter < maxIter; iter++ {
		changed := false
		for i, point := range data {
			nearest := nearestCentroid(point, centroids)
			if nearest != assignments[i] {
				assignments[i] = nearest
				changed = true
			}
		}
		if !changed {
			break
		}

		newCentroids := make([]vector, k)
		counts := make([]int, k)
		for c := range newCentroids {
			newCentroids[c] = make(vector, dim)
		}
		for i, point := range data {
			c := assignments[i]
			counts[c]++
			for d := range point {
				newCentroids[c][d] += point[d]
			}
		}
		for c := range newCentroids {
			if counts[c] > 0 {
				for d := range newCentroids[c] {
					newCentroids[c][d] /= float64(counts[c])
				}
			}
		}
		centroids = newCentroids
	}
	return assignments, centroids
}

func kMeansPlusPlus(data []vector, k int) []vector {
	centroids := []vector{data[rand.Intn(len(data))]}

	for len(centroids) < k {
		distances := make([]float64, len(data))
		total := 0.0
		for i, point := range data {
			d := math.MaxFloat64
			for _, c := range centroids {
				dist := euclidean(point, c)
				if dist < d {
					d = dist
				}
			}
			distances[i] = d * d
			total += distances[i]
		}
		target := rand.Float64() * total
		cumsum := 0.0
		chosen := data[0]
		for i, d := range distances {
			cumsum += d
			if cumsum >= target {
				chosen = data[i]
				break
			}
		}
		centroids = append(centroids, chosen)
	}
	return centroids
}

func nearestCentroid(point vector, centroids []vector) int {
	nearest, minDist := 0, math.MaxFloat64
	for i, c := range centroids {
		if d := euclidean(point, c); d < minDist {
			minDist = d
			nearest = i
		}
	}
	return nearest
}

func euclidean(a, b vector) float64 {
	var sum float64
	for i := range a {
		diff := a[i] - b[i]
		sum += diff * diff
	}
	return math.Sqrt(sum)
}

func labelCluster(centroid vector, pairKeys []string) (label, description string) {
	var avgAbs float64
	for _, v := range centroid {
		avgAbs += math.Abs(v)
	}
	avgAbs /= float64(len(centroid))

	var strongPos, strongNeg int
	for _, v := range centroid {
		if v > 1.0 {
			strongPos++
		} else if v < -1.0 {
			strongNeg++
		}
	}

	// compute net direction for tiebreaking
	var netSum float64
	for _, v := range centroid {
		netSum += v
	}

	switch {
	case avgAbs < 0.4:
		return "Risk-On", "Correlations near historical norms. Low anomaly count. Typical trending market."
	case avgAbs < 0.7 && strongPos > strongNeg:
		return "Mild Stress", "Several pairs above historical correlation. Moderate risk-off pressure."
	case avgAbs < 0.7 && strongNeg > strongPos:
		return "Divergence", "Several pairs below historical correlation. Assets moving independently."
	case avgAbs < 0.7:
		if netSum > 0 {
			return "Mild Stress", "Mixed signals with slight positive bias. Monitor closely."
		}
		return "Divergence", "Mixed signals with slight negative bias. Relationships fragmenting."
	case avgAbs >= 0.7 && strongPos > strongNeg:
		return "Risk-Off", "Many correlations unusually high. Flight-to-safety, assets moving together."
	case avgAbs >= 0.7 && strongNeg > strongPos:
		return "Regime Break", "Many correlations unusually low. Historical relationships breaking down."
	case avgAbs >= 0.7 && netSum > 0:
		return "Systemic Stress", "High average anomaly with positive Z-score bias. Crisis-like correlation structure."
	default:
		return "Transition", "Mixed signals. Market in transition between regimes."
	}
}

func sortClusterByAvgZscore(assignments []int, centroids []vector, k int) []int {
	type clusterScore struct {
		id    int
		score float64
	}
	scores := make([]clusterScore, k)
	for i, c := range centroids {
		var avg float64
		for _, v := range c {
			avg += math.Abs(v)
		}
		scores[i] = clusterScore{i, avg / float64(len(c))}
	}
	sort.Slice(scores, func(i, j int) bool {
		return scores[i].score < scores[j].score
	})

	remap := make([]int, k)
	for newID, s := range scores {
		remap[s.id] = newID
	}

	remapped := make([]int, len(assignments))
	for i, a := range assignments {
		remapped[i] = remap[a]
	}
	return remapped
}
