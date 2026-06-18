package main

import "math"

type PCAResult struct {
	Points       []Point2D
	ExplainedVar [2]float64
	Loadings     [][2]float64
}

type Point2D struct {
	Date      string
	X         float64
	Y         float64
	ClusterID int
}

func runPCA(data [][]float64) ([][]float64, [2]float64, [][]float64) {
	n := len(data)
	if n == 0 {
		return nil, [2]float64{}, nil
	}
	m := len(data[0])

	//center the data
	means := make([]float64, m)
	for _, row := range data {
		for j, v := range row {
			means[j] += v
		}
	}
	for j := range means {
		means[j] /= float64(n)
	}

	centered := make([][]float64, n)
	for i, row := range data {
		centered[i] = make([]float64, m)
		for j, v := range row {
			centered[i][j] = v - means[j]
		}
	}

	cov := make([][]float64, m)
	for i := range cov {
		cov[i] = make([]float64, m)
		for j := range cov[i] {
			for k := 0; k < n; k++ {
				cov[i][j] += centered[k][i] * centered[k][j]
			}
			cov[i][j] /= float64(n - 1)
		}
	}

	pc1 := powerIteration(cov, m, 100)
	deflated := deflate(cov, pc1, m)
	pc2 := powerIteration(deflated, m, 100)

	ev1 := eigenvalue(cov, pc1, m)
	ev2 := eigenvalue(cov, pc2, m)

	var totalVar float64
	for i := 0; i < m; i++ {
		totalVar += cov[i][i]
	}
	explainedVar := [2]float64{}
	if totalVar > 0 {
		explainedVar[0] = ev1 / totalVar
		explainedVar[1] = ev2 / totalVar
	}

	projected := make([][]float64, n)
	for i, row := range centered {
		projected[i] = []float64{
			dot(row, pc1),
			dot(row, pc2),
		}
	}
	loadings := make([][]float64, m)
	for j := 0; j < m; j++ {
		loadings[j] = []float64{pc1[j], pc2[j]}
	}

	return projected, explainedVar, loadings
}

func powerIteration(A [][]float64, m, iters int) []float64 {
	v := make([]float64, m)
	for i := range v {
		v[i] = 1.0 / math.Sqrt(float64(m))
	}
	for iter := 0; iter < iters; iter++ {
		w := matVecMul(A, v, m)
		norm := vecNorm(w)
		if norm < 1e-12 {
			break
		}
		for i := range w {
			v[i] = w[i] / norm
		}
	}
	return v
}

func deflate(A [][]float64, v []float64, m int) [][]float64 {
	ev := eigenvalue(A, v, m)
	result := make([][]float64, m)
	for i := 0; i < m; i++ {
		result[i] = make([]float64, m)
		for j := 0; j < m; j++ {
			result[i][j] = A[i][j] - ev*v[i]*v[j]
		}
	}
	return result
}

func eigenvalue(A [][]float64, v []float64, m int) float64 {
	Av := matVecMul(A, v, m)
	return dot(Av, v)
}

func matVecMul(A [][]float64, v []float64, m int) []float64 {
	result := make([]float64, m)
	for i := 0; i < m; i++ {
		for j := 0; j < m; j++ {
			result[i] += A[i][j] * v[j]
		}
	}
	return result
}

func dot(a, b []float64) float64 {
	var sum float64
	for i := range a {
		sum += a[i] * b[i]
	}
	return sum
}

func vecNorm(v []float64) float64 {
	return math.Sqrt(dot(v, v))
}
