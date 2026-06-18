package main

import "math"

// olsRegression runs ordinary least squares regression of y on X
// returns betas (coefficients) and r-squared
// X is n×k matrix (n observations, k factors), y is n×1
func olsRegression(X [][]float64, y []float64) (betas []float64, rSquared float64) {
	n := len(y)
	if n == 0 || len(X) != n {
		return nil, 0
	}
	k := len(X[0])

	// add intercept column (column of 1s)
	Xd := make([][]float64, n)
	for i, row := range X {
		Xd[i] = append([]float64{1.0}, row...)
	}
	kd := k + 1

	// compute X'X (k+1 × k+1)
	XtX := make([][]float64, kd)
	for i := range XtX {
		XtX[i] = make([]float64, kd)
		for j := range XtX[i] {
			for r := 0; r < n; r++ {
				XtX[i][j] += Xd[r][i] * Xd[r][j]
			}
		}
	}

	// compute X'y (k+1 × 1)
	Xty := make([]float64, kd)
	for i := range Xty {
		for r := 0; r < n; r++ {
			Xty[i] += Xd[r][i] * y[r]
		}
	}

	// solve (X'X)β = X'y using Gaussian elimination
	betas = gaussianElimination(XtX, Xty)
	if betas == nil {
		return nil, 0
	}

	// compute R²
	var yMean float64
	for _, v := range y {
		yMean += v
	}
	yMean /= float64(n)

	var ssTot, ssRes float64
	for i, yi := range y {
		yHat := betas[0]
		for j := 1; j < kd; j++ {
			yHat += betas[j] * Xd[i][j]
		}
		ssRes += (yi - yHat) * (yi - yHat)
		ssTot += (yi - yMean) * (yi - yMean)
	}

	if ssTot == 0 {
		return betas[1:], 0
	}
	rSquared = 1 - ssRes/ssTot
	return betas[1:], rSquared // drop intercept from returned betas
}

// gaussianElimination solves Ax = b
func gaussianElimination(A [][]float64, b []float64) []float64 {
	n := len(b)

	// augmented matrix
	aug := make([][]float64, n)
	for i := range aug {
		aug[i] = make([]float64, n+1)
		copy(aug[i], A[i])
		aug[i][n] = b[i]
	}

	// forward elimination
	for col := 0; col < n; col++ {
		// find pivot
		maxRow, maxVal := col, math.Abs(aug[col][col])
		for row := col + 1; row < n; row++ {
			if v := math.Abs(aug[row][col]); v > maxVal {
				maxVal = v
				maxRow = row
			}
		}
		if maxVal < 1e-12 {
			return nil // singular matrix
		}
		aug[col], aug[maxRow] = aug[maxRow], aug[col]

		pivot := aug[col][col]
		for row := col + 1; row < n; row++ {
			factor := aug[row][col] / pivot
			for j := col; j <= n; j++ {
				aug[row][j] -= factor * aug[col][j]
			}
		}
	}

	// back substitution
	x := make([]float64, n)
	for i := n - 1; i >= 0; i-- {
		x[i] = aug[i][n]
		for j := i + 1; j < n; j++ {
			x[i] -= aug[i][j] * x[j]
		}
		x[i] /= aug[i][i]
	}
	return x
}

func mean(s []float64) float64 {
	var sum float64
	for _, v := range s {
		sum += v
	}
	return sum / float64(len(s))
}

func standardize(s []float64) []float64 {
	m := mean(s)
	var variance float64
	for _, v := range s {
		diff := v - m
		variance += diff * diff
	}
	std := math.Sqrt(variance / float64(len(s)))
	if std == 0 {
		return s
	}
	out := make([]float64, len(s))
	for i, v := range s {
		out[i] = (v - m) / std
	}
	return out
}
