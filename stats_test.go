package main

import (
	"fmt"
	"math"
	"testing"
)

func TestWindow(t *testing.T) {
	var rows []string
	for i := 0; i < 50; i++ {
		rows = append(rows, fmt.Sprintf(`{"timestamp":"2026-01-01T00:00:00Z","cpu":30,"rps":%d}`, i))
	}
	s, e := summarize(rows)
	if e != nil || s.Count != 50 || s.Forecast != 24.5 || math.Abs(s.Sigma-math.Sqrt(208.25)) > 1e-12 || s.MeanCPU != 30 {
		t.Fatal(s, e)
	}
	if !s.abnormal(100) || s.abnormal(30) {
		t.Fatal("threshold")
	}
}
func TestBoundaries(t *testing.T) {
	for _, c := range []struct {
		s    Summary
		v    float64
		want bool
	}{
		{Summary{Count: 49, Forecast: 10}, 50, false}, {Summary{Count: 50, Forecast: 10}, 10, false},
		{Summary{Count: 50, Forecast: 10}, 11, true}, {Summary{Count: 50, Forecast: 10, Sigma: 2}, 14, false},
		{Summary{Count: 50, Forecast: 10, Sigma: 2}, 5, true},
	} {
		if c.s.abnormal(c.v) != c.want {
			t.Fatal(c)
		}
	}
	if _, err := summarize([]string{"{}"}); err == nil {
		t.Fatal("invalid metric accepted")
	}
}
