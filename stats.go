package main

import (
	"encoding/json"
	"fmt"
	"math"
	"time"
)

const window = 50

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       *float64  `json:"cpu"`
	RPS       *float64  `json:"rps"`
}

func (m Metric) valid() bool {
	return !m.Timestamp.IsZero() && m.CPU != nil && *m.CPU >= 0 && *m.CPU <= 100 &&
		m.RPS != nil && *m.RPS >= 0 && *m.RPS <= 1e9
}

type Summary struct {
	Count    int     `json:"count"`
	Forecast float64 `json:"forecast_rps"`
	Sigma    float64 `json:"sigma_rps"`
	MeanCPU  float64 `json:"mean_cpu"`
}

// Однопроходная оценка Уэлфорда. В окне лежат события в порядке приёма Redis.
func summarize(rows []string) (Summary, error) {
	var s Summary
	var m2 float64
	for _, row := range rows {
		var m Metric
		if err := json.Unmarshal([]byte(row), &m); err != nil || !m.valid() {
			return s, fmt.Errorf("повреждённое событие в окне")
		}
		s.Count++
		delta := *m.RPS - s.Forecast
		s.Forecast += delta / float64(s.Count)
		m2 += delta * (*m.RPS - s.Forecast)
		s.MeanCPU += (*m.CPU - s.MeanCPU) / float64(s.Count)
	}
	if s.Count > 0 {
		s.Sigma = math.Sqrt(math.Max(0, m2/float64(s.Count)))
	}
	return s, nil
}

func (s Summary) abnormal(value float64) bool {
	return s.Count == window && math.Abs(value-s.Forecast) > 2*s.Sigma
}
