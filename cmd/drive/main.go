// Генератор открытой нагрузки с фиксированным расписанием и учётом времени очереди.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type call struct {
	n   int
	due time.Time
}
type obs struct {
	code int
	us   int64
	slot int
}

func main() {
	url := flag.String("url", "http://127.0.0.1:18080/metrics", "URL Ingress")
	host := flag.String("host", "flow.test", "HTTP Host")
	rate := flag.Int("rps", 500, "интенсивность")
	seconds := flag.Int("seconds", 300, "длительность")
	workers := flag.Int("workers", 32, "число соединений")
	method := flag.String("method", "POST", "метод")
	flag.Parse()
	if *rate < 1 || *seconds < 1 || *workers < 1 {
		panic("invalid load parameters")
	}
	client := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *workers, MaxIdleConns: *workers}}
	jobs := make(chan call, *rate*2)
	samples := make(chan obs, *workers*4)
	var wg sync.WaitGroup
	start := time.Now().Add(100 * time.Millisecond)
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				addr := *url
				var payload []byte
				if *method == "POST" {
					stream := j.n % 32
					rng := rand.New(rand.NewSource(int64(j.n) + 19))
					v := 1000 + 25*rng.NormFloat64()
					if (j.n/32+stream)%113 == 0 {
						v += 350
					}
					payload = []byte(fmt.Sprintf(`{"timestamp":"%s","cpu":%.2f,"rps":%.2f}`, time.Now().UTC().Format(time.RFC3339Nano), 40+rng.Float64()*10, v))
					addr += fmt.Sprintf("?stream=%d", stream)
				}
				req, err := http.NewRequest(*method, addr, bytes.NewReader(payload))
				if err != nil {
					panic(err)
				}
				req.Host = *host
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				code := 0
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if err == nil {
						code = resp.StatusCode
					}
				}
				samples <- obs{code, time.Since(j.due).Microseconds(), j.n / *rate}
			}
		}()
	}
	go func() {
		for n := 0; n < *rate**seconds; n++ {
			due := start.Add(time.Duration(int64(n) * 1e9 / int64(*rate)))
			if wait := time.Until(due); wait > 0 {
				time.Sleep(wait)
			}
			jobs <- call{n, due}
		}
		close(jobs)
		wg.Wait()
		close(samples)
	}()
	codes := map[int]int{}
	lat := []int64{}
	good := make([]int, *seconds)
	for o := range samples {
		codes[o.code]++
		lat = append(lat, o.us)
		if o.code == 200 {
			good[o.slot]++
		}
	}
	elapsed := time.Since(start).Seconds()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(q float64) float64 { return float64(lat[int(math.Ceil(float64(len(lat))*q))-1]) / 1000 }
	full := 0
	for _, x := range good {
		if x == *rate {
			full++
		}
	}
	out := map[string]any{"start_utc": start.UTC(), "end_utc": time.Now().UTC(), "url": *url, "method": *method, "target_rps": *rate, "seconds": *seconds, "workers": *workers, "elapsed_s": elapsed, "responses": codes, "successful_rps": float64(codes[200]) / elapsed, "all_ok_seconds": full, "ok_by_second": good, "p50_ms": pct(.50), "p95_ms": pct(.95), "p99_ms": pct(.99)}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(out)
}
