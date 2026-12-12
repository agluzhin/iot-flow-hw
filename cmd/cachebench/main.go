// Последовательность ABBA компенсирует прогрев. Сравнивается один неизменный снимок.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://flow/analyze?stream=63", "адрес сводки")
	n := flag.Int("requests", 12000, "запросов в серии")
	flag.Parse()
	if *n < 4 || *n%4 != 0 {
		panic("requests must be a positive multiple of four")
	}
	cl := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 4}}
	get := func(mode string) string {
		r, err := cl.Get(*url + "&cache=" + mode)
		if err != nil {
			panic(err)
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		if err != nil || r.StatusCode != 200 {
			panic(fmt.Sprintf("read: %v, status %v", err, r.Status))
		}
		return strings.TrimSpace(string(b))
	}
	want := get("off")
	var records []map[string]any
	for _, mode := range []string{"off", "on", "on", "off"} {
		if get(mode) != want {
			panic("different summary")
		}
		lat := make([]float64, *n)
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(offset int) {
				defer wg.Done()
				for j := offset; j < len(lat); j += 4 {
					t := time.Now()
					b := get(mode)
					lat[j] = float64(time.Since(t).Nanoseconds()) / 1e6
					if b != want {
						panic("summary changed")
					}
				}
			}(i)
		}
		wg.Wait()
		sort.Float64s(lat)
		var sum float64
		for _, x := range lat {
			sum += x
		}
		records = append(records, map[string]any{"cache": mode, "n": *n, "mean_ms": sum / float64(*n), "p50_ms": lat[*n/2-1], "p95_ms": lat[*n*95/100-1]})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(records)
}
