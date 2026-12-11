package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

var (
	events    = promauto.NewCounter(prometheus.CounterOpts{Name: "flow_events_total", Help: "Принятые события."})
	anomalies = promauto.NewCounter(prometheus.CounterOpts{Name: "flow_anomalies_total", Help: "Выходы за две сигмы."})
	duration  = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "flow_http_seconds", Help: "Время обработки HTTP.", Buckets: []float64{.00025, .0005, .001, .002, .005, .01, .025, .05, .1, .25, 1}}, []string{"route"})
	cache     = promauto.NewCounterVec(prometheus.CounterOpts{Name: "flow_cache_total", Help: "Исходы чтения сводки."}, []string{"result"})
)

// Одна операция определяет порядок конкурирующих записей всех реплик.
var appendEvent = redis.NewScript(`
local before = redis.call('LRANGE', KEYS[1], 0, -1)
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -50, -1)
redis.call('INCR', KEYS[2])
redis.call('DEL', KEYS[3])
return before`)

var snapshot = redis.NewScript(`
local rows = redis.call('LRANGE', KEYS[1], 0, -1)
table.insert(rows, 1, redis.call('GET', KEYS[2]) or '0')
return rows`)

var fillCache = redis.NewScript(`
if redis.call('GET', KEYS[2]) == ARGV[1] then
 return redis.call('SET', KEYS[3], ARGV[2], 'EX', 30)
end
return 0`)

type job struct {
	ctx    context.Context
	metric Metric
	keys   []string
	reply  chan result
}

type result struct {
	Summary
	Anomaly bool  `json:"anomaly"`
	Err     error `json:"-"`
}

type service struct {
	db   *redis.Client
	jobs chan job
}

func (s *service) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-s.jobs:
			body, err := json.Marshal(j.metric)
			var r result
			if err == nil {
				var rows []string
				rows, err = appendEvent.Run(j.ctx, s.db, j.keys, body).StringSlice()
				if err == nil {
					r.Summary, err = summarize(rows)
				}
			}
			r.Err = err
			if err == nil {
				events.Inc()
				r.Anomaly = r.abnormal(*j.metric.RPS)
				if r.Anomaly {
					anomalies.Inc()
				}
			}
			j.reply <- r
		}
	}
}

func keys(r *http.Request) ([]string, bool) {
	stream, err := strconv.Atoi(r.URL.Query().Get("stream"))
	if err != nil || stream < 0 || stream >= 64 {
		return nil, false
	}
	prefix := "flow:{" + strconv.Itoa(stream) + "}:"
	return []string{prefix + "window", prefix + "version", prefix + "cache"}, true
}

func observe(route string) func() {
	start := time.Now()
	return func() { duration.WithLabelValues(route).Observe(time.Since(start).Seconds()) }
}

func (s *service) ingest(w http.ResponseWriter, r *http.Request) {
	defer observe("ingest")()
	k, ok := keys(r)
	r.Body = http.MaxBytesReader(w, r.Body, 2048)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var m Metric
	if !ok || dec.Decode(&m) != nil || dec.Decode(&struct{}{}) != io.EOF || !m.valid() {
		http.Error(w, "invalid metric or stream", 400)
		return
	}
	j := job{r.Context(), m, k, make(chan result, 1)}
	select {
	case s.jobs <- j:
	default:
		http.Error(w, "queue full", 503)
		return
	}
	select {
	case res := <-j.reply:
		if res.Err != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res)
	case <-r.Context().Done():
		return
	}
}

func (s *service) analyze(w http.ResponseWriter, r *http.Request) {
	defer observe("analyze")()
	k, ok := keys(r)
	if !ok {
		http.Error(w, "invalid stream", 400)
		return
	}
	ctx := r.Context()
	bypass := r.URL.Query().Get("cache") == "off"
	w.Header().Set("Content-Type", "application/json")
	if !bypass {
		b, err := s.db.Get(ctx, k[2]).Bytes()
		if err == nil {
			cache.WithLabelValues("hit").Inc()
			w.Write(b)
			return
		}
		if !errors.Is(err, redis.Nil) {
			http.Error(w, "storage unavailable", 503)
			return
		}
		cache.WithLabelValues("miss").Inc()
	} else {
		cache.WithLabelValues("bypass").Inc()
	}
	rows, err := snapshot.Run(ctx, s.db, k).StringSlice()
	if err != nil {
		http.Error(w, "storage unavailable", 503)
		return
	}
	if len(rows) <= 1 {
		http.Error(w, "empty stream", 404)
		return
	}
	summary, err := summarize(rows[1:])
	if err != nil {
		http.Error(w, "invalid stored metric", 500)
		return
	}
	b, err := json.Marshal(summary)
	if err != nil {
		http.Error(w, "encoding failed", 500)
		return
	}
	if !bypass {
		if err := fillCache.Run(ctx, s.db, k, rows[0], b).Err(); err != nil {
			log.Printf("cache fill: %v", err)
		}
	}
	w.Write(b)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	db := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, ReadTimeout: time.Second, WriteTimeout: time.Second})
	defer db.Close()
	s := service{db, make(chan job, 256)}
	workers, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()
	for i := 0; i < 16; i++ {
		go s.worker(workers)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /metrics", s.ingest)
	mux.HandleFunc("GET /analyze", s.analyze)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if db.Ping(r.Context()).Err() != nil {
			http.Error(w, "redis unavailable", 503)
			return
		}
		w.WriteHeader(200)
	})
	server := http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	go func() { log.Print(http.ListenAndServe(":6060", nil)) }()
	drained := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(shutdown)
		close(drained)
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-drained
}
