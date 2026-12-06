package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

// MetricEvent — входящая метрика от IoT-устройства
type MetricEvent struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

var (
	ctx = context.Background()
	rdb *redis.Client

	// Prometheus метрики
	httpRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests",
		},
		[]string{"endpoint", "method", "status"},
	)
	httpRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"endpoint"},
	)
	anomalyTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "anomaly_total",
			Help: "Total anomalies detected",
		},
	)
	rollingAvgGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "rolling_average_rps",
			Help: "Rolling average of RPS (window 50)",
		},
	)
	zScoreGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "z_score_rps",
			Help: "Current z-score of RPS",
		},
	)

	// Аналитика
	analytics = NewAnalytics(50)
	eventCh   = make(chan MetricEvent, 1000)
	wg        sync.WaitGroup
)

func init() {
	prometheus.MustRegister(httpRequestsTotal)
	prometheus.MustRegister(httpRequestDuration)
	prometheus.MustRegister(anomalyTotal)
	prometheus.MustRegister(rollingAvgGauge)
	prometheus.MustRegister(zScoreGauge)
}

func main() {
	// Redis подключение
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	rdb = redis.NewClient(&redis.Options{Addr: redisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Printf("Redis warning: %v (continuing without cache)", err)
	} else {
		log.Printf("Connected to Redis at %s", redisAddr)
	}

	// Запуск воркера аналитики
	wg.Add(1)
	go analyticsWorker()

	// HTTP handlers
	http.Handle("/metrics", promhttp.Handler())
	http.HandleFunc("/ingest", instrument("/ingest", ingestHandler))
	http.HandleFunc("/analyze", instrument("/analyze", analyzeHandler))
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Graceful shutdown
	go func() {
		log.Println("Server starting on :8080")
		if err := http.ListenAndServe(":8080", nil); err != nil {
			log.Fatal(err)
		}
	}()

	// Ждём сигнала (упрощённо — вечно)
	select {}
}

func analyticsWorker() {
	defer wg.Done()
	for ev := range eventCh {
		analytics.Add(ev.RPS)
		avg := analytics.RollingAvg()
		z := analytics.ZScore(ev.RPS)

		rollingAvgGauge.Set(avg)
		zScoreGauge.Set(z)

		if z > 2.0 {
			anomalyTotal.Inc()
			log.Printf("ANOMALY: rps=%.2f avg=%.2f z=%.2f", ev.RPS, avg, z)
		} else {
			log.Printf("RPS=%.2f rolling_avg=%.2f z_score=%.2f anomaly=false", ev.RPS, avg, z)
		}

		// Кэш в Redis (последнее значение)
		rdb.Set(ctx, "last_rps", ev.RPS, 10*time.Second)
		rdb.Set(ctx, "last_avg", avg, 10*time.Second)
	}
}

func instrument(endpoint string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next(w, r)
		duration := time.Since(start).Seconds()
		httpRequestDuration.WithLabelValues(endpoint).Observe(duration)
		httpRequestsTotal.WithLabelValues(endpoint, r.Method, "200").Inc()
	}
}

func ingestHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var ev MetricEvent
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = time.Now().Unix()
	}
	eventCh <- ev
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"status": "accepted"})
}

func analyzeHandler(w http.ResponseWriter, r *http.Request) {
	avg := analytics.RollingAvg()
	z := analytics.ZScore(analytics.Last())
	lastRPS, _ := rdb.Get(ctx, "last_rps").Float64()

	resp := map[string]interface{}{
		"rolling_avg":   avg,
		"last_rps":      lastRPS,
		"z_score":       z,
		"window_size":   analytics.WindowSize(),
		"is_anomaly":    z > 2.0,
		"events_count":  analytics.Count(),
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}