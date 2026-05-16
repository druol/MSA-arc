package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	RequestsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cache_requests_total",
		Help: "Total number of requests to cache service.",
	})
	CacheHits = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cache_hits_total",
		Help: "Total number of cache hits.",
	})
	CacheMisses = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cache_misses_total",
		Help: "Total number of cache misses.",
	})
	ErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cache_errors_total",
		Help: "Total number of errors when calling balance-service.",
	})
)

func Init() {
	prometheus.MustRegister(RequestsTotal)
	prometheus.MustRegister(CacheHits)
	prometheus.MustRegister(CacheMisses)
	prometheus.MustRegister(ErrorsTotal)
}

func Handler() http.Handler {
	return promhttp.Handler()
}
