package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	EventsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "analytics_events_total",
			Help: "Total number of events processed by analytics service.",
		},
		[]string{"event_type"},
	)
	TotalCredited = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "analytics_total_credited_amount",
			Help: "Total credited amount across all users.",
		},
	)
	TotalDebited = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "analytics_total_debited_amount",
			Help: "Total debited amount across all users.",
		},
	)
)

func Init() {
	prometheus.MustRegister(EventsTotal)
	prometheus.MustRegister(TotalCredited)
	prometheus.MustRegister(TotalDebited)
}

func Handler() http.Handler {
	return promhttp.Handler()
}
