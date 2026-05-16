package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	CommandsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "balance_commands_total",
			Help: "Total number of balance commands processed.",
		},
		[]string{"command"}, // create, credit, debit
	)
	ErrorsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "balance_errors_total",
			Help: "Total number of errors processing commands.",
		},
	)
	CommandDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "balance_command_duration_seconds",
			Help:    "Duration of command processing in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"command"},
	)
	// Gauge для общей суммы балансов всех пользователей (можно обновлять периодически)
	TotalBalance = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "balance_total_amount",
			Help: "Total amount across all user balances.",
		},
	)
)

func Init() {
	prometheus.MustRegister(CommandsTotal)
	prometheus.MustRegister(ErrorsTotal)
	prometheus.MustRegister(CommandDuration)
	prometheus.MustRegister(TotalBalance)
}

func Handler() http.Handler {
	return promhttp.Handler()
}
