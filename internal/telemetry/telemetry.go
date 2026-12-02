package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Telemetry struct {
	PushRequests    *prometheus.CounterVec
	PushDuration    prometheus.Histogram
	SamplesReceived prometheus.Counter
	SamplesRejected *prometheus.CounterVec
	ScrapeDuration  prometheus.Histogram
	SeriesExpired   prometheus.Counter
	InflightPushes  prometheus.Gauge
	Handler         http.Handler
}

func New(activeSeries func() int) *Telemetry {
	t := &Telemetry{
		PushRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_push_requests_total", Help: "Push requests by outcome.",
		}, []string{"result"}),
		PushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "accugate_push_duration_seconds", Help: "Time spent handling a push request.",
		}),
		SamplesReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "accugate_samples_received_total", Help: "Samples in successfully parsed push bodies before validation.",
		}),
		SamplesRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_samples_rejected_total", Help: "Parsed samples rejected as part of a failed push.",
		}, []string{"reason"}),
		ScrapeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "accugate_scrape_duration_seconds", Help: "Time spent serving admitted group scrapes.",
		}),
		SeriesExpired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "accugate_series_expired_total", Help: "Exported series removed by inactivity expiration.",
		}),
		InflightPushes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_inflight_pushes", Help: "Push requests admitted for processing.",
		}),
	}

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		t.PushRequests, t.PushDuration, t.SamplesReceived, t.SamplesRejected, t.ScrapeDuration, t.InflightPushes, t.SeriesExpired,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "accugate_active_series", Help: "Exported time series currently held in memory.",
		}, func() float64 { return float64(activeSeries()) }))
	t.Handler = promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 1})
	return t
}
