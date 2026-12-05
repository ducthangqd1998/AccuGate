// Package telemetry exports AccuGate's own operational metrics.
package telemetry

import (
	"net/http"
	"runtime"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ducthangqd1998/AccuGate/internal/store"
	"github.com/ducthangqd1998/AccuGate/internal/version"
)

// Source reports retained state for the usage metrics.
type Source interface {
	ActiveSeries() int
	Usage() []store.GroupUsage
}

// Telemetry holds the self-metrics updated by the server and their handler.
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

// New registers the self-metrics, reading usage from source at scrape time.
func New(source Source) *Telemetry {
	t := &Telemetry{
		PushRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_push_requests_total", Help: "Push requests by group and outcome. The group is empty for unknown groups.",
		}, []string{"group", "result"}),
		PushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "accugate_push_duration_seconds", Help: "Time spent handling a push request.",
		}),
		SamplesReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "accugate_samples_received_total", Help: "Samples read from push bodies, including samples of rejected pushes.",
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
		}, func() float64 { return float64(source.ActiveSeries()) }),
		usageCollector{source},
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "accugate_build_info", Help: "Build identity of the running gateway; the value is always 1.",
			ConstLabels: prometheus.Labels{"version": version.Version, "revision": version.Commit(), "goversion": runtime.Version()},
		}, func() float64 { return 1 }))
	t.Handler = promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 1})
	return t
}

// ForgetGroup drops per-group series for a group removed by a reload.
func (t *Telemetry) ForgetGroup(name string) {
	t.PushRequests.DeletePartialMatch(prometheus.Labels{"group": name})
}

var (
	groupSeries = prometheus.NewDesc("accugate_group_series",
		"Exported series retained by the group, counting each histogram bucket, count and sum.", []string{"group"}, nil)
	groupSeriesLimit = prometheus.NewDesc("accugate_group_series_limit",
		"Configured series limit of the group.", []string{"group"}, nil)
	groupBytes = prometheus.NewDesc("accugate_group_state_bytes",
		"Logical bytes retained by the group.", []string{"group"}, nil)
	groupLastPush = prometheus.NewDesc("accugate_group_last_push_timestamp_seconds",
		"Unix time of the group's last committed push. Absent until the first push; replays do not update it.", []string{"group"}, nil)
	groupBytesLimit = prometheus.NewDesc("accugate_group_state_bytes_limit",
		"Configured logical byte limit of the group.", []string{"group"}, nil)
)

// usageCollector reads group usage at scrape time, so groups added or removed
// by a reload appear and disappear without registration changes.
type usageCollector struct {
	source Source
}

func (c usageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- groupSeries
	ch <- groupSeriesLimit
	ch <- groupBytes
	ch <- groupBytesLimit
	ch <- groupLastPush
}

func (c usageCollector) Collect(ch chan<- prometheus.Metric) {
	for _, g := range c.source.Usage() {
		ch <- prometheus.MustNewConstMetric(groupSeries, prometheus.GaugeValue, float64(g.Series), g.Group)
		ch <- prometheus.MustNewConstMetric(groupSeriesLimit, prometheus.GaugeValue, float64(g.MaxSeries), g.Group)
		ch <- prometheus.MustNewConstMetric(groupBytes, prometheus.GaugeValue, float64(g.Bytes), g.Group)
		ch <- prometheus.MustNewConstMetric(groupBytesLimit, prometheus.GaugeValue, float64(g.MaxBytes), g.Group)
		if !g.LastPush.IsZero() {
			ch <- prometheus.MustNewConstMetric(groupLastPush, prometheus.GaugeValue,
				float64(g.LastPush.UnixNano())/1e9, g.Group)
		}
	}
}
