// Package telemetry exports AccuGate's own operational metrics.
package telemetry

import (
	"net/http"
	"runtime"
	"time"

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
	Jobs(now time.Time) []store.JobStatus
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
	// QuotaRejections counts rejected pushes by group and quota code.
	QuotaRejections *prometheus.CounterVec
	// Validations counts dry-run requests by group and outcome.
	Validations *prometheus.CounterVec

	ReloadsTotal          *prometheus.CounterVec
	LastReloadSuccessful  prometheus.Gauge
	LastReloadSuccessTime prometheus.Gauge

	SnapshotWrites       *prometheus.CounterVec
	SnapshotLastSuccess  prometheus.Gauge
	SnapshotBytes        prometheus.Gauge
	SnapshotDuration     prometheus.Histogram
	SnapshotRestoredRecs prometheus.Gauge

	Handler http.Handler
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
		QuotaRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_quota_rejections_total",
			Help: "Pushes rejected by a quota, by group and the first limit they would exceed.",
		}, []string{"group", "reason"}),
		Validations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_validate_requests_total", Help: "Dry-run validation requests by group and outcome.",
		}, []string{"group", "result"}),
		ReloadsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_config_reloads_total", Help: "Configuration reload attempts by result.",
		}, []string{"result"}),
		LastReloadSuccessful: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_config_last_reload_successful", Help: "1 if the last configuration reload attempt succeeded, 0 otherwise.",
		}),
		LastReloadSuccessTime: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_config_last_reload_success_timestamp_seconds",
			Help: "Unix time of the last successful configuration load, starting with the one at startup.",
		}),
		SnapshotWrites: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "accugate_snapshot_writes_total", Help: "State snapshot writes by result.",
		}, []string{"result"}),
		SnapshotLastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_snapshot_last_success_timestamp_seconds", Help: "Unix time of the last successful state snapshot write.",
		}),
		SnapshotBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_snapshot_bytes", Help: "Size of the last successfully written state snapshot.",
		}),
		SnapshotDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "accugate_snapshot_write_duration_seconds", Help: "Time spent capturing and writing a state snapshot.",
		}),
		SnapshotRestoredRecs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "accugate_snapshot_restored_series", Help: "Exported series restored from the snapshot at startup.",
		}),
	}
	for _, result := range []string{"success", "failed"} {
		t.ReloadsTotal.WithLabelValues(result)
		t.SnapshotWrites.WithLabelValues(result)
	}
	t.LastReloadSuccessful.Set(1)
	t.LastReloadSuccessTime.SetToCurrentTime()

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		t.PushRequests, t.PushDuration, t.SamplesReceived, t.SamplesRejected, t.ScrapeDuration, t.InflightPushes, t.SeriesExpired,
		t.QuotaRejections, t.Validations, t.ReloadsTotal, t.LastReloadSuccessful, t.LastReloadSuccessTime,
		t.SnapshotWrites, t.SnapshotLastSuccess, t.SnapshotBytes, t.SnapshotDuration, t.SnapshotRestoredRecs,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "accugate_active_series", Help: "Exported time series currently held in memory.",
		}, func() float64 { return float64(source.ActiveSeries()) }),
		usageCollector{source}, jobCollector{source},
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
	t.QuotaRejections.DeletePartialMatch(prometheus.Labels{"group": name})
	t.Validations.DeletePartialMatch(prometheus.Labels{"group": name})
}

// ObserveReload records a configuration reload attempt. err is nil on success.
func (t *Telemetry) ObserveReload(err error) {
	if err != nil {
		t.ReloadsTotal.WithLabelValues("failed").Inc()
		t.LastReloadSuccessful.Set(0)
		return
	}
	t.ReloadsTotal.WithLabelValues("success").Inc()
	t.LastReloadSuccessful.Set(1)
	t.LastReloadSuccessTime.SetToCurrentTime()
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

var (
	jobInterval = prometheus.NewDesc("accugate_job_expected_interval_seconds",
		"Expected interval between pushes of a tracked job, plus its grace period in accugate_job_grace_period_seconds.",
		[]string{"group", "job_name"}, nil)
	jobGrace = prometheus.NewDesc("accugate_job_grace_period_seconds",
		"Grace period a tracked job may exceed its expected interval by.", []string{"group", "job_name"}, nil)
	jobStale = prometheus.NewDesc("accugate_job_stale",
		"1 if a tracked job has not committed a push within its expected interval and grace period, 0 otherwise.",
		[]string{"group", "job_name"}, nil)
	jobLastPush = prometheus.NewDesc("accugate_job_last_push_timestamp_seconds",
		"Unix time of a tracked job's last committed push. Absent until its first push.", []string{"group", "job_name"}, nil)
)

// jobCollector reports the freshness of jobs listed in the configuration.
// Its label is job_name, so it does not clash with the scrape target's job.
type jobCollector struct {
	source Source
}

func (c jobCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- jobInterval
	ch <- jobGrace
	ch <- jobStale
	ch <- jobLastPush
}

func (c jobCollector) Collect(ch chan<- prometheus.Metric) {
	for _, j := range c.source.Jobs(time.Now()) {
		ch <- prometheus.MustNewConstMetric(jobInterval, prometheus.GaugeValue, j.Spec.Interval.Seconds(), j.Group, j.Job)
		ch <- prometheus.MustNewConstMetric(jobGrace, prometheus.GaugeValue, j.Spec.Grace.Seconds(), j.Group, j.Job)
		stale := 0.0
		if j.Stale {
			stale = 1
		}
		ch <- prometheus.MustNewConstMetric(jobStale, prometheus.GaugeValue, stale, j.Group, j.Job)
		if !j.LastPush.IsZero() {
			ch <- prometheus.MustNewConstMetric(jobLastPush, prometheus.GaugeValue, float64(j.LastPush.UnixNano())/1e9, j.Group, j.Job)
		}
	}
}
