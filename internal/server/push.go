package server

import (
	"compress/gzip"
	"context"
	"errors"
	"github.com/ducthangqd1998/AccuGate/internal/config"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
	"github.com/ducthangqd1998/AccuGate/internal/store"
	"github.com/prometheus/common/expfmt"
)

func (s *Server) push(w http.ResponseWriter, r *http.Request) {
	s.handlePush(w, r, r.PathValue("group"), pushRoute{success: http.StatusNoContent})
}

func (s *Server) validate(w http.ResponseWriter, r *http.Request) {
	s.handlePush(w, r, r.PathValue("group"), pushRoute{success: http.StatusOK, validate: true})
}

// pushRoute describes how a route feeds the push pipeline.
type pushRoute struct {
	// grouping is an escaped Pushgateway grouping key, whose labels are set on
	// every sample and whose push time is recorded.
	grouping string
	success  int  // status sent for an accepted push
	validate bool // stage the batch and report the outcome without committing
	otlp     bool // the body is an OTLP/HTTP protobuf export request
}

// errorCodeHeader names the limit behind a 429, so clients can tell a rate
// limit from each quota without parsing the message.
const errorCodeHeader = "AccuGate-Error-Code"

// handlePush admits, parses and commits one push, or validates it.
func (s *Server) handlePush(w http.ResponseWriter, r *http.Request, name string, route pushRoute) {
	start := time.Now()
	result, groupLabel := "invalid", ""
	defer func() {
		if route.validate {
			s.telemetry.Validations.WithLabelValues(groupLabel, result).Inc()
			return
		}
		s.telemetry.PushRequests.WithLabelValues(groupLabel, result).Inc()
		s.telemetry.PushDuration.Observe(time.Since(start).Seconds())
	}()

	cfg := s.cfg.Load()
	group, ok := cfg.Groups[name]
	if ok {
		// Only configured names become label values.
		groupLabel = name
	} else {
		// Answer like a credential mismatch so callers cannot probe group names.
		result = "unknown_group"
		unauthorized(w)
		return
	}
	if !authorize(w, r, group.PushTokens...) {
		result = "unauthorized"
		return
	}
	var grouping []metrics.Label
	if route.grouping != "" {
		var err error
		if grouping, err = groupingKey(route.grouping, cfg.ParserLimits); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	// Reject malformed requests before they take an admission slot or a rate token.
	format, gzipped, ok := inputFormat(r.Header)
	if route.otlp {
		format, gzipped, ok = otlpFormat(r.Header)
	}
	if !ok {
		result = "unsupported_media"
		http.Error(w, unsupportedMedia(route), http.StatusUnsupportedMediaType)
		return
	}
	if route.validate && len(r.Header.Values("Idempotency-Key")) > 0 {
		http.Error(w, "validation does not take an Idempotency-Key; it reserves nothing", http.StatusBadRequest)
		return
	}
	if r.ContentLength > cfg.Server.MaxRequestBytes {
		result = "body_limit"
		http.Error(w, "push body exceeds the byte limit", http.StatusRequestEntityTooLarge)
		return
	}
	// Admission happens in two stages. A push first takes a server slot and
	// one of its group's slots while its body is read, so a slow producer can
	// exhaust only its own group's share. It takes a work slot for parsing and
	// committing only once the body is in memory.
	if !s.ready.Load() || !acquire(s.pushSlots) {
		result = "overloaded"
		http.Error(w, "push unavailable", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.pushSlots }()
	admission := cfg.admission[name]
	if !admission.acquire(group.MaxInflightPushes) {
		result = "group_overloaded"
		http.Error(w, "group push admission is full", http.StatusServiceUnavailable)
		return
	}
	defer admission.release()
	s.telemetry.InflightPushes.Inc()
	defer s.telemetry.InflightPushes.Dec()
	if limiter := cfg.rates[name]; limiter != nil && !limiter.allow() {
		result = "rate_limit"
		w.Header().Set(errorCodeHeader, "rate_limit")
		http.Error(w, "group push rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	data, err := readBody(w, r, cfg.Server.MaxRequestBytes, gzipped)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			result = "body_limit"
			http.Error(w, "push body exceeds the byte limit", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "could not read push body", http.StatusBadRequest)
		return
	}

	req, err := requestKey(r.Header, cfg.Server, route.grouping, data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Key != "" {
		replayed, err := s.checkReplay(cfg, name, req)
		if err != nil {
			result = rejectPush(w, err)
			return
		}
		if replayed {
			result = "replayed"
			w.WriteHeader(route.success)
			return
		}
	}
	if grouping != nil {
		// Only jobs the configuration lists are tracked, so producers cannot
		// create per-job state with arbitrary names.
		if _, tracked := group.Freshness[grouping[0].Value]; tracked {
			req.Job = grouping[0].Value
		}
	}
	if !s.acquireWork(r, start.Add(cfg.Server.RequestTimeout)) {
		result = "overloaded"
		http.Error(w, "push processing is busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.workSlots }()
	batch, count, err := parseBatch(data, format, cfg, group, grouping, start)
	if !route.validate {
		s.telemetry.SamplesReceived.Add(float64(count))
	}
	if err != nil {
		if !route.validate {
			s.rejectSamples("invalid", count)
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if route.validate {
		forecast, err := s.dryRun(r.Context(), cfg, name, batch)
		if err != nil {
			result = rejectPush(w, err)
			return
		}
		result = "valid"
		s.writeJSON(w, forecastOf(forecast, count))
		return
	}
	replayed, err := s.commit(r.Context(), cfg, name, batch, req)
	if err != nil {
		result = rejectPush(w, err)
		if code := store.QuotaCodeOf(err); code != "" {
			s.telemetry.QuotaRejections.WithLabelValues(name, string(code)).Inc()
		}
		s.rejectSamples(result, count)
		return
	}
	result = "accepted"
	if replayed {
		result = "replayed"
	}
	if route.otlp {
		// An empty ExportMetricsServiceResponse reports full success.
		w.Header().Set("Content-Type", otlpContentType)
	}
	w.WriteHeader(route.success)
}

// parseBatch parses a body under the group's policies and adds the
// Pushgateway push time for a grouping key.
func parseBatch(data []byte, format metrics.Format, cfg *runtimeConfig, group config.Group, grouping []metrics.Label, now time.Time) ([]metrics.Family, int, error) {
	batch, count, err := metrics.Parse(data, format, cfg.ParserLimits, group.Policies, grouping)
	if err == nil && grouping != nil {
		batch, err = withPushTime(batch, group, grouping, now)
	}
	return batch, count, err
}

func unsupportedMedia(route pushRoute) string {
	if route.otlp {
		return "use OTLP/HTTP protobuf (application/x-protobuf), with identity or gzip encoding"
	}
	return "use Prometheus text (0.0.4 or 1.0.0) or delimited protobuf, with identity or gzip encoding"
}

func (s *Server) rejectSamples(reason string, count int) {
	if count > 0 {
		s.telemetry.SamplesRejected.WithLabelValues(reason).Add(float64(count))
	}
}

// inputFormat accepts the Prometheus text format (versions 0.0.4 and 1.0.0,
// UTF-8) and length-delimited protobuf, optionally gzip-compressed.
func inputFormat(h http.Header) (format metrics.Format, gzipped, ok bool) {
	if len(h.Values("Content-Type")) != 1 || len(h.Values("Content-Encoding")) > 1 {
		return 0, false, false
	}
	switch encoding := h.Get("Content-Encoding"); {
	case encoding == "" || strings.EqualFold(encoding, "identity"):
	case strings.EqualFold(encoding, "gzip"):
		gzipped = true
	default:
		return 0, false, false
	}
	media, params, err := mime.ParseMediaType(h.Get("Content-Type"))
	if err != nil {
		return 0, false, false
	}
	for key, value := range params {
		switch {
		case key == "escaping" && validEscaping(value):
		case media == "text/plain" && key == "version" && (value == "0.0.4" || value == "1.0.0"):
		case media == "text/plain" && key == "charset" && strings.EqualFold(value, "utf-8"):
		case media == expfmt.ProtoType && key == "proto" && value == expfmt.ProtoProtocol:
		case media == expfmt.ProtoType && key == "encoding" && value == "delimited":
		default:
			return 0, false, false
		}
	}
	switch {
	case media == "text/plain":
		return metrics.Text, gzipped, true
	case media == expfmt.ProtoType && params["proto"] == expfmt.ProtoProtocol && params["encoding"] == "delimited":
		return metrics.Protobuf, gzipped, true
	}
	return 0, false, false
}

// validEscaping accepts the name escaping schemes clients announce. Names are
// validated against the legacy character set regardless.
func validEscaping(value string) bool {
	switch value {
	case "underscores", "dots", "values", "allow-utf-8":
		return true
	}
	return false
}

var errBodyTooLarge = errors.New("push body exceeds the byte limit")

// readBody reads at most limit bytes. A gzip body is limited both before and
// after decompression, so a small compressed body cannot expand without bound.
func readBody(w http.ResponseWriter, r *http.Request, limit int64, gzipped bool) ([]byte, error) {
	var body io.Reader = http.MaxBytesReader(w, r.Body, limit)
	if gzipped {
		zr, err := gzip.NewReader(body)
		if err != nil {
			return nil, tooLarge(err)
		}
		defer zr.Close()
		body = io.LimitReader(zr, limit+1)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, tooLarge(err)
	}
	if int64(len(data)) > limit {
		return nil, errBodyTooLarge
	}
	return data, nil
}

func tooLarge(err error) error {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return errBodyTooLarge
	}
	return err
}

func (s *Server) commit(ctx context.Context, cfg *runtimeConfig, name string, batch []metrics.Family, req store.Request) (bool, error) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg {
		return false, errConfigChanged
	}
	return s.store.Push(ctx, name, batch, req)
}

// rejectPush answers a push or validation that failed after parsing and
// returns its result label. A quota error names its limit in a header. The
// message of a global limit omits usage, which describes other groups.
func rejectPush(w http.ResponseWriter, err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		// The client is usually gone; still answer explicitly instead of an implicit 200.
		http.Error(w, "request canceled before commit", http.StatusServiceUnavailable)
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, errConfigChanged):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return "overloaded"
	case errors.Is(err, store.ErrQuota):
		message := err.Error()
		if q, ok := errors.AsType[*store.QuotaError](err); ok {
			w.Header().Set(errorCodeHeader, string(q.Code))
			if q.Global() {
				message = globalQuotaMessages[q.Code]
			}
		}
		http.Error(w, message, http.StatusTooManyRequests)
		return "quota"
	case errors.Is(err, store.ErrKeyConflict):
		http.Error(w, err.Error(), http.StatusConflict)
		return "key_conflict"
	default:
		http.Error(w, err.Error(), http.StatusBadRequest)
		return "invalid"
	}
}

var globalQuotaMessages = map[store.QuotaCode]string{
	store.GlobalSeriesLimit: "the gateway's series quota is exhausted",
	store.GlobalBytesLimit:  "the gateway's state byte quota is exhausted",
	store.KeysLimit:         "the gateway's idempotency key capacity is exhausted",
}
