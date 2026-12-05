package server

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
)

func gzipped(t *testing.T, data string) string {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func protobufBody(t *testing.T, families ...*dto.MetricFamily) string {
	t.Helper()
	var buf bytes.Buffer
	// Marshal directly: the expfmt encoder would escape invalid names.
	for _, family := range families {
		if _, err := protodelim.MarshalTo(&buf, family); err != nil {
			t.Fatal(err)
		}
	}
	return buf.String()
}

func TestPushFormats(t *testing.T) {
	t.Parallel()
	counter := &dto.MetricFamily{
		Name: proto.String("jobs_total"), Type: dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: proto.Float64(4)}}},
	}
	for _, tt := range []struct {
		name, contentType, encoding, body string
	}{
		{"text 0.0.4", "text/plain; version=0.0.4", "", "# TYPE jobs_total counter\njobs_total 4\n"},
		{"text 1.0.0 with escaping", "text/plain; version=1.0.0; charset=utf-8; escaping=underscores", "", "# TYPE jobs_total counter\njobs_total 4\n"},
		{"text without version", "text/plain", "", "# TYPE jobs_total counter\njobs_total 4\n"},
		{"gzip text", "text/plain; version=0.0.4", "gzip", gzipped(t, "# TYPE jobs_total counter\njobs_total 4\n")},
		{"protobuf", string(expfmt.FmtProtoDelim), "", protobufBody(t, counter)},
		{"gzip protobuf", string(expfmt.FmtProtoDelim) + "; escaping=underscores", "gzip", gzipped(t, protobufBody(t, counter))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := testServer()
			r := request(http.MethodPost, pushA, "token-a", tt.body)
			r.Header.Set("Content-Type", tt.contentType)
			if tt.encoding != "" {
				r.Header.Set("Content-Encoding", tt.encoding)
			}
			if w := serve(s, r); w.Code != http.StatusNoContent {
				t.Fatalf("push = %d %q", w.Code, w.Body.String())
			}
			if body := serve(s, request(http.MethodGet, "/metrics/a", "read-token", "")).Body.String(); !strings.Contains(body, "jobs_total 4\n") {
				t.Fatalf("scrape = %q", body)
			}
		})
	}
}

func TestGzipBodyIsLimitedAfterDecompression(t *testing.T) {
	t.Parallel()
	s := testServer()
	// Compresses far below the 128-byte limit but expands beyond it.
	body := gzipped(t, "# TYPE depth gauge\ndepth 1\n"+strings.Repeat("# padding comment\n", 64))
	if len(body) >= 128 {
		t.Fatalf("compressed body is %d bytes; the test needs it under the limit", len(body))
	}
	r := request(http.MethodPost, pushA, "token-a", body)
	r.Header.Set("Content-Encoding", "gzip")
	if w := serve(s, r); w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expanded gzip body = %d %q", w.Code, w.Body.String())
	}
}
