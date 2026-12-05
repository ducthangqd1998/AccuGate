package metrics

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/model"
)

func TestUTF8Names(t *testing.T) {
	t.Parallel()
	legacy := testLimits
	utf8 := testLimits
	utf8.UTF8Names = true
	policies := Policies{Default: Policy{Gauge: Latest}}
	text := "# TYPE \"http.server.active\" gauge\n{\"http.server.active\",\"service.name\"=\"api\"} 3\n"
	if _, _, err := Parse([]byte(text), Text, legacy, policies, nil); err == nil {
		t.Fatal("legacy validation accepted a UTF-8 name")
	}
	batch, _, err := Parse([]byte(text), Text, utf8, policies, nil)
	if err != nil {
		t.Fatal(err)
	}
	if batch[0].Name != "http.server.active" || batch[0].Series[0].Labels[0].Name != "service.name" {
		t.Fatalf("batch = %+v", batch)
	}

	name, labelName, labelValue, value := "rpc.calls", "rpc.method", "Get", 1.0
	kind := dto.MetricType_GAUGE
	body := encodeProtobuf(t, &dto.MetricFamily{Name: &name, Type: &kind, Metric: []*dto.Metric{{
		Label: []*dto.LabelPair{{Name: &labelName, Value: &labelValue}}, Gauge: &dto.Gauge{Value: &value},
	}}})
	if _, _, err := Parse(body, Protobuf, legacy, policies, nil); err == nil {
		t.Fatal("legacy validation accepted a UTF-8 protobuf name")
	}
	if _, _, err := Parse(body, Protobuf, utf8, policies, nil); err != nil {
		t.Fatalf("UTF-8 protobuf: %v", err)
	}
	if _, _, err := Parse([]byte("# TYPE g gauge\ng{__reserved=\"x\"} 1\n"), Text, utf8, policies, nil); err == nil {
		t.Fatal("reserved label name accepted")
	}

	for _, tt := range []struct {
		accept, want, contentType string
	}{
		{"", "http_server_active{service_name=\"api\"} 3", "text/plain; version=0.0.4"},
		{"text/plain;version=1.0.0;escaping=allow-utf-8", "{\"http.server.active\",\"service.name\"=\"api\"} 3", "text/plain; version=1.0.0"},
		{"text/plain;version=1.0.0;escaping=dots", "http_dot_server_dot_active{service_dot_name=\"api\"} 3", "text/plain; version=1.0.0"},
	} {
		h := http.Header{}
		if tt.accept != "" {
			h.Set("Accept", tt.accept)
		}
		encoding := NegotiateScrape(h)
		var out bytes.Buffer
		if err := Encode(&out, cloneFamilies(batch), encoding); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), tt.want) || !strings.HasPrefix(encoding.ContentType, tt.contentType) {
			t.Errorf("accept %q: %s as %q", tt.accept, out.String(), encoding.ContentType)
		}
	}
	accept := http.Header{"Accept": {"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;escaping=allow-utf-8"}}
	if got := NegotiateScrape(accept); got.Format != Protobuf || got.Escaping != model.NoEscaping {
		t.Fatalf("Prometheus 3 negotiation = %+v", got)
	}
}

func cloneFamilies(families []Family) []Family {
	out := make([]Family, len(families))
	for i, f := range families {
		f.Series = append([]Series(nil), f.Series...)
		out[i] = f
	}
	return out
}
