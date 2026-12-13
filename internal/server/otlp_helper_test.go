package server

import (
	"math"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

// otlpGauge encodes an ExportMetricsServiceRequest with service.name "api"
// and one gauge, queue.depth = 4.
func otlpGauge(t *testing.T) []byte {
	t.Helper()
	field := func(num protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), v)
	}
	point := protowire.AppendFixed64(protowire.AppendTag(nil, 4, protowire.Fixed64Type), math.Float64bits(4))
	metric := append(field(1, []byte("queue.depth")), field(5, field(1, point))...)
	attr := append(field(1, []byte("service.name")), field(2, field(1, []byte("api")))...)
	resource := field(1, attr)
	rm := append(field(1, resource), field(2, field(2, metric))...)
	return field(1, rm)
}
