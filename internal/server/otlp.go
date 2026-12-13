package server

import (
	"mime"
	"net/http"
	"strings"

	"github.com/ducthangqd1998/AccuGate/internal/metrics"
)

// otlpContentType is the only OTLP/HTTP encoding accepted; JSON is not.
const otlpContentType = "application/x-protobuf"

// otlpPush accepts an OTLP/HTTP metrics export for a group when
// server.otlp_enabled is set. Clients use http://<accugate>/otlp/<group> as
// their metrics endpoint base. It shares authorization, admission, limits,
// retry keys and commit with the other push routes.
func (s *Server) otlpPush(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.Load().Server.OTLPEnabled {
		http.NotFound(w, r)
		return
	}
	s.handlePush(w, r, r.PathValue("group"), pushRoute{success: http.StatusOK, otlp: true})
}

// otlpFormat accepts application/x-protobuf, optionally gzip-compressed.
func otlpFormat(h http.Header) (format metrics.Format, gzipped, ok bool) {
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
	if err != nil || media != otlpContentType || len(params) > 0 {
		return 0, false, false
	}
	return metrics.OTLP, gzipped, true
}
