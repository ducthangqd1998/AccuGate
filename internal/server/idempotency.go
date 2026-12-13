package server

import (
	"crypto/sha256"
	"errors"
	"net/http"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/store"
)

// requestKey reads the Idempotency-Key header. The digest covers the body and
// scope, a Pushgateway grouping key, so a retry must target the same key.
func requestKey(header http.Header, cfg config.Server, scope string, body []byte) (store.Request, error) {
	values := header.Values("Idempotency-Key")
	if len(values) == 0 {
		return store.Request{}, nil
	}
	if cfg.IdempotencyTTL == 0 {
		return store.Request{}, errors.New("idempotency is disabled")
	}
	if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > 128 {
		return store.Request{}, errors.New("provide one idempotency key of 1 to 128 visible ASCII characters")
	}
	key := values[0]
	for i := range len(key) {
		if key[i] < '!' || key[i] > '~' || key[i] == ',' {
			return store.Request{}, errors.New("idempotency key contains unsupported characters")
		}
	}
	digest := sha256.New()
	digest.Write([]byte(scope))
	digest.Write([]byte{0})
	digest.Write(body)
	return store.Request{Key: key, Digest: [sha256.Size]byte(digest.Sum(nil)), TTL: cfg.IdempotencyTTL, MaxKeys: cfg.MaxIdempotencyKeys}, nil
}

func (s *Server) checkReplay(cfg *runtimeConfig, name string, req store.Request) (bool, error) {
	s.generation.RLock()
	defer s.generation.RUnlock()
	if s.cfg.Load() != cfg {
		return false, errConfigChanged
	}
	return s.store.CheckRequest(name, req)
}
