package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"slices"
	"strings"

	"github.com/ducthangqd1998/AccuGate/internal/config"
)

// authorize accepts a bearer token, or a basic-auth password for clients
// such as Pushgateway libraries that only send basic auth, matching any of
// the expected digests. The basic-auth user name is ignored.
func authorize(w http.ResponseWriter, r *http.Request, expected ...[sha256.Size]byte) bool {
	if token, ok := credential(r); ok {
		digest := sha256.Sum256([]byte(token))
		match := 0
		for _, want := range expected {
			match |= subtle.ConstantTimeCompare(digest[:], want[:])
		}
		if match == 1 {
			return true
		}
	}
	unauthorized(w)
	return false
}

func credential(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found {
		return "", false
	}
	switch {
	case strings.EqualFold(scheme, "Bearer"):
		token = strings.TrimLeft(token, " ")
		return token, token != ""
	case strings.EqualFold(scheme, "Basic"):
		_, password, ok := r.BasicAuth()
		return password, ok && password != ""
	}
	return "", false
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Add("WWW-Authenticate", "Bearer")
	w.Header().Add("WWW-Authenticate", `Basic realm="accugate", charset="UTF-8"`)
	http.Error(w, "valid credentials required", http.StatusUnauthorized)
}

// deleteTokens returns the credentials allowed to delete a group's series:
// its push token and, when enabled, the admin token.
func deleteTokens(cfg *runtimeConfig, group config.Group) config.Tokens {
	return append(slices.Clone(group.PushTokens), cfg.Server.AdminTokens...)
}
