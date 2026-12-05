package server

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"testing"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/testcert"
)

func TestTLSClientAuthAndRotation(t *testing.T) {
	t.Parallel()
	serverCA := testcert.NewAuthority(t, "server")
	clientCA := testcert.NewAuthority(t, "clients")
	material := func(auth tls.ClientAuthType) *config.TLS {
		t.Helper()
		certPEM, keyPEM := serverCA.Issue(t, "accugate")
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return &config.TLS{Certificate: cert, ClientCAs: clientCA.Pool(), ClientAuth: auth}
	}
	cfg := testConfig()
	cfg.Server.TLS = material(tls.RequireAndVerifyClientCert)
	s := New(cfg, slog.New(slog.DiscardHandler))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: s, TLSConfig: s.TLSConfig(), ErrorLog: log.New(io.Discard, "", 0)}
	done := make(chan error, 1)
	go func() { done <- httpServer.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		if err := httpServer.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve: %v", err)
		}
	})

	clientPEM, clientKey := clientCA.Issue(t, "prometheus")
	clientCert, err := tls.X509KeyPair(clientPEM, clientKey)
	if err != nil {
		t.Fatal(err)
	}
	get := func(certs ...tls.Certificate) (*x509.Certificate, error) {
		client := &http.Client{Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: serverCA.Pool(), Certificates: certs},
			ForceAttemptHTTP2: true,
		}}
		defer client.CloseIdleConnections()
		resp, err := client.Get("https://" + listener.Addr().String() + "/healthz")
		if err != nil {
			return nil, err
		}
		if err := resp.Body.Close(); err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("health = %d", resp.StatusCode)
		}
		if resp.ProtoMajor != 2 {
			t.Errorf("protocol = %s, want HTTP/2", resp.Proto)
		}
		return resp.TLS.PeerCertificates[0], nil
	}
	first, err := get(clientCert)
	if err != nil {
		t.Fatalf("client with certificate: %v", err)
	}
	if _, err := get(); err == nil {
		t.Fatal("client without certificate was accepted")
	}

	next := cfg
	next.Server.TLS = material(tls.VerifyClientCertIfGiven)
	if err := s.Reload(next); err != nil {
		t.Fatal(err)
	}
	rotated, err := get()
	if err != nil {
		t.Fatalf("optional client certificate after reload: %v", err)
	}
	if rotated.SerialNumber.Cmp(first.SerialNumber) == 0 {
		t.Fatal("reload did not rotate the server certificate")
	}
	plain := cfg
	plain.Server.TLS = nil
	if err := s.Reload(plain); err == nil {
		t.Fatal("disabling TLS must require a restart")
	}
}
