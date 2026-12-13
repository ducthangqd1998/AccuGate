package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
)

var clientAuthModes = map[string]tls.ClientAuthType{
	"none":            tls.NoClientCert,
	"verify_if_given": tls.VerifyClientCertIfGiven,
	"require":         tls.RequireAndVerifyClientCert,
}

// loadTLS reads the certificate, key and client CAs, so a configuration
// check or reload fails before a broken certificate is served.
func (c credentials) loadTLS(raw tlsYAML) (*TLS, error) {
	if raw.CertFile == "" || raw.KeyFile == "" {
		return nil, errors.New("cert_file and key_file are required")
	}
	_, certPEM, err := c.readFile(raw.CertFile)
	if err != nil {
		return nil, err
	}
	_, keyPEM, err := c.readFile(raw.KeyFile)
	if err != nil {
		return nil, err
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("certificate and key: %w", err)
	}
	result := &TLS{Certificate: cert}
	mode := raw.ClientAuth
	if mode == "" {
		mode = "none"
		if raw.ClientCAFile != "" {
			mode = "require"
		}
	}
	auth, ok := clientAuthModes[mode]
	if !ok {
		return nil, errors.New("client_auth must be one of none, verify_if_given, require")
	}
	result.ClientAuth = auth
	switch {
	case auth == tls.NoClientCert && raw.ClientCAFile != "":
		return nil, errors.New("client_ca_file requires client_auth verify_if_given or require")
	case auth == tls.NoClientCert:
		return result, nil
	case raw.ClientCAFile == "":
		return nil, fmt.Errorf("client_auth %s requires client_ca_file", mode)
	}
	file, caPEM, err := c.readFile(raw.ClientCAFile)
	if err != nil {
		return nil, err
	}
	result.ClientCAs = x509.NewCertPool()
	if !result.ClientCAs.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("%s contains no PEM certificates", file)
	}
	return result, nil
}
