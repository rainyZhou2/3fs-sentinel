package server

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"os"
	"strings"
	"sync"
)

type TLSFiles struct{ CertFile, KeyFile, ClientCAFile, DeniedSerialsFile string }
type CertificateSource struct {
	files       TLSFiles
	mu          sync.RWMutex
	certificate *tls.Certificate
	ca          *x509.CertPool
	denied      map[string]bool
}

func NewCertificateSource(files TLSFiles) (*CertificateSource, error) {
	source := &CertificateSource{files: files}
	if err := source.Reload(); err != nil {
		return nil, err
	}
	return source, nil
}
func (s *CertificateSource) Reload() error {
	certificate, err := tls.LoadX509KeyPair(s.files.CertFile, s.files.KeyFile)
	if err != nil {
		return fmt.Errorf("load gateway certificate: %w", err)
	}
	caBytes, err := os.ReadFile(s.files.ClientCAFile)
	if err != nil {
		return fmt.Errorf("load client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return fmt.Errorf("client CA contains no valid certificates")
	}
	denied := map[string]bool{}
	if s.files.DeniedSerialsFile != "" {
		data, err := os.ReadFile(s.files.DeniedSerialsFile)
		if err != nil {
			return err
		}
		for _, serial := range strings.Fields(string(data)) {
			serial = strings.ReplaceAll(serial, ":", "")
			n, ok := new(big.Int).SetString(serial, 16)
			if !ok || n.Sign() <= 0 || len(serial) > 64 || strings.ContainsAny(serial, "+-") {
				return fmt.Errorf("invalid denied certificate serial")
			}
			denied[n.Text(16)] = true
		}
	}
	s.mu.Lock()
	s.certificate, s.ca, s.denied = &certificate, pool, denied
	s.mu.Unlock()
	return nil
}
func (s *CertificateSource) trusted(chain []*x509.Certificate) bool {
	s.mu.RLock()
	ca, denied := s.ca, s.denied[chain[0].SerialNumber.Text(16)]
	s.mu.RUnlock()
	if denied || ca == nil {
		return false
	}
	intermediates := x509.NewCertPool()
	for _, cert := range chain[1:] {
		intermediates.AddCert(cert)
	}
	_, err := chain[0].Verify(x509.VerifyOptions{Roots: ca, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	return err == nil
}
func (s *CertificateSource) Config() *tls.Config {
	return &tls.Config{NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.certificate, nil
	}, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return &tls.Config{NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: s.ca, Certificates: []tls.Certificate{*s.certificate}, VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return fmt.Errorf("client certificate is missing")
			}
			certificate, err := x509.ParseCertificate(raw[0])
			if err != nil {
				return err
			}
			s.mu.RLock()
			defer s.mu.RUnlock()
			if s.denied[strings.ToLower(certificate.SerialNumber.Text(16))] {
				return fmt.Errorf("client certificate is revoked")
			}
			return nil
		}}, nil
	}}
}
