package server

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"math/big"
	"testing"
	"time"
)

func TestRevocationDuringConnection(t *testing.T) {
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "ops"}, SerialNumber: big.NewInt(42), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}}})
	src := &CertificateSource{ca: roots, denied: map[string]bool{}}
	s := New(Config{AllowedClients: map[string]bool{"ops": true}, ClusterID: "a", Certificates: src}, nil, nil)
	check := func(expected codes.Code) {
		t.Helper()
		if err := s.authorize(ctx, "ListChains", "a"); status.Code(err) != expected {
			t.Fatalf("%v, expected %v", err, expected)
		}
	}
	check(codes.OK)
	src.denied["2a"] = true
	check(codes.Unauthenticated)
	delete(src.denied, "2a")
	cert.NotAfter = time.Now().Add(-time.Minute)
	check(codes.Unauthenticated)
}
