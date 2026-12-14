package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func rpcPeer(ctx context.Context, name string) context.Context {
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: name}}
	return peer.NewContext(ctx, &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}}})
}

func TestSharedRPCBudget(t *testing.T) {
	s := New(Config{}, nil, nil)
	for range 4 {
		if err := s.wait(rpcPeer(t.Context(), "a")); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	if err := s.wait(rpcPeer(ctx, "b")); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("other identity bypassed global burst: %v", err)
	}
	if s.config.PerClientRate < 4 {
		t.Fatal("default permits fewer than 210 RPCs per minute")
	}
}

func TestRPCAdmission(t *testing.T) {
	s := New(Config{MaxConcurrent: 1, GlobalRate: 6, PerClientRate: 1, RPCBurst: 1}, nil, nil)
	ctx := rpcPeer(t.Context(), "a")
	if err := s.admit(ctx, true); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.admit(canceled, true); status.Code(err) != codes.Canceled {
		t.Fatalf("blocked command lost cancellation: %v", err)
	}
	<-s.semaphore
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if err := s.admit(short, true); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("burst not enforced: %v", err)
	}
	if len(s.semaphore) != 0 || len(s.admission) != 0 {
		t.Fatal("failed admission leaked slots")
	}
	for range cap(s.admission) {
		s.admission <- struct{}{}
	}
	if err := s.wait(ctx); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("queue not bounded: %v", err)
	}
}
