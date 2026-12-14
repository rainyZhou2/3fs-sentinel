//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/server"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/admin"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestGateway100Tables(t *testing.T) {
	dir := t.TempDir()
	certificates(t, dir)
	src, err := server.NewCertificateSource(server.TLSFiles{CertFile: dir + "/tls.crt", KeyFile: dir + "/tls.key", ClientCAFile: dir + "/ca.crt"})
	checked(t, err)
	prepareAdminOutput(t, dir)
	runner := command.Runner{Binary: filepath.Join(dir, "fixture-cli"), ConfigPath: dir}
	listener := loopback(t)
	var calls atomic.Uint32
	count := func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		calls.Add(1)
		return handler(srv, stream)
	}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(src.Config())), grpc.StreamInterceptor(count))
	gatewayv1.RegisterAdminGatewayServer(g, server.New(server.Config{Certificates: src, ClusterID: "lab", Release: "e23f2af", AllowedClients: map[string]bool{"unit": true}}, runner, slog.New(slog.NewTextHandler(io.Discard, nil))))
	go func() {
		if err := g.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			t.Errorf("gateway: %v", err)
		}
	}()
	t.Cleanup(g.Stop)
	endpoint := admin.Endpoint{Address: listener.Addr().String(), CAFile: dir + "/ca.crt", CertFile: dir + "/tls.crt", KeyFile: dir + "/tls.key"}
	builder := snapshot.Builder{Providers: []provider.Provider{admin.Provider{ClusterID: "lab", Endpoints: []admin.Endpoint{endpoint}}}, Timeout: time.Minute, MaxSnapshotAge: time.Minute}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	start := time.Now()
	s, err := builder.Build(ctx, "lab")
	elapsed := time.Since(start)
	checked(t, err)
	t.Logf("synthetic admin_cli over mTLS, streams=%d, tables=%d, chains=%d, targets=%d, nodes=%d, build=%s", calls.Load(), len(s.ChainTables), len(s.Chains), len(s.Targets), len(s.Nodes), elapsed)
	if elapsed > time.Minute || !s.Quality.Complete || s.ConfigChangedDuringCapture || calls.Load() != 208 || len(s.ChainTables) != 100 || len(s.Chains) != 100000 || len(s.Targets) != 12288 || len(s.Nodes) != 128 {
		t.Fatalf("incomplete or out of budget: %v", s.MissingData)
	}
	checked(t, s.Validate())
	for i, table := range s.ChainTables {
		if table.ID != strconv.Itoa(i+1) || len(table.ChainIDs) != 1000 {
			t.Fatalf("incorrect table %d", i+1)
		}
		for j, id := range table.ChainIDs {
			if id != strconv.Itoa(i*1000+j+1) {
				t.Fatalf("incorrect table %d chain %d", i+1, j)
			}
		}
	}
}

func prepareAdminOutput(t *testing.T, dir string) {
	t.Helper()
	checked(t, os.WriteFile(filepath.Join(dir, "fixture-cli"), []byte("#!/bin/sh\n[ \"$#\" -eq 3 ] && [ \"$1\" = --cfg ] || exit 2\nexec /bin/cat \"$2/$3\"\n"), 0700))
	write := func(name string, b *strings.Builder) {
		checked(t, os.WriteFile(filepath.Join(dir, name), []byte(b.String()), 0600))
	}
	var nodes, targets, chains, tables strings.Builder
	nodes.WriteString("Id   Type     Status               Hostname  Pid  Tags  LastHeartbeatTime  ConfigVersion  ReleaseVersion\n")
	for i := 1; i <= 128; i++ {
		fmt.Fprintf(&nodes, "%-5dSTORAGE  HEARTBEAT_CONNECTED  host      300  []    N/A                17(UPTODATE)   e23f2af\n", i)
	}
	targets.WriteString("TargetId  ChainId  Role    PublicState  LocalState  NodeId  DiskIndex  UsedSize\n")
	chains.WriteString("ChainId  ReferencedBy  ChainVersion  Status   PreferredOrder  Target                     Target                     Target\n")
	tables.WriteString("ChainTableId  ChainTableVersion  ChainCount  ReplicaCount  Desc\n")
	for table := 1; table <= 100; table++ {
		fmt.Fprintf(&tables, "%-14d3                  1000        3             fixture\n", table)
		var members strings.Builder
		members.WriteString("ChainId  ChainTable  ChainTableVersion  ChainVersion  Status   PreferredOrder  Target                     Target                     Target\n")
		for j := 0; j < 1000; j++ {
			id := (table-1)*1000 + j + 1
			var cells [3]string
			for k, role := range []string{"HEAD", "MIDDLE", "TAIL"} {
				target := (id - 1 + k) % 12288
				fmt.Fprintf(&targets, "%-10d%-9d%-8sSERVING      UPTODATE    %-8d%-11d12\n", target+1, id, role, target%128+1, target/128/6)
				cells[k] = fmt.Sprintf("%d(SERVING-UPTODATE)", target+1)
			}
			suffix := fmt.Sprintf("6             SERVING  []              %-27s%-27s%s\n", cells[0], cells[1], cells[2])
			fmt.Fprintf(&chains, "%-9d%-14d%s", id, table, suffix)
			fmt.Fprintf(&members, "%-9d%-12d3                  %s", id, table, suffix)
		}
		write(fmt.Sprintf("list-chains -t %d -v 3", table), &members)
	}
	write("list-nodes", &nodes)
	write("list-targets", &targets)
	write("list-chains", &chains)
	write("list-chain-tables", &tables)
}
