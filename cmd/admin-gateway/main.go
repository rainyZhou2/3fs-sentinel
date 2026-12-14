package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	gatewayserver "github.com/3fsrf/3fs-reliability-fabric/internal/gateway/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gateway startup failed:", err)
		os.Exit(1)
	}
}
func run() error {
	listen := flag.String("listen", "127.0.0.1:9443", "management-network listen address")
	cluster := flag.String("cluster-id", "", "expected 3FS cluster ID")
	release := flag.String("release", "", "tested 3FS release or commit")
	binary := flag.String("admin-cli", "", "absolute admin_cli path")
	config := flag.String("admin-cli-config", "", "protected admin_cli config containing credentials")
	cert := flag.String("tls-cert", "", "gateway certificate")
	key := flag.String("tls-key", "", "gateway private key")
	clientCA := flag.String("client-ca", "", "client CA")
	denied := flag.String("denied-serials-file", "", "revoked client certificate serials")
	allowed := flag.String("allowed-clients", "", "comma-separated client certificate CNs")
	maxOutput := flag.Int64("max-output-bytes", 2<<30, "maximum command output")
	timeout := flag.Duration("command-timeout", 30*time.Second, "maximum command runtime")
	flag.Parse()
	if os.Geteuid() == 0 {
		return fmt.Errorf("gateway must not run as root")
	}
	if *cluster == "" || *release == "" || !filepath.IsAbs(*binary) || *config == "" || *cert == "" || *key == "" || *clientCA == "" {
		return fmt.Errorf("cluster, release, absolute admin_cli, protected config and mTLS files are required")
	}
	if *timeout <= 0 || *timeout > 5*time.Minute || *maxOutput <= 0 || *maxOutput > 8<<30 {
		return fmt.Errorf("invalid command limits")
	}
	if err := protectedFile(*config); err != nil {
		return err
	}
	clients := map[string]bool{}
	for _, identity := range strings.Split(*allowed, ",") {
		if identity != "" {
			clients[identity] = true
		}
	}
	if len(clients) == 0 {
		return fmt.Errorf("at least one allowed client identity is required")
	}
	source, err := gatewayserver.NewCertificateSource(gatewayserver.TLSFiles{CertFile: *cert, KeyFile: *key, ClientCAFile: *clientCA, DeniedSerialsFile: *denied})
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	runner := command.Runner{Binary: *binary, ConfigPath: *config, Limits: command.Limits{MaxOutputBytes: *maxOutput, Timeout: *timeout}}
	service := gatewayserver.New(gatewayserver.Config{ClusterID: *cluster, Release: *release, AllowedClients: clients, Certificates: source}, runner, logger)
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(source.Config())), grpc.MaxRecvMsgSize(64*1024), grpc.MaxSendMsgSize(128*1024))
	gatewayv1.RegisterAdminGatewayServer(grpcServer, service)
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	reload := make(chan os.Signal, 1)
	signal.Notify(reload, syscall.SIGHUP)
	defer signal.Stop(reload)
	go func() {
		for {
			select {
			case <-reload:
				if err := source.Reload(); err != nil {
					logger.Error("certificate reload failed", "error", err)
				} else {
					logger.Info("certificate and revocation configuration reloaded")
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		<-ctx.Done()
		timer := time.AfterFunc(20*time.Second, grpcServer.Stop)
		defer timer.Stop()
		grpcServer.GracefulStop()
	}()
	logger.Info("admin gateway listening", "address", *listen, "cluster", *cluster)
	return grpcServer.Serve(listener)
}
func protectedFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("admin_cli config must be a regular file with mode 0600")
	}
	return nil
}
