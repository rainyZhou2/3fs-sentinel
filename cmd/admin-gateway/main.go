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
	"golang.org/x/time/rate"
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
	global := flag.Int("global-rpc-rate", gatewayserver.DefaultRPCRate, "gateway RPCs per second (1-32)")
	client := flag.Int("client-rpc-rate", gatewayserver.DefaultRPCRate, "RPCs per second per client CN (1-global-rpc-rate)")
	burst := flag.Int("rpc-burst", gatewayserver.DefaultRPCBurst, "global and per-client RPC burst (1-8)")
	concurrent := flag.Int("max-concurrent", gatewayserver.DefaultConcurrency, "maximum concurrent admin commands (1-4)")
	flag.Parse()
	if err := validateRPCLimits(*global, *client, *burst, *concurrent); err != nil {
		return err
	}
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
	service := gatewayserver.New(gatewayserver.Config{ClusterID: *cluster, Release: *release, AllowedClients: clients, Certificates: source,
		GlobalRate: rate.Limit(*global), PerClientRate: rate.Limit(*client), RPCBurst: *burst, MaxConcurrent: *concurrent,
	}, runner, logger)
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
	logger.Info("admin gateway listening", "address", *listen, "cluster", *cluster, "globalRate", *global, "clientRate", *client, "burst", *burst, "maxConcurrent", *concurrent)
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

func validateRPCLimits(global, client, burst, concurrent int) error {
	if global < 1 || global > 32 || client < 1 || client > global || burst < 1 || burst > 8 || concurrent < 1 || concurrent > 4 {
		return fmt.Errorf("invalid RPC budget: require 1 <= client <= global <= 32, burst 1-8 and concurrency 1-4")
	}
	return nil
}
