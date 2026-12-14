package main

import (
	"flag"
	"fmt"
	controller "github.com/3fsrf/3fs-reliability-fabric/internal/controller"
	"github.com/3fsrf/3fs-reliability-fabric/internal/observability"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/factory"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/foundationdb"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/util/validation"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	ctrl.SetLogger(logr.FromSlogHandler(logger.Handler()))
	if err := run(); err != nil {
		logger.Error("controller stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	ns := flag.String("namespace", os.Getenv("POD_NAMESPACE"), "managed namespace and leader election scope")
	addr := flag.String("http-address", "127.0.0.1:8080", "HTTP listen address")
	root := flag.String("artifact-root", "/var/lib/3fsrf/artifacts", "persistent artifact root dedicated to this namespace")
	pinFile := flag.String("retention-pins-file", "", "absolute path to additional retention pins")
	ttl := flag.Duration("retention", 7*24*time.Hour, "age threshold for unreferenced artifacts (0 disables pruning)")
	tokenFile := flag.String("api-token-file", "", "API token file")
	cert := flag.String("http-tls-cert", "", "HTTPS certificate")
	key := flag.String("http-tls-key", "", "HTTPS private key")
	console := flag.Bool("enable-console", false, "allow authenticated console queries without artifact export")
	viewerFile := flag.String("viewer-token-file", "", "protected cluster detail token")
	summaryFile := flag.String("summary-token-file", "", "protected cluster overview token")
	readCluster := flag.String("read-cluster", "", "scope for restricted tokens")
	export := flag.Bool("enable-export", false, "allow authenticated snapshot and plan analysis export")
	certDir := flag.String("webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs", "admission serving certificates")
	ca := flag.String("webhook-client-ca", "", "API server client CA filename within certificate directory")
	proof := flag.String("approval-key-file", "", "shared approval signing key")
	fdb := flag.String("fdbcli", "", "absolute path to fdbcli")
	flag.Parse()
	if len(validation.IsDNS1123Label(*ns)) != 0 || !filepath.IsAbs(*root) || *pinFile != "" && !filepath.IsAbs(*pinFile) || *ttl != 0 && *ttl < time.Hour {
		return fmt.Errorf("invalid namespace, retention or absolute path")
	}
	ctx := ctrl.SetupSignalHandler()
	if *fdb != "" {
		started := time.Now()
		if err := foundationdb.Preflight(ctx, *fdb); err != nil {
			return fmt.Errorf("foundationdb startup preflight failed after %s: %w", time.Since(started), err)
		}
		slog.Info("provider preflight completed", "provider", "foundationdb", "duration", time.Since(started))
	}
	token, err := readCredential(*tokenFile, true)
	if err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || (*cert == "") != (*key == "") || *cert == "" && (!net.ParseIP(host).IsLoopback() || *export || *console) {
		return fmt.Errorf("remote API, console and export require HTTPS")
	}
	var approvalKey []byte
	if *proof != "" || *ca != "" {
		if *proof == "" || *ca == "" || filepath.Base(*ca) != *ca || !filepath.IsLocal(*ca) {
			return fmt.Errorf("webhook mTLS and shared approval key must be configured together")
		}
		approvalKey, err = readCredential(*proof, false)
		if err != nil {
			return err
		}
		if [32]byte(approvalKey) == [32]byte(token) {
			return fmt.Errorf("approval and API credentials must be independent")
		}
	}
	access, err := consoleAccess(*console, *export, *readCluster, *viewerFile, *summaryFile, token, approvalKey)
	if err != nil {
		return err
	}
	scheme, err := controllerScheme()
	if err != nil {
		return err
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	opts := ctrl.Options{Scheme: scheme, Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{*ns: {}}, ReaderFailOnMissingInformer: true}, LeaderElection: true, LeaderElectionNamespace: *ns, LeaderElectionID: "3fsrf-controller-leader", LeaderElectionResourceLock: "leases", Metrics: server.Options{BindAddress: "0"}}
	if approvalKey != nil {
		ws := webhook.NewServer(webhook.Options{CertDir: *certDir, ClientCAName: *ca})
		opts.WebhookServer = ws
	}
	m, err := ctrl.NewManager(cfg, opts)
	if err != nil {
		return err
	}
	metrics := observability.NewMetrics()
	metrics.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "srf_leader", Help: "Whether this replica has leadership."}, func() float64 {
		select {
		case <-m.Elected():
			return 1
		default:
			return 0
		}
	}))
	store := artifact.Store{Root: *root}
	cluster := &controller.StorageClusterReconciler{Client: m.GetClient(), Store: store, Metrics: metrics, ProviderFactory: factory.Factory{Client: m.GetAPIReader(), FDBBinary: *fdb}}
	if err := cluster.SetupWithManager(m); err != nil {
		return err
	}
	if err := (&controller.PolicyReconciler{Client: m.GetClient()}).SetupWithManager(m); err != nil {
		return err
	}
	plans := &controller.MaintenancePlanReconciler{Client: m.GetClient(), Reader: m.GetAPIReader(), ApprovalKey: approvalKey, Store: store, Workers: make(chan struct{}, 2)}
	if err := plans.SetupWithManager(m); err != nil {
		return err
	}
	if approvalKey != nil {
		m.GetWebhookServer().Register("/mutate-storage-maintenance-plan", &admission.Webhook{Handler: plans.MaintenancePlanAdmission()})
	}
	if err := registerAPI(ctx, m, store, plans, metrics, *ns, *addr, *cert, *key, access); err != nil {
		return err
	}
	worker := retentionWorker{reader: m.GetAPIReader(), store: store, namespace: *ns, ttl: *ttl, pinFile: *pinFile, metrics: newRetentionMetrics(metrics.Registry, *ttl > 0)}
	if err := m.Add(worker.runnable()); err != nil {
		return err
	}
	return m.Start(ctx)
}
