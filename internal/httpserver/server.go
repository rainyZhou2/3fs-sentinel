package httpserver

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/apimachinery/pkg/util/validation"
)

var ErrObservationUnavailable = errors.New("observation unavailable")

func observationStatus(err error) int {
	if errors.Is(err, ErrObservationUnavailable) {
		return http.StatusServiceUnavailable
	}
	return http.StatusNotFound
}

type CaptureStatus struct {
	ObservationPolicyHash string        `json:"observationPolicyHash,omitempty"`
	Policy                *model.Policy `json:"-"`
	Hash                  string        `json:"snapshotHash"`
	Complete              bool          `json:"lastCaptureComplete"`
	SupportedRPCs         []string      `json:"supportedRpcs"`
	ConfigVersion         string        `json:"configVersion"`
}
type Config struct {
	Store            artifact.Store
	Registry         prometheus.Gatherer
	TokenHash        [32]byte
	ExportEnabled    bool
	ConsoleEnabled   bool
	ViewerTokenHash  [32]byte
	SummaryTokenHash [32]byte
	ReadCluster      string
	Ready            func() bool
	Leader           func() bool
	LatestSnapshot   func(context.Context, string) (CaptureStatus, error)
	Assessment       func(ctx context.Context, name, uid, hash string) (any, error)
	Rejoin           func(ctx context.Context, name, uid, hash string) (any, error)
	PlanPage         func(context.Context, int64, string) (any, error)
	PlanSummary      func(context.Context, string) (any, error)
	Namespace        string
	PlanAnalysis     func(ctx context.Context, name, uid, hash string) (artifact.Manifest, error)
}
type Server struct {
	config                        Config
	workers                       chan struct{}
	exports, simulations, loading chan struct{}
	cache                         *indexCache
	projection                    projectionCache
	metrics                       queryMetrics
}

func New(config Config) *Server {
	registry := prometheus.NewRegistry()
	if config.Registry != nil {
		config.Registry = prometheus.Gatherers{config.Registry, registry}
	}
	return &Server{config: config, cache: newIndexCache(), metrics: newQueryMetrics(registry), workers: make(chan struct{}, 2), exports: make(chan struct{}, 1), simulations: make(chan struct{}, 1), loading: make(chan struct{}, 1)}
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if s.config.Ready != nil && s.config.Ready() {
			writeJSON(w, 200, map[string]string{"status": "ready"})
			return
		}
		writeJSON(w, 503, map[string]string{"status": "notReady"})
	})
	if s.config.Registry != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(s.config.Registry, promhttp.HandlerOpts{}))
	}
	mux.Handle("GET /capabilities", s.authenticated(http.HandlerFunc(s.capabilities)))
	mux.Handle("GET /snapshot/summary", s.authenticated(http.HandlerFunc(s.summary)))
	mux.Handle("GET /api/v1/plans/{name}/rejoin", s.authenticated(s.planEvidence("rejoin", s.config.Rejoin)))
	mux.Handle("GET /plans/{name}", s.authenticated(http.HandlerFunc(s.plan)))
	if s.config.ExportEnabled || s.config.ConsoleEnabled {
		s.registerConsole(mux)
		mux.Handle("GET /api/v1/plans/{name}/assessment", s.authenticated(s.planEvidence("assessment", s.config.Assessment)))
		mux.Handle("GET /api/v1/plans", s.authenticated(http.HandlerFunc(s.plans)))
	}
	if s.config.ExportEnabled {
		mux.Handle("GET /plans/{name}/analysis/export", s.authorize("export", http.HandlerFunc(s.analysisExport)))
		mux.Handle("GET /snapshot/export", s.authorize("export", http.HandlerFunc(s.export)))
	}
	return http.MaxBytesHandler(mux, 1<<20)
}
func (s *Server) authenticated(next http.Handler) http.Handler {
	return s.authorize("operator", next)
}

func (s *Server) access(hash [32]byte, route string, r *http.Request) string {
	operator := subtle.ConstantTimeCompare(hash[:], s.config.TokenHash[:])
	viewer := subtle.ConstantTimeCompare(hash[:], s.config.ViewerTokenHash[:])
	summary := subtle.ConstantTimeCompare(hash[:], s.config.SummaryTokenHash[:])
	if operator+viewer+summary != 1 {
		return ""
	}
	if operator == 1 {
		return "operator"
	}
	if route == "operator" || route == "schedule" || route == "export" || s.config.ReadCluster == "" {
		return ""
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(values["cluster"]) != 1 || values.Get("cluster") != s.config.ReadCluster {
		return ""
	}
	if summary == 1 && route == "overview" {
		return "summary"
	}
	if viewer == 1 {
		return "viewer"
	}
	return ""
}

func (s *Server) authorize(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || token == "" || len(r.Header.Values("Authorization")) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		hash := sha256.Sum256([]byte(token))
		role := s.access(hash, route, r)
		if role == "" {
			slog.Warn("API access denied", "route", r.Pattern)
			writeJSON(w, 403, map[string]string{"error": "forbidden"})
			return
		}
		pool := s.workers
		switch route {
		case "simulate", "trends", "schedule", "snapshots":
			pool = s.simulations
		case "export":
			pool = s.exports
		}
		w.Header().Set("X-3fsrf-Access", role)
		select {
		case pool <- struct{}{}:
			defer func() { <-pool }()
		default:
			s.metrics.rejected.WithLabelValues(route, role).Inc()
			writeJSON(w, 429, map[string]string{"error": "busy"})
			return
		}
		w.Header().Set("X-3fsrf-Leader", strconv.FormatBool(s.config.Leader != nil && s.config.Leader()))
		started := time.Now()
		next.ServeHTTP(w, r)
		s.metrics.requests.WithLabelValues(route, role).Observe(time.Since(started).Seconds())
		slog.Info("API access", "role", role, "route", r.Pattern, "duration", time.Since(started))
	})
}
func (s *Server) resolve(r *http.Request) (string, error) {
	if hash := r.URL.Query().Get("hash"); hash != "" {
		return hash, nil
	}
	latest, err := s.config.LatestSnapshot(r.Context(), r.URL.Query().Get("cluster"))
	return latest.Hash, err
}
func (s *Server) capabilities(w http.ResponseWriter, r *http.Request) {
	latest, err := s.config.LatestSnapshot(r.Context(), r.URL.Query().Get("cluster"))
	if err != nil {
		writeJSON(w, observationStatus(err), map[string]string{"error": "select an available cluster"})
		return
	}
	writeJSON(w, 200, struct {
		CaptureStatus
		Export             bool `json:"exportEnabled"`
		Leader             bool `json:"leader"`
		ChunkLevelVerified bool `json:"chunkLevelVerified"`
	}{CaptureStatus: latest, Export: s.config.ExportEnabled, Leader: s.config.Leader != nil && s.config.Leader()})
}
func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) (artifact.Manifest, bool) {
	hash, err := s.resolve(r)
	if err != nil {
		writeJSON(w, observationStatus(err), map[string]string{"error": "snapshot unavailable"})
		return artifact.Manifest{}, false
	}
	snap, m, err := s.config.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if cluster := r.URL.Query().Get("cluster"); err != nil || cluster != "" && cluster != m.ClusterID {
		writeJSON(w, 404, map[string]string{"error": "snapshot unavailable"})
		return artifact.Manifest{}, false
	}
	now := time.Now().UTC()
	w.Header().Set("X-3fsrf-Age-Seconds", strconv.FormatInt(max(0, int64(now.Sub(snap.ObservedAt).Seconds())), 10))
	w.Header().Set("X-3fsrf-Stale", strconv.FormatBool(snap.Stale(now)))
	return m, true
}
func (s *Server) summary(w http.ResponseWriter, r *http.Request) {
	if m, ok := s.snapshot(w, r); ok {
		writeJSON(w, 200, m)
	}
}
func (s *Server) plan(w http.ResponseWriter, r *http.Request) {
	if s.config.PlanSummary == nil {
		writeJSON(w, 501, map[string]string{"error": "plan service unavailable"})
		return
	}
	value, err := s.config.PlanSummary(r.Context(), r.PathValue("name"))
	if err != nil {
		writeJSON(w, 404, map[string]string{"error": "plan unavailable"})
		return
	}
	writeJSON(w, 200, value)
}
func (s *Server) export(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("cluster") == "" {
		writeJSON(w, 400, map[string]string{"error": "cluster required"})
		return
	}
	manifest, ok := s.snapshot(w, r)
	if !ok {
		return
	}
	s.archive(w, r, manifest, "snapshot")
}

func (s *Server) analysisExport(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	name, uid, hash := r.PathValue("name"), query.Get("uid"), query.Get("hash")
	if err != nil || len(query) != 3 || len(query["uid"]) != 1 || len(query["hash"]) != 1 || len(query["namespace"]) != 1 || len(validation.IsDNS1123Subdomain(name)) != 0 || len(validation.IsDNS1123Label(query.Get("namespace"))) != 0 || strings.TrimSpace(uid) == "" || len(uid) > 128 || !artifact.ValidHash(hash) {
		writeJSON(w, 400, map[string]string{"error": "plan name, namespace, uid and analysis hash required"})
		return
	}
	if s.config.PlanAnalysis == nil || query.Get("namespace") != s.config.Namespace {
		writeJSON(w, 404, map[string]string{"error": "plan unavailable"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	m, err := s.config.PlanAnalysis(ctx, name, uid, hash)
	if err != nil || m.ContentHash != hash || m.APIVersion != model.AnalysisAPIVersion || m.Validate() != nil || !m.Complete || ctx.Err() != nil {
		writeJSON(w, 409, map[string]string{"error": "analysis unavailable or no longer current"})
		return
	}
	w.Header().Set("X-3fsrf-Age-Seconds", strconv.FormatInt(max(0, int64(time.Since(m.SourceStart).Seconds())), 10))
	s.archive(w, r, m, "analysis")
}

func (s *Server) archive(w http.ResponseWriter, r *http.Request, manifest artifact.Manifest, kind string) {
	path, err := s.config.Store.Path(manifest.ContentHash)
	if err != nil {
		writeJSON(w, 404, map[string]string{"error": "artifact unavailable"})
		return
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		writeJSON(w, 404, map[string]string{"error": "artifact unavailable"})
		return
	}
	defer root.Close()
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", "attachment; filename="+kind+".zip")
	zipper := zip.NewWriter(w)
	sections := append([]artifact.Section{{Path: artifact.ManifestFile, Bytes: -1}}, manifest.Sections...)
	for _, section := range sections {
		if r.Context().Err() != nil {
			return
		}
		if err := writeSection(root, zipper, section); err != nil {
			slog.Error("artifact export interrupted", "hash", manifest.ContentHash, "section", section.Name, "error", err)
			return
		}
	}
	if err := zipper.Close(); err != nil {
		slog.Error("artifact export failed", "hash", manifest.ContentHash, "error", err)
	}
}
func writeSection(root *os.Root, zipper *zip.Writer, section artifact.Section) error {
	info, err := root.Lstat(section.Path)
	if err != nil || !info.Mode().IsRegular() || section.Bytes >= 0 && section.Bytes != info.Size() || section.Bytes < 0 && info.Size() > artifact.DefaultLimits().MaxManifestBytes {
		return fmt.Errorf("artifact section changed")
	}
	file, err := root.Open(section.Path)
	if err != nil {
		return err
	}
	defer file.Close()
	dest, err := zipper.Create(section.Path)
	if err != nil {
		return err
	}
	size, err := io.Copy(dest, io.LimitReader(file, info.Size()+1))
	if err != nil {
		return err
	}
	if size != info.Size() {
		return fmt.Errorf("artifact section changed during export")
	}
	return nil
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func ListenAndServe(server *http.Server) error {
	configure(server)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("HTTP server: %w", err)
	}
	return nil
}

func ListenAndServeTLS(server *http.Server, certFile, keyFile string) error {
	configure(server)
	if err := server.ListenAndServeTLS(certFile, keyFile); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("HTTPS server: %w", err)
	}
	return nil
}

func configure(server *http.Server) {
	server.ReadHeaderTimeout = 5 * time.Second
	server.ReadTimeout = 30 * time.Second
	server.WriteTimeout = 60 * time.Second
	server.IdleTimeout = 90 * time.Second
	server.MaxHeaderBytes = 1 << 20
}

func (s *Server) planEvidence(kind string, fetch func(context.Context, string, string, string) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		name, uid, hash := r.PathValue("name"), q.Get("uid"), q.Get("hash")
		if err != nil || len(r.URL.RawQuery) > 4096 || len(q) != 2 || len(q["uid"]) != 1 || len(q["hash"]) != 1 || len(validation.IsDNS1123Subdomain(name)) != 0 || len(uid) > 128 || strings.TrimSpace(uid) == "" || !artifact.ValidHash(hash) {
			writeJSON(w, 400, map[string]string{"error": "invalid_plan_identity"})
			return
		}
		if fetch == nil {
			writeJSON(w, 503, map[string]string{"error": kind + "_unavailable"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		v, err := fetch(ctx, name, uid, hash)
		if err != nil || ctx.Err() != nil {
			writeJSON(w, 409, map[string]string{"error": "approval_or_observation_changed"})
			return
		}
		writeJSON(w, 200, v)
	}
}

func (s *Server) plans(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	limit := int64(25)
	if err == nil && q.Has("limit") {
		limit, err = strconv.ParseInt(q.Get("limit"), 10, 32)
	}
	if err != nil || len(r.URL.RawQuery) > 4096 || limit < 1 || limit > 100 || len(q["limit"]) > 1 || len(q["continue"]) > 1 || q.Has("continue") && q.Get("continue") == "" || len(q) != len(q["limit"])+len(q["continue"]) {
		writeJSON(w, 400, map[string]string{"error": "invalid_query"})
		return
	}
	if s.config.PlanPage == nil {
		writeJSON(w, 503, map[string]string{"error": "plan_list_unavailable"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	data, err := s.config.PlanPage(ctx, limit, q.Get("continue"))
	if err != nil || ctx.Err() != nil {
		writeJSON(w, 503, map[string]string{"error": "plan_list_unavailable"})
		return
	}
	writeJSON(w, 200, data)
}
