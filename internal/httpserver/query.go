package httpserver

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

//go:embed console/index.html console/console.css console/console.js
var consoleFiles embed.FS

func (s *Server) registerConsole(mux *http.ServeMux) {
	for route, file := range map[string]string{"{$}": "index.html", "console.css": "console.css", "console.js": "console.js"} {
		mux.HandleFunc("GET /console/"+route, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
			w.Header().Set("Referrer-Policy", "no-referrer")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
			http.ServeFileFS(w, r, consoleFiles, "console/"+file)
		})
	}
	for route, filters := range map[string][]string{
		"schedule": {"id", "secondary", "maxBatch", "batch", "scheduleHash"}, "snapshots": {"cursor", "until"}, "overview": nil, "nodes": nil, "targets": {"state", "node", "id"}, "chains": {"target", "table", "id"}, "tables": nil,
		"risks": {"severity", "chain", "reason"}, "recoveries": nil, "trends": {"before", "node", "workload", "affectedOnly"}, "simulate": {"action", "id", "secondary"},
	} {
		mux.Handle("GET /api/v1/"+route, s.authorize(route, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.query(w, r, route, filters)
		})))
	}
}

type selection struct {
	url.Values
	offset, limit int
}

func parseSelection(raw, route string, filters []string) (selection, bool) {
	if len(raw) > 4096 {
		return selection{}, false
	}
	values, err := url.ParseQuery(raw)
	q := selection{Values: values, limit: 25}
	if err != nil || !q.Has("cluster") || utf8.RuneCountInString(q.Get("cluster")) > 128 || (route != "overview" || q.Has("hash")) && !artifact.ValidHash(q.Get("hash")) {
		return q, false
	}
	for k, entries := range values {
		v := entries[0]
		if len(entries) != 1 || v == "" || !utf8.ValidString(v) || len(v) > 512 || strings.TrimSpace(v) != v || strings.IndexFunc(v, unicode.IsControl) >= 0 {
			return q, false
		}
		switch k {
		case "cluster", "hash":
		case "policyHash":
			if !artifact.ValidHash(v) {
				return q, false
			}
		case "offset", "limit", "q":
			if route == "schedule" || route == "snapshots" && k != "limit" || route == "overview" || route == "simulate" && k == "q" {
				return q, false
			}
			if k != "q" {
				n, err := strconv.ParseUint(v, 10, 31)
				if err != nil || k == "limit" && (n < 1 || n > 100) {
					return q, false
				}
				if k == "limit" {
					q.limit = int(n)
				} else {
					q.offset = int(n)
				}
			}
		default:
			if !slices.Contains(filters, k) {
				return q, false
			}
		}
	}
	if q.Has("id") && q.Has("q") {
		return q, false
	}
	if q.Has("state") && !model.ServingState(q.Get("state")).Valid() || q.Has("severity") && !slices.Contains([]string{"critical", "warning"}, q.Get("severity")) {
		return q, false
	}
	if route == "snapshots" {
		_, _, err := q.catalogueBoundary()
		return q, err == nil
	}
	if route == "schedule" {
		return q, q.validSchedule()
	}
	if route == "trends" {
		if q.Has("q") || q.Has("before") && (!artifact.ValidHash(q.Get("before")) || q.Get("before") == q.Get("hash")) || q.Has("affectedOnly") && q.Get("affectedOnly") != "true" {
			return q, false
		}
		return q, q.historyOptions().Validate() == nil
	}
	if route == "simulate" {
		if q.Get("action") == string(model.EvaluateMaintenanceBatch) {
			return q, q.action().Validate() == nil
		}
		if q.Has("secondary") {
			return q, false
		}
		switch model.ActionType(q.Get("action")) {
		case model.FailNode, model.FailRack, model.FailSSD, model.FailNetworkDomain, model.EvaluateMaintenance:
			return q, q.Has("id")
		default:
			return q, false
		}
	}
	return q, true
}

func (q selection) action() model.Action {
	kind := model.ActionType(q.Get("action"))
	if kind == model.EvaluateMaintenanceBatch {
		ids := strings.Split(q.Get("id"), ",")
		slices.Sort(ids)
		return model.Action{Type: kind, NodeIDs: ids, SecondaryNodeID: q.Get("secondary")}
	}
	return model.Action{Type: kind, ResourceID: q.Get("id")}
}

type view struct {
	index               *queryIndex
	cacheHit, beforeHit bool
	projection          *projectionCache
	snapshot            *model.ClusterSnapshot
	policy              model.Policy
	hash, policyHash    string
	selection
}

func policyFor(c CaptureStatus, cluster string) model.Policy {
	if c.Policy != nil {
		return *c.Policy
	}
	return model.DefaultPolicy(cluster)
}

// Limit the total work before decoding a potentially large shared artifact.
// GetSnapshot subsequently verifies the address and every section digest.
func (s *Server) readView(ctx context.Context, route string, q selection, c CaptureStatus) (view, string) {
	hash := q.Get("hash")
	if hash == "" {
		hash = c.Hash
	}
	path, err := s.config.Store.Path(hash)
	if err != nil {
		return view{}, "snapshot_unavailable"
	}
	limits := artifact.DefaultLimits()
	manifest, err := artifact.ReadManifest(path, limits)
	if err != nil || manifest.ContentHash != hash || manifest.APIVersion != model.SnapshotAPIVersion {
		s.invalidateIndex(hash)
		return view{}, "snapshot_unavailable"
	}
	if manifest.ClusterID != q.Get("cluster") {
		return view{}, "snapshot_unavailable"
	}
	var bytes int64
	var rows uint64
	for _, section := range manifest.Sections {
		bytes += section.Bytes
		rows += section.Rows
	}
	if bytes > 256<<20 || rows > 1000000 {
		return view{}, "query_too_large"
	}
	scope := historyIndex
	if hash == c.Hash {
		scope = currentIndex
	}
	idx, hit, err := s.indexFor(ctx, indexRequest{route: route, scope: scope, path: path, manifest: manifest, bytes: bytes})
	if err != nil {
		return view{}, "snapshot_unavailable"
	}
	snap := idx.snapshot
	if snap.ClusterID != manifest.ClusterID {
		return view{}, "snapshot_unavailable"
	}
	p := policyFor(c, snap.ClusterID)
	ph, err := model.CanonicalHash(p)
	if err != nil || p.Validate() != nil {
		return view{}, "invalid_policy"
	}
	if c.ObservationPolicyHash != "" && c.ObservationPolicyHash != ph || q.Has("policyHash") && q.Get("policyHash") != ph {
		return view{}, "policy_changed"
	}
	return view{index: idx, projection: &s.projection, cacheHit: hit, snapshot: snap, selection: q, policy: p, hash: hash, policyHash: ph}, ""
}

func (v view) current(c CaptureStatus) bool {
	return c.Hash == v.hash && c.ConfigVersion == v.snapshot.ConfigVersion
}
func (v view) stale(now time.Time) bool {
	snap := v.snapshot
	return snap.CreatedAt.After(now) || snap.ObservedAt.After(snap.CreatedAt) || !now.Before(planner.ValidUntil(snap, v.policy))
}
func (v view) canSimulate(c CaptureStatus) bool {
	snap := v.snapshot
	return v.current(c) && c.Complete && snap.Quality.Complete && !snap.ConfigChangedDuringCapture &&
		snap.Capabilities.ChainVersionCapture && snap.ConfigVersion != "unknown" && snap.Capabilities.ConfigVersion == snap.ConfigVersion &&
		len(snap.Chains) > 0 && len(snap.MissingData) == 0 && !v.stale(time.Now())
}

func (s *Server) query(w http.ResponseWriter, r *http.Request, route string, filters []string) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	fail := func(status int, reason string) {
		if ctx.Err() != nil {
			status, reason = 504, "query_timeout"
		}
		slog.Warn("console query", "route", route, "result", reason, "duration", time.Since(started))
		writeJSON(w, status, map[string]string{"error": reason})
	}
	q, ok := parseSelection(r.URL.RawQuery, route, filters)
	if !ok {
		fail(400, "invalid_query")
		return
	}
	if s.config.LatestSnapshot == nil {
		fail(503, "cluster_unavailable")
		return
	}
	latest, err := s.config.LatestSnapshot(ctx, q.Get("cluster"))
	if err != nil || ctx.Err() != nil {
		fail(observationStatus(err), "cluster_unavailable")
		return
	}
	v, reason := s.readView(ctx, route, q, latest)
	if reason != "" {
		switch reason {
		case "query_too_large":
			fail(413, reason)
		case "policy_changed", "invalid_policy":
			fail(409, reason)
		default:
			fail(404, reason)
		}
		return
	}
	requiresFresh := route == "simulate" || route == "schedule"
	if ctx.Err() != nil || requiresFresh && !v.canSimulate(latest) {
		fail(409, "baseline_unavailable")
		return
	}
	var data any
	if route == "schedule" {
		data, err = v.schedule(ctx, s.config.Namespace, latest.ObservationPolicyHash != "")
	} else if route == "snapshots" {
		until, cursor, _ := q.catalogueBoundary()
		data, err = s.config.Store.Snapshots(ctx, v.snapshot.ClusterID, until, cursor, q.limit)
		if err != nil {
			fail(503, "catalogue_unavailable")
			return
		}
	} else if route == "trends" {
		data, err = s.trends(ctx, &v, latest)
	} else {
		data, err = v.result(ctx, route)
	}
	if errors.Is(err, workload.ErrBudgetExceeded) {
		fail(422, "workload_budget_exceeded")
		return
	}
	if err != nil || ctx.Err() != nil {
		fail(422, "analysis_unavailable")
		return
	}
	snap := v.snapshot
	if requiresFresh || route == "trends" {
		latest, err = s.config.LatestSnapshot(ctx, snap.ClusterID)
		hash, hashErr := model.CanonicalHash(policyFor(latest, snap.ClusterID))
		policyChanged := hashErr != nil || hash != v.policyHash || latest.ObservationPolicyHash != "" && latest.ObservationPolicyHash != hash
		missingPolicy := route == "schedule" && q.Has("batch") && latest.ObservationPolicyHash == ""
		if err != nil || policyChanged || missingPolicy || requiresFresh && !v.canSimulate(latest) {
			fail(409, "baseline_changed")
			return
		}
	}
	now := time.Now().UTC()
	age := max(0, int64(now.Sub(snap.ObservedAt)/time.Second))
	stale := v.stale(now)
	w.Header().Set("X-3fsrf-Index-Hit", strconv.FormatBool(v.cacheHit))
	if v.Has("before") {
		w.Header().Set("X-3fsrf-Before-Index-Hit", strconv.FormatBool(v.beforeHit))
	}
	w.Header().Set("X-3fsrf-Age-Seconds", strconv.FormatInt(age, 10))
	w.Header().Set("X-3fsrf-Stale", strconv.FormatBool(stale))
	meta := map[string]any{
		"clusterId": snap.ClusterID, "snapshotHash": v.hash, "policy": v.policy.Name, "policyHash": v.policyHash, "policyMode": v.policy.Mode,
		"configVersion": snap.ConfigVersion, "observedAt": snap.ObservedAt, "validUntil": planner.ValidUntil(snap, v.policy),
		"access": w.Header().Get("X-3fsrf-Access"), "current": v.current(latest), "lastCaptureComplete": latest.Complete, "complete": snap.Quality.Complete,
		"stale": stale, "ageSeconds": age, "serverTime": now, "chunkLevelVerified": false, "canSimulate": v.canSimulate(latest), "namespace": s.config.Namespace,
	}
	body, err := json.Marshal(map[string]any{"meta": meta, "data": data})
	if err != nil || ctx.Err() != nil {
		fail(500, "encoding_failed")
		return
	}
	if len(body) > 4<<20 {
		fail(413, "response_too_large")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(body); err != nil {
		slog.Warn("console query", "route", route, "result", "write_failed", "duration", time.Since(started))
		return
	}
	slog.Info("console query", "route", route, "snapshot", v.hash, "indexHit", v.cacheHit, "access", w.Header().Get("X-3fsrf-Access"), "result", "ok", "duration", time.Since(started))
}
