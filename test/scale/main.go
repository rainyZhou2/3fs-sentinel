package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/observability"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

type report struct {
	shape
	SSDs, Targets, Iterations, AffectedChains, MetricSeries int
	GoVersion, OS, Arch, ResultHash                         string
	CPUs, StartGoroutines, EndGoroutines                    int
	CaptureP95MS, SimulationP95MS, ElapsedSeconds           float64
	ArtifactBytes, MaxRSSBytes                              int64
	HeapStartBytes, HeapEndBytes, GCPauseNS                 uint64
	Collections                                             uint32
}

func main() {
	if err := execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func execute() (err error) {
	iterations := flag.Int("iterations", 3, "minimum sample count (1 to 1000)")
	soak := flag.Duration("soak", 0, "minimum wall duration (up to 24h)")
	rss := flag.Int64("max-rss-bytes", 0, "optional process RSS gate, bytes (zero disables)")
	growth := flag.Int("max-goroutine-growth", -1, "allowed end minus start goroutines (-1 disables)")
	flag.Parse()
	if *rss < 0 || *growth < -1 {
		return fmt.Errorf("invalid soak budgets")
	}
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	root, err := os.MkdirTemp("", "3fsrf-scale-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(root)) }()
	result, err := run(ctx, root, shape{128, 100000, 5000}, *iterations, *soak)
	if err != nil {
		return err
	}
	return errors.Join(json.NewEncoder(os.Stdout).Encode(result), result.check(*rss, *growth))
}

func (r report) check(rss int64, growth int) error {
	if rss > 0 && r.MaxRSSBytes > rss {
		return fmt.Errorf("peak RSS budget exceeded")
	}
	if growth >= 0 && r.EndGoroutines-r.StartGoroutines > growth {
		return fmt.Errorf("goroutine growth exceeded")
	}
	if r.Iterations >= 20 && (r.CaptureP95MS > 60000 || r.SimulationP95MS > 15000) {
		return fmt.Errorf("synthetic P95 exceeds MVP budget")
	}
	return nil
}

func run(ctx context.Context, root string, d shape, iterations int, soak time.Duration) (report, error) {
	if d.Nodes < 3 || d.Nodes > 128 || d.Chains < 1 || d.Chains > 100000 || d.Workloads < 0 || d.Workloads > 5000 || iterations < 1 || iterations > 1000 || soak < 0 || soak > 24*time.Hour {
		return report{}, fmt.Errorf("invalid scale, iteration count or soak duration")
	}
	start := time.Now()
	r := report{shape: d, SSDs: d.Nodes * disksPerNode, Targets: d.Nodes * targetsPerNode, OS: runtime.GOOS, Arch: runtime.GOARCH, GoVersion: runtime.Version(), CPUs: runtime.GOMAXPROCS(0), StartGoroutines: runtime.NumGoroutine()}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	metrics := observability.NewMetrics()
	var capture, simulate []time.Duration
	lastReport := start
	for r.Iterations < iterations || time.Since(start) < soak {
		if r.Iterations >= 100000 {
			return report{}, fmt.Errorf("soak exceeded 100000 sample budget")
		}
		step, cancel := context.WithTimeout(ctx, 3*time.Minute)
		buildTime, simulationTime, err := r.sample(step, root, metrics)
		cancel()
		if err != nil {
			return report{}, fmt.Errorf("sample %d: %w", r.Iterations+1, err)
		}
		capture = append(capture, buildTime)
		simulate = append(simulate, simulationTime)
		r.Iterations++
		if time.Since(lastReport) >= time.Minute {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			if err := json.NewEncoder(os.Stderr).Encode(map[string]any{"iterations": r.Iterations, "elapsedSeconds": time.Since(start).Seconds(), "heapBytes": stats.HeapAlloc, "goroutines": runtime.NumGoroutine(), "metricSeries": r.MetricSeries, "resultHash": r.ResultHash}); err != nil {
				return report{}, err
			}
			lastReport = time.Now()
		}
	}
	r.ElapsedSeconds = time.Since(start).Seconds()
	runtime.GC()
	runtime.ReadMemStats(&after)
	r.Collections = after.NumGC - before.NumGC
	r.GCPauseNS = after.PauseTotalNs - before.PauseTotalNs
	r.HeapStartBytes, r.HeapEndBytes = before.HeapAlloc, after.HeapAlloc
	r.EndGoroutines = runtime.NumGoroutine()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return report{}, err
	}
	r.MaxRSSBytes = usage.Maxrss
	if runtime.GOOS == "linux" {
		r.MaxRSSBytes *= 1024
	}
	p95 := func(s []time.Duration) float64 {
		slices.Sort(s)
		return float64(s[(len(s)*95-1)/100]) / float64(time.Millisecond)
	}
	r.CaptureP95MS, r.SimulationP95MS = p95(capture), p95(simulate)
	return r, nil
}

func (r *report) sample(ctx context.Context, root string, metrics *observability.Metrics) (time.Duration, time.Duration, error) {
	builder := snapshot.Builder{Providers: []provider.Provider{r.shape}, MaxConcurrent: 1, Now: epoch}
	start := time.Now()
	s, err := builder.Build(ctx, "synthetic")
	if err != nil {
		return 0, 0, err
	}
	dir := filepath.Join(root, "snapshot")
	manifest, err := artifact.WriteSnapshot(dir, s)
	if err != nil {
		return 0, 0, err
	}
	capture := time.Since(start)
	var disk int64
	for _, section := range manifest.Sections {
		disk += section.Bytes
	}
	r.ArtifactBytes = max(r.ArtifactBytes, disk)
	restored, m, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
	if err != nil {
		return 0, 0, err
	}
	if m.ContentHash != manifest.ContentHash || !restored.Quality.Complete {
		return 0, 0, fmt.Errorf("artifact changed or incomplete")
	}
	if err := os.RemoveAll(dir); err != nil {
		return 0, 0, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return 0, 0, err
	}
	if len(entries) != 0 {
		return 0, 0, fmt.Errorf("unexpected temporary files")
	}
	p := model.DefaultPolicy(restored.ClusterID)
	hash, err := model.CanonicalHash(p)
	if err != nil {
		return 0, 0, err
	}
	in := model.SimulationInput{Policy: p, PolicyHash: hash, SnapshotHash: m.ContentHash, ChainConfigVersion: restored.ConfigVersion, SimulatorVersion: simulator.Version, Actions: []model.Action{{Type: model.FailNode, ResourceID: "0"}}}
	start = time.Now()
	result, err := (simulator.Simulator{}).Simulate(ctx, restored, in)
	if err != nil {
		return 0, 0, err
	}
	simulation := time.Since(start)
	if result.FeasibleByModel || result.Candidate.Blast == nil || len(result.Candidate.Redirection.Models) != 2 {
		return 0, 0, fmt.Errorf("node failure missing role guardrail or projections")
	}
	for _, scenario := range result.Candidate.Redirection.Models {
		if len(scenario.Loads) == 0 {
			return 0, 0, fmt.Errorf("missing simulated load")
		}
		for _, load := range scenario.Loads {
			if !load.Utilization.Known {
				return 0, 0, fmt.Errorf("unknown simulated load")
			}
		}
	}
	r.AffectedChains = len(result.Candidate.Blast.AffectedChainIDs)
	digest, err := model.CanonicalHash(result)
	if err != nil {
		return 0, 0, err
	}
	metrics.ObserveSnapshot(restored, &result.Candidate)
	families, err := metrics.Registry.Gather()
	if err != nil {
		return 0, 0, err
	}
	series := 0
	for _, family := range families {
		series += len(family.Metric)
	}
	if r.Iterations > 0 && (digest != r.ResultHash || series != r.MetricSeries) {
		return 0, 0, fmt.Errorf("replay or metric cardinality drift")
	}
	r.ResultHash, r.MetricSeries = digest, series
	return capture, simulation, ctx.Err()
}
