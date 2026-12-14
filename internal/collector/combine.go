package collector

import (
	"errors"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	strict "sigs.k8s.io/json"
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

type publication struct {
	data         []byte
	missingNodes int
	oldest       time.Time
	syncing      int
	counters     *syncGauge
	probe        *telemetry.ReadProbe
	probeErr     error
	expires      time.Time
	windowEnd    time.Time
	windowUntil  time.Time
}

type observations struct {
	file        []byte
	gaps        []telemetry.NodeGap
	remote      *recoveryFeed
	probe       *telemetry.ReadProbe
	probeErr    error
	expires     time.Time
	windowEnd   time.Time
	windowUntil time.Time
}

type recoveryFeed struct {
	rawHash         string
	DataPathHealthy *bool                  `json:"dataPathHealthy,omitempty"`
	Version         string                 `json:"version"`
	Cluster         string                 `json:"clusterId"`
	Observed        time.Time              `json:"observedAt"`
	Progress        []telemetry.Progress   `json:"recoveryProgress"`
	Budgets         []telemetry.PathBudget `json:"recoveryPaths,omitempty"`
	Metrics         []model.TargetMetrics  `json:"metrics,omitempty"`
}

func fresh(at, now time.Time, age time.Duration) bool {
	return !at.IsZero() && !at.After(now) && now.Sub(at) < age
}
func decode(data []byte, v any) error {
	if problems, err := strict.UnmarshalStrict(data, v); err != nil || len(problems) > 0 {
		return errors.New("invalid schema or duplicate fields")
	}
	return nil
}
func validNode(n telemetry.NodeMapping) bool {
	return identifier.MatchString(n.ID) && (n.Rack != "" || n.NetworkDomain != "") &&
		(n.Rack == "" || identifier.MatchString(n.Rack)) && (n.NetworkDomain == "" || identifier.MatchString(n.NetworkDomain))
}

func (n nodeReport) disks() (map[int64]string, error) {
	if !validNode(n.Node) || len(n.Devices) == 0 || len(n.Devices) > 128 {
		return nil, errors.New("invalid node inventory")
	}
	disks := map[int64]string{}
	for _, d := range n.Devices {
		if !identifier.MatchString(d.ID) || d.Healthy == nil || d.Wear != nil || d.Congestion != nil || d.Latency != nil || d.Retransmits != nil {
			return nil, errors.New("invalid device fields")
		}
		switch d.Kind {
		case "NVMe":
			if d.Errors != nil || d.DiskIndex == nil || *d.DiskIndex < 0 || *d.DiskIndex > math.MaxUint32 || disks[*d.DiskIndex] != "" {
				return nil, errors.New("invalid disk mapping")
			}
			disks[*d.DiskIndex] = d.ID
		case "RDMA":
			if d.DiskIndex != nil {
				return nil, errors.New("RDMA cannot map to a disk")
			}
		default:
			return nil, errors.New("invalid device type")
		}
	}
	return disks, nil
}

func (h *progressHistory) combine(cluster string, a model.Fragment, nodes []nodeReport, in observations, now time.Time, maxAge time.Duration) (publication, error) {
	if !a.Complete || a.Capabilities.TopologyFingerprint == "" || !fresh(a.ObservedAt, now, maxAge) {
		return publication{}, errors.New("incomplete or stale gateway capture")
	}
	result := publication{oldest: a.ObservedAt, probe: in.probe, probeErr: in.probeErr, expires: in.expires, windowEnd: in.windowEnd, windowUntil: in.windowUntil}
	v := telemetry.Report{Version: "v1", Cluster: cluster, TopologyFingerprint: a.Capabilities.TopologyFingerprint}
	storage := map[string]bool{}
	for _, n := range a.Nodes {
		if strings.EqualFold(n.Role, "storage") {
			storage[n.ID] = true
		}
	}
	for _, gap := range in.gaps {
		if !storage[gap.ID] || !fresh(gap.Observed, now, maxAge) {
			return publication{}, errors.New("unexpected or stale node gap")
		}
		if gap.Observed.Before(result.oldest) {
			result.oldest = gap.Observed
		}
	}
	v.NodeGaps, result.missingNodes = in.gaps, len(in.gaps)
	mapping := map[string]map[int64]string{}
	for _, n := range nodes {
		id := n.Node.ID
		if n.Version != "node-v1" || n.Cluster != cluster || !storage[id] || mapping[id] != nil || !fresh(n.Observed, now, maxAge) {
			return publication{}, errors.New("unexpected or stale node report")
		}
		if n.Observed.Before(result.oldest) {
			result.oldest = n.Observed
		}
		disks, err := n.disks()
		if err != nil {
			return publication{}, err
		}
		mapping[id] = disks
		v.Nodes = append(v.Nodes, n.Node)
		for _, d := range n.Devices {
			if d.NodeID != "" && d.NodeID != n.Node.ID {
				return publication{}, errors.New("inconsistent device node")
			}
			d.NodeID = n.Node.ID
			if d.Observed != nil && !d.Observed.Equal(n.Observed) {
				return publication{}, errors.New("inconsistent device observation time")
			}
			d.Observed = &n.Observed
			v.Devices = append(v.Devices, d.Device)
		}
	}
	targets := make(map[string]model.Target, len(a.Targets))
	for _, t := range a.Targets {
		if _, ok := targets[t.ID]; ok || !identifier.MatchString(t.ID) {
			return publication{}, errors.New("invalid admin target")
		}
		targets[t.ID] = t
		if t.State == model.Syncing {
			result.syncing++
		}
		disks := mapping[t.NodeID]
		if len(disks) == 0 {
			continue
		}
		if t.DiskIndex == nil || disks[*t.DiskIndex] == "" {
			return publication{}, errors.New("missing disk mapping on monitored node")
		}
		if len(v.Targets) >= 100000 {
			return publication{}, errors.New("target inventory limit")
		}
		v.Targets = append(v.Targets, telemetry.TargetMapping{ID: t.ID, NodeID: t.NodeID, Device: disks[*t.DiskIndex]})
	}
	v.Observed = result.oldest
	feed := in.remote
	if len(in.file) > 0 {
		if feed != nil {
			return publication{}, errors.New("ambiguous recovery sources")
		}
		feed = new(recoveryFeed)
		if err := decode(in.file, feed); err != nil {
			return publication{}, err
		}
	}
	if feed != nil {
		if feed.Version != "v1" || feed.Cluster != cluster || !fresh(feed.Observed, now, maxAge) || feed.Progress == nil {
			return publication{}, errors.New("invalid or stale recovery source")
		}
		// v1 binds recovery evidence to observedAt. Never replace this with the poll time.
		v.Observed, v.Progress, v.Budgets, v.Metrics = feed.Observed, feed.Progress, feed.Budgets, feed.Metrics
		v.DataPathHealthy = feed.DataPathHealthy
		if feed.Observed.Before(result.oldest) {
			result.oldest = feed.Observed
		}
		for _, b := range feed.Budgets {
			if b.End.Before(result.oldest) {
				result.oldest = b.End
			}
			for _, id := range b.Targets {
				if _, ok := targets[id]; !ok {
					return publication{}, errors.New("unknown recovery endpoint")
				}
			}
		}
		for _, m := range feed.Metrics {
			if _, ok := targets[m.TargetID]; !ok {
				return publication{}, errors.New("unknown recovery metric target")
			}
			if m.WindowEnd.Before(result.oldest) {
				result.oldest = m.WindowEnd
			}
		}
		if !fresh(result.oldest, now, maxAge) {
			return publication{}, errors.New("stale recovery measurement window")
		}
	}
	if p := in.probe; p != nil {
		if !fresh(p.Observed, now, maxAge) || p.Healthy == nil {
			return publication{}, errors.New("missing or stale read probe")
		}
		if p.Observed.Before(result.oldest) {
			result.oldest = p.Observed
		}
		// A successful buffered read can be satisfied entirely from cache.
		if p.Mode == "direct" || !*p.Healthy {
			healthy := *p.Healthy && (v.DataPathHealthy == nil || *v.DataPathHealthy)
			v.DataPathHealthy = &healthy
		}
		v.ReadProbe = p
	}
	if v.DataPathHealthy != nil {
		healthy := *v.DataPathHealthy
		for _, device := range v.Devices {
			healthy = healthy && *device.Healthy
		}
		v.DataPathHealthy = &healthy
	}
	if result.missingNodes > 0 && v.DataPathHealthy != nil && *v.DataPathHealthy {
		v.DataPathHealthy = nil
	}
	data, f, err := v.Encode(now)
	if err != nil {
		return publication{}, errors.New("report rejected by telemetry v1")
	}
	if len(f.Recoveries) > 0 {
		chains := make(map[string]model.Chain, len(a.Chains))
		for _, c := range a.Chains {
			chains[c.ID] = c
		}
		for _, task := range f.Recoveries {
			e := task.Evidence
			if e == nil || !e.Matches(chains[e.ChainID], targets[task.SourceTargetID], targets[task.DestinationTargetID]) {
				return publication{}, errors.New("sync does not match 3FS routing")
			}
		}
	}
	if feed != nil {
		if err := h.accept(*feed); err != nil {
			return publication{}, err
		}
	}
	result.data = data
	return result, nil
}

// A single poll loop owns the previous validated read. This guards against
// reordering during a process lifetime without persisting host telemetry.
type progressHistory struct {
	observed time.Time
	digest   string
	active   map[string]telemetry.Progress
}

func (h *progressHistory) accept(feed recoveryFeed) error {
	digest := feed.rawHash
	if digest == "" {
		var err error
		digest, err = model.CanonicalHash(feed)
		if err != nil {
			return err
		}
	}
	if feed.Observed.Before(h.observed) || feed.Observed.Equal(h.observed) && digest != h.digest {
		return errors.New("out-of-order or conflicting recovery report")
	}
	next := make(map[string]telemetry.Progress, len(feed.Progress))
	for _, p := range feed.Progress {
		if old, ok := h.active[p.ID]; ok {
			if old.Source != p.Source || old.Destination != p.Destination || old.ChainID != p.ChainID || old.ChainVersion != p.ChainVersion ||
				old.Completed != nil && p.Completed != nil && *p.Completed < *old.Completed {
				return errors.New("recovery identity or progress regression")
			}
			if p.Completed == nil {
				p.Completed = old.Completed
			}
		}
		next[p.ID] = p
	}
	h.observed, h.digest, h.active = feed.Observed, digest, next
	return nil
}
