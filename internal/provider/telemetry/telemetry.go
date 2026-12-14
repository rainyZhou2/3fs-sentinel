package telemetry

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/aiworkload"
	strict "sigs.k8s.io/json"
)

type Provider struct {
	endpoint  string
	tlsConfig *tls.Config
}

func New(endpoint string, ca, cert, key []byte) (Provider, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return Provider{}, fmt.Errorf("telemetry requires a fixed HTTPS endpoint")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return Provider{}, fmt.Errorf("telemetry CA invalid")
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return Provider{}, fmt.Errorf("telemetry client identity invalid")
	}
	return Provider{endpoint, &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{pair}}}, nil
}
func (Provider) Name() string { return "telemetry" }
func (Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{SupportedRPCs: []string{"telemetry-v1"}}, nil
}
func (p Provider) Collect(ctx context.Context, in model.CollectInput) (model.Fragment, error) {
	transport := &http.Transport{TLSClientConfig: p.tlsConfig, DisableKeepAlives: true, MaxResponseHeaderBytes: 16384}
	c := http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.endpoint, nil)
	if err != nil {
		return model.Fragment{}, fmt.Errorf("invalid telemetry request")
	}
	resp, err := c.Do(req)
	if err != nil {
		return model.Fragment{}, fmt.Errorf("telemetry unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return model.Fragment{}, fmt.Errorf("telemetry response status %d", resp.StatusCode)
	}
	return decodeWithClock(resp.Body, in.ClusterID, time.Now)
}

type Device struct {
	ID          string     `json:"id"`
	NodeID      string     `json:"nodeId,omitempty"`
	Observed    *time.Time `json:"observedAt,omitempty"`
	Kind        string     `json:"kind"`
	Healthy     *bool      `json:"healthy"`
	Latency     *float64   `json:"latencyP99Ms,omitempty"`
	Wear        *float64   `json:"wearPercent,omitempty"`
	Retransmits *float64   `json:"retransmitsPerSecond,omitempty"`
	Throughput  *float64   `json:"bytesPerSecond,omitempty"`
	Errors      *float64   `json:"errorsPerSecond,omitempty"`
	Congestion  *float64   `json:"congestionRatio,omitempty"`
}
type NodeMapping struct {
	ID            string `json:"id"`
	Rack          string `json:"rack"`
	NetworkDomain string `json:"networkDomain"`
}
type TargetMapping struct {
	ID     string `json:"id"`
	NodeID string `json:"nodeId"`
	Device string `json:"physicalDevice"`
}

type ReadProbe struct {
	Observed time.Time `json:"observedAt"`
	Healthy  *bool     `json:"healthy"`
	Mode     string    `json:"mode"`
}

type NodeGap struct {
	ID       string    `json:"nodeId"`
	Observed time.Time `json:"observedAt"`
	Reason   string    `json:"reason"`
}

type Report struct {
	ReadProbe           *ReadProbe             `json:"readProbe,omitempty"`
	TopologyFingerprint string                 `json:"topologyFingerprint,omitempty"`
	Progress            []Progress             `json:"recoveryProgress,omitempty"`
	Budgets             []PathBudget           `json:"recoveryPaths,omitempty"`
	Nodes               []NodeMapping          `json:"nodes,omitempty"`
	NodeGaps            []NodeGap              `json:"nodeGaps,omitempty"`
	Targets             []TargetMapping        `json:"targets,omitempty"`
	Domains             []model.FailureDomain  `json:"failureDomains,omitempty"`
	Version             string                 `json:"version"`
	Cluster             string                 `json:"clusterId"`
	Observed            time.Time              `json:"observedAt"`
	Devices             []Device               `json:"devices"`
	DataPathHealthy     *bool                  `json:"dataPathHealthy,omitempty"`
	Metrics             []model.TargetMetrics  `json:"metrics,omitempty"`
	Tasks               []model.RecoveryTask   `json:"recoveries,omitempty"`
	Workloads           []model.WorkloadRecord `json:"workloads,omitempty"`
}

func decode(r io.Reader, cluster string, now time.Time) (model.Fragment, error) {
	return decodeWithClock(r, cluster, func() time.Time { return now })
}

func decodeWithClock(r io.Reader, cluster string, clock func() time.Time) (model.Fragment, error) {
	var v Report
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || len(data) > limit {
		return model.Fragment{}, fmt.Errorf("invalid telemetry size")
	}
	issues, err := strict.UnmarshalStrict(data, &v)
	now := clock().UTC()
	if err != nil || len(issues) > 0 || v.Cluster != cluster || v.Version != "v1" || v.Observed.IsZero() || v.Observed.After(now) || len(v.Nodes)+len(v.Targets)+len(v.Devices)+len(v.Workloads)+len(v.Metrics)+len(v.Tasks)+len(v.Progress) == 0 {
		return model.Fragment{}, fmt.Errorf("invalid telemetry report")
	}
	if v.TopologyFingerprint != "" && !model.ValidTopologyFingerprint(v.TopologyFingerprint) {
		return model.Fragment{}, fmt.Errorf("invalid telemetry topology fingerprint")
	}
	if err := aiworkload.Validate(v.Workloads); err != nil {
		return model.Fragment{}, err
	}
	q := model.DataQuality{Source: "telemetry", ObservedAt: v.Observed, Complete: true, Confidence: "MetricEstimated", RawReference: v.TopologyFingerprint}
	f := model.Fragment{Source: q.Source, Capabilities: model.CapabilitySet{TopologyFingerprint: v.TopologyFingerprint}, Complete: true, ObservedAt: v.Observed, Workloads: v.Workloads, Recoveries: v.Tasks, Metrics: v.Metrics}
	nodes, targets := map[string]bool{}, map[string]bool{}
	for _, n := range v.Nodes {
		if n.ID == "" || nodes[n.ID] || n.Rack == "" && n.NetworkDomain == "" {
			return model.Fragment{}, fmt.Errorf("invalid node mapping")
		}
		nodes[n.ID] = true
		f.Nodes = append(f.Nodes, model.ServiceNode{ID: n.ID, Rack: n.Rack, NetworkDomain: n.NetworkDomain, Quality: q})
	}
	gaps := make(map[string]bool, len(v.NodeGaps))
	if len(v.NodeGaps) > 0 && (len(v.NodeGaps)+len(v.Nodes) > 256 || v.TopologyFingerprint == "") {
		return model.Fragment{}, fmt.Errorf("invalid partial node inventory")
	}
	for _, g := range v.NodeGaps {
		if !validID(g.ID) || nodes[g.ID] || gaps[g.ID] || g.Observed.IsZero() || g.Observed.After(now) ||
			g.Reason != model.NodeUnreachable && g.Reason != model.NodeTimeout {
			return model.Fragment{}, fmt.Errorf("invalid missing node observation")
		}
		gaps[g.ID] = true
		f.Complete = false
		f.Missing = append(f.Missing, model.MissingData{Source: f.Source, Resource: g.ID, Field: "nodeReport", ObservedAt: g.Observed, Reason: g.Reason})
		if g.Observed.Before(f.ObservedAt) {
			f.ObservedAt = g.Observed
		}
	}
	for _, t := range v.Targets {
		if t.ID == "" || t.NodeID == "" || targets[t.ID] || t.Device == "" || gaps[t.NodeID] {
			return model.Fragment{}, fmt.Errorf("invalid target mapping")
		}
		targets[t.ID] = true
		f.Targets = append(f.Targets, model.Target{ID: t.ID, NodeID: t.NodeID, PhysicalDevice: t.Device, Quality: q})
	}
	for _, domain := range v.Domains {
		if err := domain.ValidateGroup(); err != nil {
			return model.Fragment{}, err
		}
	}
	f.FailureDomains = v.Domains
	if err := v.discover(&f); err != nil {
		return model.Fragment{}, err
	}
	path := model.PathHealth{Path: "DataPath", State: "Unknown", Quality: q, ObservedAt: v.Observed}
	if v.DataPathHealthy != nil {
		path.State = "Healthy"
		if !*v.DataPathHealthy {
			path.State = "Degraded"
		}
	}
	if len(gaps) > 0 {
		path.Quality.Complete = false
		if path.State == "Healthy" {
			path.State = "Unknown"
		}
	}
	f.Paths = append(f.Paths, path)
	if p := v.ReadProbe; p != nil {
		if p.Healthy == nil || p.Observed.IsZero() || p.Observed.After(now) || p.Mode != "direct" && p.Mode != "buffered" {
			return model.Fragment{}, fmt.Errorf("invalid read probe")
		}
		state := "Healthy"
		if !*p.Healthy {
			state = "Degraded"
			f.Paths[0].State = state
		}
		if p.Observed.Before(f.ObservedAt) {
			f.ObservedAt = p.Observed
		}
		if p.Observed.Before(f.Paths[0].ObservedAt) {
			f.Paths[0].ObservedAt = p.Observed
			f.Paths[0].Quality.ObservedAt = p.Observed
		}
		probeQuality := q
		probeQuality.ObservedAt = p.Observed
		f.Paths = append(f.Paths, model.PathHealth{Path: "ReadProbe", State: state, ObservedAt: p.Observed, Quality: probeQuality, Detail: fmt.Sprintf(`{"mode":"%s"}`, p.Mode)})
	}
	seen := map[string]bool{}
	for _, d := range v.Devices {
		id := d.Kind + "/" + d.ID
		if d.NodeID != "" && !nodes[d.NodeID] {
			return model.Fragment{}, fmt.Errorf("unknown device node")
		}
		deviceQuality := q
		if d.Observed != nil {
			if d.Observed.IsZero() || d.Observed.After(now) {
				return model.Fragment{}, fmt.Errorf("invalid device observation time")
			}
			deviceQuality.ObservedAt = *d.Observed
			if d.Observed.Before(f.ObservedAt) {
				f.ObservedAt = *d.Observed
			}
			if d.Observed.Before(f.Paths[0].ObservedAt) {
				f.Paths[0].ObservedAt = *d.Observed
				f.Paths[0].Quality.ObservedAt = *d.Observed
			}
		}
		if d.ID == "" || len(d.ID) > 128 || strings.ContainsAny(d.ID, "/\n\r") || seen[id] || d.Healthy == nil || d.Kind != "NVMe" && d.Kind != "RDMA" {
			return model.Fragment{}, fmt.Errorf("invalid device observation")
		}
		seen[id] = true
		for _, value := range []*float64{d.Latency, d.Wear, d.Retransmits, d.Errors, d.Congestion, d.Throughput} {
			if value != nil && *value < 0 {
				return model.Fragment{}, fmt.Errorf("negative device observation")
			}
		}
		if d.Congestion != nil && *d.Congestion > 1 {
			return model.Fragment{}, fmt.Errorf("invalid congestion ratio")
		}
		detail, err := json.Marshal(d)
		if err != nil {
			return model.Fragment{}, err
		}
		state := "Healthy"
		if !*d.Healthy {
			state = "Degraded"
			f.Paths[0].State = state
		}
		f.Paths = append(f.Paths, model.PathHealth{Path: id, State: state, Detail: string(detail), Quality: deviceQuality, ObservedAt: deviceQuality.ObservedAt})
	}
	if err := f.BindMetricObservations(v.Observed); err != nil {
		return model.Fragment{}, err
	}
	for _, m := range f.Metrics {
		if expiry := m.Quality.StaleAfter; !expiry.IsZero() && !now.Before(expiry) {
			return model.Fragment{}, fmt.Errorf("expired telemetry measurement")
		}
	}
	for _, w := range f.Workloads {
		if w.WindowEnd.After(v.Observed) {
			return model.Fragment{}, fmt.Errorf("future workload observation")
		}
	}
	return f, nil
}

// Encode checks collector output against the same wire limits and evidence
// rules that will apply on ingest.
func (v Report) Encode(now time.Time) ([]byte, model.Fragment, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, model.Fragment{}, err
	}
	f, err := decode(bytes.NewReader(data), v.Cluster, now)
	if err != nil {
		return nil, model.Fragment{}, err
	}
	return data, f, nil
}
