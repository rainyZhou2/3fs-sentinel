package telemetry

import (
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
	return decode(resp.Body, in.ClusterID, time.Now().UTC())
}

type device struct {
	ID          string   `json:"id"`
	Kind        string   `json:"kind"`
	Healthy     *bool    `json:"healthy"`
	Latency     *float64 `json:"latencyP99Ms,omitempty"`
	Wear        *float64 `json:"wearPercent,omitempty"`
	Retransmits *float64 `json:"retransmitsPerSecond,omitempty"`
	Throughput  *float64 `json:"bytesPerSecond,omitempty"`
	Errors      *float64 `json:"errorsPerSecond,omitempty"`
	Congestion  *float64 `json:"congestionRatio,omitempty"`
}
type nodeMapping struct {
	ID            string `json:"id"`
	Rack          string `json:"rack"`
	NetworkDomain string `json:"networkDomain"`
}
type targetMapping struct {
	ID     string `json:"id"`
	NodeID string `json:"nodeId"`
	Device string `json:"physicalDevice"`
}
type report struct {
	Nodes           []nodeMapping          `json:"nodes,omitempty"`
	Targets         []targetMapping        `json:"targets,omitempty"`
	Domains         []model.FailureDomain  `json:"failureDomains,omitempty"`
	Version         string                 `json:"version"`
	Cluster         string                 `json:"clusterId"`
	Observed        time.Time              `json:"observedAt"`
	Devices         []device               `json:"devices"`
	DataPathHealthy *bool                  `json:"dataPathHealthy,omitempty"`
	Metrics         []model.TargetMetrics  `json:"metrics,omitempty"`
	Tasks           []model.RecoveryTask   `json:"recoveries,omitempty"`
	Workloads       []model.WorkloadRecord `json:"workloads,omitempty"`
}

func decode(r io.Reader, cluster string, now time.Time) (model.Fragment, error) {
	var v report
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || len(data) > limit {
		return model.Fragment{}, fmt.Errorf("invalid telemetry size")
	}
	issues, err := strict.UnmarshalStrict(data, &v)
	if err != nil || len(issues) > 0 || v.Cluster != cluster || v.Version != "v1" || v.Observed.IsZero() || v.Observed.After(now) || len(v.Nodes)+len(v.Targets)+len(v.Devices)+len(v.Workloads)+len(v.Metrics)+len(v.Tasks) == 0 {
		return model.Fragment{}, fmt.Errorf("invalid telemetry report")
	}
	if err := aiworkload.Validate(v.Workloads); err != nil {
		return model.Fragment{}, err
	}
	q := model.DataQuality{Source: "telemetry", ObservedAt: v.Observed, Complete: true, Confidence: "MetricEstimated"}
	f := model.Fragment{Source: q.Source, Complete: true, ObservedAt: v.Observed, Workloads: v.Workloads, Recoveries: v.Tasks, Metrics: v.Metrics}
	nodes, targets := map[string]bool{}, map[string]bool{}
	for _, n := range v.Nodes {
		if n.ID == "" || nodes[n.ID] || n.Rack == "" && n.NetworkDomain == "" {
			return model.Fragment{}, fmt.Errorf("invalid node mapping")
		}
		nodes[n.ID] = true
		f.Nodes = append(f.Nodes, model.ServiceNode{ID: n.ID, Rack: n.Rack, NetworkDomain: n.NetworkDomain, Quality: q})
	}
	for _, t := range v.Targets {
		if t.ID == "" || t.NodeID == "" || targets[t.ID] || t.Device == "" {
			return model.Fragment{}, fmt.Errorf("invalid target mapping")
		}
		targets[t.ID] = true
		f.Targets = append(f.Targets, model.Target{ID: t.ID, NodeID: t.NodeID, PhysicalDevice: t.Device, Quality: q})
	}
	f.FailureDomains = v.Domains
	if err := model.ValidateRecoveryTasks(f.Recoveries); err != nil {
		return model.Fragment{}, err
	}
	path := model.PathHealth{Path: "DataPath", State: "Unknown", Quality: q, ObservedAt: v.Observed}
	if v.DataPathHealthy != nil {
		path.State = "Healthy"
		if !*v.DataPathHealthy {
			path.State = "Degraded"
		}
	}
	f.Paths = append(f.Paths, path)
	seen := map[string]bool{}
	for _, d := range v.Devices {
		id := d.Kind + "/" + d.ID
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
		f.Paths = append(f.Paths, model.PathHealth{Path: id, State: state, Detail: string(detail), Quality: q, ObservedAt: v.Observed})
	}
	for i := range f.Metrics {
		m := &f.Metrics[i]
		if err := m.Validate(); err != nil {
			return model.Fragment{}, err
		}
		if m.WindowEnd.After(v.Observed) || m.Aggregation == "" || m.SchemaVersion == "" || m.ReadBPS == nil && m.WriteBPS == nil && m.BackgroundRead == nil && m.BackgroundWrite == nil && m.SafeReadBPS == nil && m.SafeWriteBPS == nil {
			return model.Fragment{}, fmt.Errorf("invalid telemetry metric window")
		}
		m.Quality = q
		m.Quality.ObservedAt = m.WindowEnd
		if m.WindowEnd.Before(f.ObservedAt) {
			f.ObservedAt = m.WindowEnd
		}
	}
	for _, w := range f.Workloads {
		if w.WindowEnd.After(v.Observed) {
			return model.Fragment{}, fmt.Errorf("future workload observation")
		}
	}
	return f, nil
}
