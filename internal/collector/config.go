package collector

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type config struct {
	Version   string           `json:"version"`
	Cluster   string           `json:"clusterId"`
	Listen    string           `json:"listen"`
	TLS       tlsFiles         `json:"serverTLS"`
	ClientCN  string           `json:"allowedClientCN"`
	Interval  int              `json:"intervalSeconds"`
	Timeout   int              `json:"timeoutSeconds"`
	MaxAge    int              `json:"maxAgeSeconds"`
	Node      *nodeConfig      `json:"node,omitempty"`
	Aggregate *aggregateConfig `json:"aggregate,omitempty"`
	Meter     *meterConfig     `json:"meter,omitempty"`
}
type tlsFiles struct {
	CA   string `json:"caFile"`
	Cert string `json:"certFile"`
	Key  string `json:"keyFile"`
}
type aggregateConfig struct {
	Gateways     []gateway         `json:"gateways"`
	TLS          tlsFiles          `json:"nodeTLS"`
	Nodes        []endpoint        `json:"nodes"`
	RecoveryFile string            `json:"recoveryFile,omitempty"`
	Recovery     *recoveryEndpoint `json:"recoveryEndpoint,omitempty"`
	Probe        *probeConfig      `json:"dataPathProbe,omitempty"`
	Counters     *syncCounters     `json:"syncCounters,omitempty"`
}
type gateway struct {
	Address    string   `json:"address"`
	ServerName string   `json:"serverName"`
	TLS        tlsFiles `json:"tls"`
}
type endpoint struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

func absolute(path string) bool {
	return len(path) <= 4096 && filepath.IsAbs(path) && filepath.Clean(path) == path && !strings.ContainsAny(path, "\r\n\x00")
}
func (t tlsFiles) valid() bool {
	return absolute(t.CA) && absolute(t.Cert) && absolute(t.Key) && t.Cert != t.Key
}
func address(v string) bool {
	host, port, err := net.SplitHostPort(v)
	value, portErr := strconv.ParseUint(port, 10, 16)
	return err == nil && portErr == nil && value > 0 && identifier.MatchString(host) && net.JoinHostPort(host, port) == v
}

func (c config) validate() error {
	addr, err := netip.ParseAddrPort(c.Listen)
	if err != nil || addr.Addr().Unmap().IsUnspecified() || addr.Port() == 0 || c.Version != "v1" || !identifier.MatchString(c.Cluster) || !c.TLS.valid() || !identifier.MatchString(c.ClientCN) {
		return errors.New("invalid collector version, listener or identity")
	}
	if c.Interval < 1 || c.Interval > 3600 || c.Timeout < 1 || c.Timeout > 300 || c.MaxAge <= c.Interval+c.Timeout || c.MaxAge > 7200 {
		return errors.New("invalid polling or freshness limits")
	}
	if c.Meter != nil {
		if c.Node != nil || c.Aggregate != nil {
			return errors.New("select one collector role")
		}
		return c.Meter.validate()
	}
	if (c.Node == nil) == (c.Aggregate == nil) {
		return errors.New("select one collector role")
	}
	if c.Node != nil {
		return c.Node.validate()
	}
	a := c.Aggregate
	if len(a.Nodes) == 0 || len(a.Nodes) > 256 || len(a.Gateways) == 0 || len(a.Gateways) > 8 || !a.TLS.valid() || a.RecoveryFile != "" && !absolute(a.RecoveryFile) {
		return errors.New("invalid aggregate inputs")
	}
	if p := a.Counters; p != nil && (!p.TLS.valid() || !address(p.Address) || !identifier.MatchString(p.User) || !absolute(p.PasswordFile)) {
		return errors.New("invalid sync counters endpoint")
	}
	if a.Probe != nil {
		if err := a.Probe.validate(time.Duration(c.Timeout) * time.Second); err != nil {
			return err
		}
		if a.Probe.File == a.RecoveryFile {
			return errors.New("read probe and measurement feed must be distinct")
		}
	}
	if a.Recovery != nil {
		if a.RecoveryFile != "" {
			return errors.New("recovery file and recovery endpoint are mutually exclusive")
		}
		if err := a.Recovery.validate(); err != nil {
			return err
		}
	}
	for _, g := range a.Gateways {
		if !address(g.Address) || !identifier.MatchString(g.ServerName) || !g.TLS.valid() {
			return errors.New("invalid gateway endpoint")
		}
	}
	ids, hosts := map[string]bool{}, map[string]bool{}
	for _, n := range a.Nodes {
		if !identifier.MatchString(n.ID) || !address(n.Address) || ids[n.ID] || hosts[n.Address] {
			return errors.New("invalid or duplicate node endpoint")
		}
		ids[n.ID], hosts[n.Address] = true, true
	}
	return nil
}

func (n nodeConfig) validate() error {
	if !validNode(n.Node) || len(n.Devices) == 0 || len(n.Devices) > 128 {
		return errors.New("invalid node placement or device count")
	}
	disks := map[int64]bool{}
	ids, identities, names := map[string]bool{}, map[string]bool{}, map[string]bool{}
	nvmeName := regexp.MustCompile(`^nvme[0-9]+n[0-9]+$`)
	digest := regexp.MustCompile(`^[a-f0-9]{64}$`)
	for _, d := range n.Devices {
		identity := fmt.Sprintf("%s/%d", d.Identity, d.Port)
		name := fmt.Sprintf("%s/%d", d.Name, d.Port)
		if !identifier.MatchString(d.ID) || ids[d.ID] || !digest.MatchString(d.Identity) || identities[identity] || names[name] || !identifier.MatchString(d.Name) {
			return errors.New("invalid or duplicate device identity")
		}
		ids[d.ID], identities[identity], names[name] = true, true, true
		switch d.Kind {
		case "NVMe":
			if !nvmeName.MatchString(d.Name) || d.DiskIndex == nil || *d.DiskIndex < 0 || *d.DiskIndex > math.MaxUint32 || disks[*d.DiskIndex] || d.Port != 0 {
				return errors.New("invalid NVMe mapping")
			}
			disks[*d.DiskIndex] = true
		case "RDMA":
			if d.Port == 0 || d.DiskIndex != nil {
				return errors.New("invalid RDMA mapping")
			}
		default:
			return errors.New("unsupported device kind")
		}
	}
	return nil
}

func readFile(path string, limit int64, private bool) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > limit || st.Mode().Perm()&0022 != 0 || private && st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("unsafe input permissions, size or file type")
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(data) == 0 || int64(len(data)) > limit {
		return nil, errors.New("invalid input file")
	}
	return data, nil
}

func (t tlsFiles) load(server bool) (*tls.Config, error) {
	ca, err := readFile(t.CA, 1<<20, false)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid trust bundle")
	}
	cert, err := readFile(t.Cert, 1<<20, false)
	if err != nil {
		return nil, err
	}
	key, err := readFile(t.Key, 1<<20, true)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, errors.New("invalid TLS identity")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}
	if server {
		cfg.ClientCAs = roots
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		cfg.RootCAs = roots
	}
	return cfg, nil
}
