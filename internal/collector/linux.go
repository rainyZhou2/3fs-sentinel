package collector

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

type nodeConfig struct {
	Node    telemetry.NodeMapping `json:"placement"`
	Devices []deviceConfig        `json:"devices"`
}
type deviceConfig struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Identity  string `json:"identitySHA256"`
	DiskIndex *int64 `json:"diskIndex,omitempty"`
	Port      uint8  `json:"port,omitempty"`
}

type nodeReport struct {
	Version  string                `json:"version"`
	Cluster  string                `json:"clusterId"`
	Observed time.Time             `json:"observedAt"`
	Node     telemetry.NodeMapping `json:"placement"`
	Devices  []observedDevice      `json:"devices"`
}
type observedDevice struct {
	telemetry.Device
	DiskIndex *int64 `json:"diskIndex,omitempty"`
}

type counters struct {
	healthy                        bool
	ingress, egress, receiveErrors uint64
}
type sampler struct {
	root, cluster string
	node          nodeConfig
	maxAge        time.Duration
	last          time.Time
	previous      map[string]counters
}

func (s *sampler) read(ctx context.Context, now time.Time) (nodeReport, error) {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return nodeReport{}, fmt.Errorf("sysfs root: %w", err)
	}
	defer root.Close()
	next := make(map[string]counters, len(s.node.Devices))
	result := nodeReport{Version: "node-v1", Cluster: s.cluster, Node: s.node.Node, Observed: now.UTC()}
	for _, d := range s.node.Devices {
		if err := ctx.Err(); err != nil {
			return nodeReport{}, err
		}
		c, err := d.read(root)
		if err != nil {
			return nodeReport{}, fmt.Errorf("%s: %w", d.ID, err)
		}
		next[d.ID] = c
		dev := telemetry.Device{ID: d.ID, Kind: d.Kind, Healthy: &c.healthy}
		dt := now.Sub(s.last)
		if prev, ok := s.previous[d.ID]; ok && dt > 0 && dt <= s.maxAge {
			// The block ABI counts 512-byte sectors. IB PMA data counters use four-byte units.
			unit := 512.
			if d.Kind == "RDMA" {
				unit = 4
				if c.receiveErrors >= prev.receiveErrors {
					rate := float64(c.receiveErrors-prev.receiveErrors) / dt.Seconds()
					dev.Errors = &rate
				}
			}
			if c.ingress >= prev.ingress && c.egress >= prev.egress {
				rate := (float64(c.ingress-prev.ingress) + float64(c.egress-prev.egress)) * unit / dt.Seconds()
				dev.Throughput = &rate
			}
		}
		result.Devices = append(result.Devices, observedDevice{dev, d.DiskIndex})
	}
	s.previous, s.last = next, now
	return result, nil
}

func attribute(root *os.Root, path string) (string, error) {
	f, err := root.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 || len(data) == 0 {
		return "", fmt.Errorf("invalid sysfs attribute %s", path)
	}
	return strings.TrimSpace(string(data)), nil
}

func (d deviceConfig) read(root *os.Root) (counters, error) {
	prefix := "block/" + d.Name + "/"
	identity := prefix + "wwid"
	if d.Kind == "RDMA" {
		prefix = "class/infiniband/" + d.Name + "/"
		identity = prefix + "node_guid"
		prefix += fmt.Sprintf("ports/%d/", d.Port)
	}
	check := func() error {
		id, err := attribute(root, identity)
		if err != nil {
			return err
		}
		if id == "" || fmt.Sprintf("%x", sha256.Sum256([]byte(id))) != d.Identity {
			return errors.New("device identity mismatch")
		}
		return nil
	}
	if err := check(); err != nil {
		return counters{}, err
	}
	read := func(name string) (string, error) { return attribute(root, prefix+name) }
	var c counters
	var err error
	if d.Kind == "NVMe" {
		c, err = nvme(read)
	} else {
		c, err = rdma(read)
	}
	if err != nil {
		return counters{}, err
	}
	return c, check()
}

func nvme(read func(string) (string, error)) (counters, error) {
	state, err := read("device/state")
	if err != nil {
		return counters{}, err
	}
	switch state {
	case "live", "new", "resetting", "connecting", "deleting", "deleting (no IO)", "dead":
	default:
		return counters{}, errors.New("unknown NVMe state")
	}
	ro, err := read("ro")
	if err != nil {
		return counters{}, err
	}
	if ro != "0" && ro != "1" {
		return counters{}, errors.New("unknown block read-only state")
	}
	stats, err := read("stat")
	if err != nil {
		return counters{}, err
	}
	fields := strings.Fields(stats)
	if len(fields) != 11 && len(fields) != 15 && len(fields) != 17 {
		return counters{}, errors.New("unsupported block stat layout")
	}
	var values [17]uint64
	for i, field := range fields {
		values[i], err = strconv.ParseUint(field, 10, 64)
		if err != nil {
			return counters{}, errors.New("invalid block statistic")
		}
	}
	return counters{healthy: state == "live" && ro == "0", ingress: values[2], egress: values[6]}, nil
}

func rdma(read func(string) (string, error)) (counters, error) {
	state, err := read("state")
	if err != nil {
		return counters{}, err
	}
	switch state {
	case "1: DOWN", "2: INIT", "3: ARMED", "4: ACTIVE", "5: ACTIVE_DEFER":
	default:
		return counters{}, errors.New("unknown RDMA port state")
	}
	c := counters{healthy: state == "4: ACTIVE"}
	for _, field := range []struct {
		name  string
		value *uint64
	}{{"port_rcv_data", &c.ingress}, {"port_xmit_data", &c.egress}, {"port_rcv_errors", &c.receiveErrors}} {
		raw, err := read("counters/" + field.name)
		if err != nil {
			return counters{}, err
		}
		value, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return counters{}, fmt.Errorf("invalid RDMA counter %s", field.name)
		}
		*field.value = value
	}
	return c, nil
}
