package foundationdb

import (
	"encoding/json"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"time"
)

type probes struct {
	Read   *float64 `json:"read_seconds,omitempty"`
	Start  *float64 `json:"transaction_start_seconds,omitempty"`
	Commit *float64 `json:"commit_seconds,omitempty"`
}
type status struct {
	Client struct {
		Database struct {
			Available *bool `json:"available"`
			Healthy   *bool `json:"healthy"`
		} `json:"database_status"`
	} `json:"client"`
	Cluster struct {
		Available *bool  `json:"database_available"`
		Degraded  *int   `json:"degraded_processes"`
		Latency   probes `json:"latency_probe"`
		Processes map[string]struct {
			Version string `json:"version"`
		} `json:"processes"`
		Clients struct {
			Versions []struct {
				Version string `json:"client_version"`
			} `json:"supported_versions"`
		} `json:"clients"`
	} `json:"cluster"`
}

func parseStatus(data []byte, observed time.Time) (model.Fragment, error) {
	var s status
	if err := json.Unmarshal(data, &s); err != nil {
		return model.Fragment{}, fmt.Errorf("invalid fdbcli status JSON: %w", err)
	}
	db, cl := s.Client.Database, s.Cluster
	details := struct {
		Latency  probes          `json:"latency"`
		Degraded *int            `json:"degradedProcesses,omitempty"`
		Servers  map[string]int  `json:"processesByVersion"`
		Clients  map[string]bool `json:"clientVersions"`
	}{cl.Latency, cl.Degraded, map[string]int{}, map[string]bool{}}
	for _, p := range cl.Processes {
		if p.Version != "" {
			details.Servers[p.Version]++
		}
	}
	for _, v := range cl.Clients.Versions {
		if v.Version != "" {
			details.Clients[v.Version] = true
		}
	}
	for _, v := range []*float64{cl.Latency.Read, cl.Latency.Start, cl.Latency.Commit} {
		if v != nil && *v < 0 {
			return model.Fragment{}, fmt.Errorf("invalid probe latency")
		}
	}
	if len(details.Servers)+len(details.Clients) > 128 || cl.Degraded != nil && *cl.Degraded < 0 {
		return model.Fragment{}, fmt.Errorf("invalid FDB status counts")
	}
	detail, err := json.Marshal(details)
	if err != nil || len(detail) > 16384 {
		return model.Fragment{}, fmt.Errorf("invalid status summary")
	}
	state := "Unknown"
	if db.Available != nil && *db.Available && db.Healthy != nil && *db.Healthy {
		state = "Healthy"
	}
	if cl.Available != nil && !*cl.Available || db.Available != nil && !*db.Available || db.Healthy != nil && !*db.Healthy || cl.Degraded != nil && *cl.Degraded > 0 {
		state = "Degraded"
	}
	complete := state != "Unknown"
	q := model.DataQuality{Source: "foundationdb/status-json", ObservedAt: observed, Complete: complete, Confidence: "ClusterConfirmed"}
	return model.Fragment{Source: "foundationdb", ObservedAt: observed, Complete: complete, Paths: []model.PathHealth{{Path: "MetadataPath", State: state, ObservedAt: observed, Quality: q, Detail: string(detail)}}}, nil
}
