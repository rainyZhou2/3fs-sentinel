package admin

import (
	"context"
	"fmt"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

type fixture struct {
	capture int
	change  string
}

func (f *fixture) Close() error { return nil }
func (f *fixture) Capabilities(context.Context, string) (*v1.CapabilitiesResponse, error) {
	f.capture++
	return &v1.CapabilitiesResponse{ChainVersionCapture: true, Release: "e23f2af"}, nil
}
func (f *fixture) Stream(_ context.Context, name string, q *v1.QueryRequest) (io.ReadCloser, error) {
	if q.Table != nil {
		name = "by-table"
	}
	data, err := os.ReadFile("testdata/" + name + ".txt")
	if err != nil {
		return nil, err
	}
	s := string(data)
	switch f.change {
	case "tags", "tags-drift":
		if name == "list-nodes" {
			s = strings.Replace(s, "[]    ", "[x]   ", 1)
			if f.change == "tags-drift" && f.capture == 2 {
				s = strings.Replace(s, "[x]", "[z]", 1)
			}
		}
	case "disk-moved":
		if name == "list-targets" && f.capture == 2 {
			s = strings.Replace(s, "0          12", "1          12", 1)
		}
	case "dirty":
		if f.capture == 2 {
			s = strings.ReplaceAll(s, "17(UPTODATE)", "17(DIRTY)   ")
		}
	case "disconnect":
		if f.capture == 2 {
			s = strings.ReplaceAll(s, "HEARTBEAT_CONNECTED", "DISCONNECTED       ")
		}
	case "version":
		if f.capture == 2 {
			s = strings.ReplaceAll(s, "17(UPTODATE)", "18(UPTODATE)")
		}
	case "interrupted":
		if f.capture == 2 {
			return nil, fmt.Errorf("stream dropped")
		}
	case "replicas":
		if name == "list-chain-tables" {
			s = strings.Replace(s, "2             fixture", "3             fixture", 1)
		}
	case "preference":
		if name == "by-table" {
			s = strings.Replace(s, "[101,102]", "[102,101]", 1)
		}
	case "count":
		if name == "list-chain-tables" {
			s = strings.Replace(s, "1    ", "2    ", 1)
		}
	case "mismatch":
		if name == "by-table" {
			s = strings.Replace(s, "102(SERVING", "103(SERVING", 1)
		}
	case "state":
		if f.capture == 2 {
			s = strings.ReplaceAll(s, "SERVING", "OFFLINE")
		}
	}
	return io.NopCloser(strings.NewReader(s)), nil
}
func TestCapture(t *testing.T) {
	for _, mode := range []string{"", "disk-moved", "tags-drift", "dirty", "disconnect", "version", "interrupted", "mismatch", "count", "replicas", "preference", "state"} {
		t.Run("capture-"+mode, func(t *testing.T) {
			f := &fixture{change: mode}
			p := Provider{Endpoints: []Endpoint{{}}, Dial: func(context.Context, Endpoint) (Client, error) { return f, nil }}
			a, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "unit"})
			if mode == "replicas" || mode == "preference" || mode == "mismatch" || mode == "count" {
				if err == nil && a.Complete {
					t.Fatal("accepted inconsistent table")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if a.Complete != (mode == "") || a.Capabilities.ConfigVersion != "17" || len(a.Chains) != 1 || strings.Join(a.Chains[0].OrderedTargetIDs, ",") != "101,102" || a.ChainTables[0].ChainIDs[0] != "9" {
				t.Fatalf("unexpected capture %+v", a)
			}
		})
	}
}

func TestEndpointDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stop, _ := ctx.Deadline()
	p := Provider{Endpoints: []Endpoint{{Address: "dead"}, {Address: "available"}}, Dial: func(ctx context.Context, e Endpoint) (Client, error) {
		if e.Address == "dead" {
			if deadline, ok := ctx.Deadline(); !ok || !deadline.Before(stop.Add(-time.Second)) {
				t.Error("first endpoint may exhaust capture deadline")
			}
			return nil, fmt.Errorf("unavailable")
		}
		return &fixture{}, nil
	}}
	if _, err := p.Collect(ctx, model.CollectInput{ClusterID: "lab"}); err != nil {
		t.Fatal(err)
	}
}

func TestPlacementBoundaryRedaction(t *testing.T) {
	f := &fixture{change: "tags"}
	p := Provider{Endpoints: []Endpoint{{}}, Dial: func(context.Context, Endpoint) (Client, error) { return f, nil }}
	a, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "unit"})
	if err != nil || !a.Complete || len(a.Nodes) != 2 {
		t.Fatal(err)
	}
	if len(a.Nodes[0].Tags) != 0 || a.Nodes[0].Hostname != "" || a.Nodes[0].TagSetHash == a.Nodes[1].TagSetHash {
		t.Fatal("tag boundaries erased or raw tags exposed")
	}
}
