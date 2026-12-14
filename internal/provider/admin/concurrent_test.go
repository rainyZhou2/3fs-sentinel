package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type concurrentFixture struct {
	fixture
	active, calls atomic.Int32
	both          chan struct{}
	mode          string
}

func (f *concurrentFixture) Stream(ctx context.Context, name string, q *gatewayv1.QueryRequest) (io.ReadCloser, error) {
	if name == "list-chain-tables" {
		var b strings.Builder
		b.WriteString("ChainTableId  ChainTableVersion  ChainCount  ReplicaCount  Desc\n")
		for i := 1; i <= 4; i++ {
			id := i
			if f.mode == "duplicate" {
				id = 1
			}
			fmt.Fprintf(&b, "%-14d3                  1           2             fixture\n", id)
		}
		return io.NopCloser(strings.NewReader(b.String())), nil
	}
	if q.Table == nil {
		return f.fixture.Stream(ctx, name, q)
	}
	n := f.active.Add(1)
	defer f.active.Add(-1)
	call := f.calls.Add(1)
	if n > 2 {
		return nil, fmt.Errorf("worker bound exceeded")
	}
	if f.mode != "duplicate" && call <= 2 {
		if call == 2 {
			close(f.both)
		}
		select {
		case <-f.both:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if f.mode == "failure" {
			if call == 2 {
				return nil, fmt.Errorf("invalid member")
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	r, err := f.fixture.Stream(ctx, name, q)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(strings.NewReader(strings.Replace(string(data), "7           3", q.Table.TableId+"           3", 1))), nil
}

func TestTableWorkers(t *testing.T) {
	for _, mode := range []string{"parallel", "failure", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			f := &concurrentFixture{mode: mode, both: make(chan struct{})}
			p := Provider{Endpoints: []Endpoint{{}}, Timeout: time.Second, Dial: func(context.Context, Endpoint) (Client, error) { return f, nil }}
			frag, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "lab"})
			if f.active.Load() != 0 {
				t.Fatal("query survived Collect")
			}
			switch mode {
			case "failure":
				if err == nil || !strings.Contains(err.Error(), "invalid member") || f.calls.Load() != 2 {
					t.Fatalf("failed to cancel other workers: %v, queries %d", err, f.calls.Load())
				}
			case "duplicate":
				if err == nil || f.calls.Load() != 0 {
					t.Fatalf("queried duplicate selector: %v", err)
				}
			default:
				if err != nil || !frag.Complete || len(frag.ChainTables) != 4 || f.calls.Load() != 8 {
					t.Fatalf("incomplete capture: %v, queries %d", err, f.calls.Load())
				}
				for i, table := range frag.ChainTables {
					if table.ID != fmt.Sprint(i+1) || len(table.ChainIDs) != 1 || table.ChainIDs[0] != "9" {
						t.Fatalf("wrong membership at %d", i)
					}
				}
			}
		})
	}
}

func TestOneCaptureDeadline(t *testing.T) {
	var first time.Time
	p := Provider{Endpoints: []Endpoint{{}}, Timeout: time.Minute, Dial: func(ctx context.Context, _ Endpoint) (Client, error) {
		next, _ := ctx.Deadline()
		if first.IsZero() {
			first = next
		} else if next.After(first) {
			t.Error("second round reset the deadline")
		}
		return &fixture{}, nil
	}}
	if _, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "lab"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	i := 0
	p.Dial = func(ctx context.Context, _ Endpoint) (Client, error) {
		i++
		if i == 2 {
			cancel()
			return nil, ctx.Err()
		}
		return &fixture{}, nil
	}
	if _, err := p.Collect(ctx, model.CollectInput{ClusterID: "lab"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
}
