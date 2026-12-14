package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	gatewayclient "github.com/3fsrf/3fs-reliability-fabric/internal/gateway/client"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser/chains"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser/chaintables"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser/nodes"
	"github.com/3fsrf/3fs-reliability-fabric/internal/parser/targets"
)

type Endpoint struct{ Address, CAFile, CertFile, KeyFile, ServerName string }

// Stream may be called concurrently for distinct table selectors.
type Client interface {
	Capabilities(context.Context, string) (*gatewayv1.CapabilitiesResponse, error)
	Stream(context.Context, string, *gatewayv1.QueryRequest) (io.ReadCloser, error)
	Close() error
}
type Provider struct {
	ClusterID string
	Endpoints []Endpoint
	Timeout   time.Duration
	Dial      func(context.Context, Endpoint) (Client, error)
}

func (p Provider) Name() string { return "admin" }

func (p Provider) Capabilities(ctx context.Context) (model.CapabilitySet, error) {
	fragment, err := p.collectOnce(ctx, model.CollectInput{ClusterID: p.ClusterID}, false)
	return fragment.Capabilities, err
}

func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	ctx, cancel := context.WithTimeout(ctx, p.captureTimeout())
	defer cancel()
	first, err := p.collectOnce(ctx, input, true)
	if err != nil {
		return model.Fragment{}, err
	}
	second, err := p.collectOnce(ctx, input, true)
	if ctx.Err() != nil {
		return model.Fragment{}, ctx.Err()
	}
	if err != nil {
		first.Complete = false
		first.Missing = append(first.Missing, model.MissingData{Source: "admin", Resource: input.ClusterID, Field: "configChangedDuringCapture", Reason: "could not verify second capture"})
		return first, nil
	}
	if !second.Complete || first.Capabilities.ConfigVersion != second.Capabilities.ConfigVersion || first.Capabilities.TopologyFingerprint != second.Capabilities.TopologyFingerprint {
		first.Complete = false
		first.Missing = append(first.Missing, model.MissingData{Source: "admin", Resource: input.ClusterID, Field: "configChangedDuringCapture", Reason: "topology fingerprint changed between captures"})
	}
	return first, nil
}

func (p Provider) captureTimeout() time.Duration {
	if p.Timeout <= 0 {
		return 5 * time.Minute
	}
	return p.Timeout
}

func (p Provider) collectOnce(ctx context.Context, input model.CollectInput, full bool) (model.Fragment, error) {
	if len(p.Endpoints) == 0 || len(p.Endpoints) > 8 || input.ClusterID == "" || p.ClusterID != "" && input.ClusterID != p.ClusterID {
		return model.Fragment{}, fmt.Errorf("invalid gateway count or cluster selector")
	}
	if p.Dial == nil {
		p.Dial = func(ctx context.Context, endpoint Endpoint) (Client, error) {
			return gatewayclient.Dial(ctx, endpoint.Address, endpoint.CAFile, endpoint.CertFile, endpoint.KeyFile, endpoint.ServerName)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, p.captureTimeout())
	defer cancel()
	deadline, _ := ctx.Deadline()
	var lastErr error
	for i, endpoint := range p.Endpoints {
		if err := ctx.Err(); err != nil {
			return model.Fragment{}, err
		}
		// Leave time for failover without making a healthy round impossible
		// solely because additional standby endpoints were configured.
		budget := time.Until(deadline)
		if i+1 < len(p.Endpoints) {
			budget /= 2
		}
		attempt, finish := context.WithTimeout(ctx, budget)
		client, err := p.Dial(attempt, endpoint)
		if err == nil {
			var fragment model.Fragment
			fragment, err = p.capture(attempt, client, input.ClusterID, full)
			err = errors.Join(err, attempt.Err(), client.Close())
			if err == nil {
				finish()
				return fragment, nil
			}
		}
		finish()
		lastErr = err
	}
	return model.Fragment{}, fmt.Errorf("all admin gateways failed: %w", lastErr)
}

func (p Provider) capture(ctx context.Context, client Client, cluster string, full bool) (model.Fragment, error) {
	observed := time.Now().UTC()
	capabilities, err := client.Capabilities(ctx, cluster)
	if err != nil {
		return model.Fragment{}, err
	}
	fragment := model.Fragment{Source: "admin", ObservedAt: observed, Complete: true, Capabilities: model.CapabilitySet{Release: capabilities.Release, SupportedRPCs: capabilities.SupportedRpcs, ChunkLevelVerified: false, ChainVersionCapture: capabilities.ChainVersionCapture}}
	if !full {
		return fragment, nil
	}
	if err := p.nodes(ctx, client, cluster, observed, &fragment); err != nil {
		return fragment, err
	}
	if err := p.targets(ctx, client, cluster, observed, &fragment); err != nil {
		return fragment, err
	}
	if err := p.tablesAndChains(ctx, client, cluster, observed, &fragment); err != nil {
		return fragment, err
	}
	fragment.Capabilities.TopologyFingerprint = fingerprint(fragment)
	version := capabilities.ConfigVersion
	consistent := capabilities.ChainVersionCapture && len(fragment.Chains) > 0 && len(fragment.ChainTables) > 0
	for _, node := range fragment.Nodes {
		if !strings.EqualFold(node.Role, "storage") {
			continue
		}
		if !node.Quality.Complete || node.ConfigVersion == "" || version != "" && node.ConfigVersion != version {
			consistent = false
		}
		if version == "" {
			version = node.ConfigVersion
		}
	}
	if _, err := model.CanonicalVersion(version); err != nil || !consistent {
		fragment.Complete = false
		fragment.Missing = append(fragment.Missing, model.MissingData{Source: "admin", Field: "configChangedDuringCapture", Resource: cluster, Reason: "no consistent configuration version"})
	} else {
		fragment.Capabilities.ConfigVersion = version
	}
	fragment.Paths = []model.PathHealth{{Path: "ManagementPath", State: "Healthy", ObservedAt: observed, Quality: quality(observed)}, {Path: "DataPath", State: "Unknown", ObservedAt: observed, Quality: quality(observed)}, {Path: "MetadataPath", State: "Unknown", ObservedAt: observed, Quality: quality(observed)}}
	return fragment, nil
}

func (p Provider) nodes(ctx context.Context, client Client, cluster string, observed time.Time, fragment *model.Fragment) error {
	reader, err := client.Stream(ctx, "list-nodes", &gatewayv1.QueryRequest{ClusterId: cluster, FormatVersion: serverFormat})
	if err != nil {
		return err
	}
	defer reader.Close()
	return nodes.Parser{ObservedAt: observed}.Parse(ctx, reader, func(node model.ServiceNode) error {
		node.Hostname = ""
		sort.Strings(node.Tags)
		digest, err := model.CanonicalHash(struct {
			Cluster string
			Tags    []string
		}{cluster, node.Tags})
		if err != nil {
			return err
		}
		node.TagSetHash = digest
		node.Tags = nil
		fragment.Nodes = append(fragment.Nodes, node)
		return nil
	})
}
func (p Provider) targets(ctx context.Context, client Client, cluster string, observed time.Time, fragment *model.Fragment) error {
	reader, err := client.Stream(ctx, "list-targets", &gatewayv1.QueryRequest{ClusterId: cluster, FormatVersion: serverFormat})
	if err != nil {
		return err
	}
	defer reader.Close()
	return targets.Parser{ObservedAt: observed}.Parse(ctx, reader, func(target model.Target) error { fragment.Targets = append(fragment.Targets, target); return nil })
}
func (p Provider) tablesAndChains(ctx context.Context, client Client, cluster string, observed time.Time, fragment *model.Fragment) error {
	reader, err := client.Stream(ctx, "list-chain-tables", &gatewayv1.QueryRequest{ClusterId: cluster, FormatVersion: serverFormat})
	if err != nil {
		return err
	}
	var counts [][]int
	seen := make(map[[2]string]bool)
	if err := (chaintables.Parser{ObservedAt: observed}).Parse(ctx, reader, func(table model.ChainTable, replicas []int) error {
		key := [2]string{table.ID, table.Version}
		if seen[key] {
			return fmt.Errorf("duplicate chain table selector")
		}
		seen[key] = true
		counts = append(counts, replicas)
		fragment.ChainTables = append(fragment.ChainTables, table)
		return nil
	}); err != nil {
		reader.Close()
		return err
	}
	reader.Close()
	reader, err = client.Stream(ctx, "list-chains", &gatewayv1.QueryRequest{ClusterId: cluster, FormatVersion: serverFormat})
	if err != nil {
		return err
	}
	targets := make(map[string]model.Target, len(fragment.Targets))
	for _, t := range fragment.Targets {
		targets[t.ID] = t
	}
	known := map[string]model.Chain{}
	validateRow := func(row chains.Row) error {
		for _, t := range row.Targets {
			other, ok := targets[t.ID]
			if !ok || !strings.EqualFold(other.RawPublicState, t.RawPublicState) || !strings.EqualFold(other.RawLocalState, t.RawLocalState) {
				return fmt.Errorf("inconsistent target state in chain %s", row.Chain.ID)
			}
		}
		return nil
	}
	if err := (chains.Parser{ObservedAt: observed}).Parse(ctx, reader, func(row chains.Row) error {
		if err := validateRow(row); err != nil {
			return err
		}
		if _, duplicate := known[row.Chain.ID]; duplicate || row.TableID != "" {
			return fmt.Errorf("invalid global chain inventory")
		}
		known[row.Chain.ID] = row.Chain
		fragment.Chains = append(fragment.Chains, row.Chain)
		return nil
	}); err != nil {
		reader.Close()
		return err
	}
	reader.Close()
	return queryTables(ctx, len(fragment.ChainTables), func(ctx context.Context, i int) error {
		table := &fragment.ChainTables[i]
		reader, err := client.Stream(ctx, "list-chains", &gatewayv1.QueryRequest{ClusterId: cluster, FormatVersion: serverFormat, Table: &gatewayv1.ChainTableSelector{TableId: table.ID, Version: table.Version}})
		if err != nil {
			return err
		}
		distinct := map[int]bool{}
		members := make(map[string]bool)
		err = (chains.Parser{ObservedAt: observed}).Parse(ctx, reader, func(row chains.Row) error {
			if row.TableID != table.ID || row.TableVersion != table.Version {
				return fmt.Errorf("chain table response identity mismatch")
			}
			if err := validateRow(row); err != nil {
				return err
			}
			if members[row.Chain.ID] || len(table.ChainIDs) >= table.ExpectedChains {
				return fmt.Errorf("duplicate or excess chain table member")
			}
			members[row.Chain.ID] = true
			master, ok := known[row.Chain.ID]
			distinct[len(row.Chain.OrderedTargetIDs)] = true
			if !ok || !slices.Equal(master.PreferredTargetIDs, row.Chain.PreferredTargetIDs) || master.Version != row.Chain.Version || !slices.Equal(master.OrderedTargetIDs, row.Chain.OrderedTargetIDs) {
				return fmt.Errorf("chain table references an inconsistent chain")
			}
			table.ChainIDs = append(table.ChainIDs, row.Chain.ID)
			return nil
		})
		err = errors.Join(err, reader.Close())
		if err != nil {
			return err
		}
		for _, n := range counts[i] {
			if !distinct[n] {
				return fmt.Errorf("chain table replica count mismatch")
			}
		}
		if len(counts[i]) != len(distinct) || len(table.ChainIDs) != table.ExpectedChains {
			return fmt.Errorf("chain table membership count mismatch")
		}
		return nil
	})
}

// The inventories are immutable here. Only the owner of an index writes its
// member list, preserving both table order and each table's routing order.
func queryTables(ctx context.Context, count int, query func(context.Context, int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	var next atomic.Int64
	for range min(count, 2) {
		wg.Go(func() {
			for ctx.Err() == nil {
				index := int(next.Add(1) - 1)
				if index >= count {
					return
				}
				if err := query(ctx, index); err != nil {
					cancel(fmt.Errorf("chain table at index %d: %w", index, err))
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

func fingerprint(fragment model.Fragment) string {
	type versioned struct {
		Release string
		Targets []string
		Nodes   []string
		Chains  []string
		Tables  []string
	}
	value := versioned{Release: fragment.Capabilities.Release}
	for _, t := range fragment.Targets {
		disk := "N/A"
		if t.DiskIndex != nil {
			disk = strconv.FormatInt(*t.DiskIndex, 10)
		}
		value.Targets = append(value.Targets, t.ID+"@"+t.NodeID+"@"+disk+"@"+t.RawPublicState+"@"+t.RawLocalState)
	}
	sort.Strings(value.Targets)
	for _, node := range fragment.Nodes {
		value.Nodes = append(value.Nodes, node.ID+"@"+node.Role+"@"+node.Status+"@"+node.ConfigVersion+"@"+node.ReleaseVersion+"@"+node.TagSetHash)
	}
	for _, chain := range fragment.Chains {
		value.Chains = append(value.Chains, chain.ID+"@"+chain.Version+"@"+strings.Join(chain.OrderedTargetIDs, ",")+"@"+strings.Join(chain.PreferredTargetIDs, ","))
	}
	for _, table := range fragment.ChainTables {
		value.Tables = append(value.Tables, table.ID+"@"+table.Version+"@"+strings.Join(table.ChainIDs, ","))
	}
	sort.Strings(value.Nodes)
	sort.Strings(value.Chains)
	sort.Strings(value.Tables)
	hash, _ := model.CanonicalHash(value)
	return hash
}
func quality(observed time.Time) model.DataQuality {
	return model.DataQuality{Source: "admin", ObservedAt: observed, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
}

const serverFormat = parser.FormatVersion
