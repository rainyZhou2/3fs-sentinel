// Command ha observes two fixed controller endpoints. It never induces a failure.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func main() {
	var o options
	flag.StringVar(&o.Endpoints[0], "a", "", "HTTPS origin for replica slot 1")
	flag.StringVar(&o.Endpoints[1], "b", "", "HTTPS origin for replica slot 2")
	flag.StringVar(&o.Cluster, "cluster", "", "StorageCluster.spec.clusterID")
	flag.StringVar(&o.TokenFile, "token-file", "", "protected Bearer token file")
	flag.StringVar(&o.CAFile, "ca-file", "", "optional PEM trust roots instead of system roots")
	flag.StringVar(&o.ServerName, "server-name", "", "optional shared TLS DNS identity for direct replica access")
	flag.DurationVar(&o.Limits.Duration, "duration", 0, "required observation window, up to 24h")
	flag.DurationVar(&o.Limits.Interval, "interval", 10*time.Second, "time between poll starts")
	flag.DurationVar(&o.Limits.Timeout, "timeout", 5*time.Second, "maximum time for a pair of replica polls")
	flag.DurationVar(&o.Limits.MaxGap, "max-gap", 20*time.Second, "maximum gap between completed poll rounds")
	flag.DurationVar(&o.Limits.MaxAge, "max-age", 3*time.Minute, "maximum age since snapshot observation")
	flag.DurationVar(&o.Limits.Recovery, "recovery", 3*time.Minute, "longest allowed interval between healthy pairs during disruption")
	flag.DurationVar(&o.Limits.MaxImpaired, "max-impaired", 5*time.Minute, "total allowance for intervals touching impaired rounds")
	flag.BoolVar(&o.Limits.RequireFailover, "require-failover", false, "require a leader transition followed by a new converged snapshot")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := o.run(ctx, os.Stdout)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type record struct {
	Schema     string     `json:"schema"`
	Run        string     `json:"run"`
	Kind       string     `json:"kind"`
	At         time.Time  `json:"at"`
	ClusterID  string     `json:"clusterSha256,omitempty"`
	Endpoints  *[2]string `json:"replicaSha256,omitempty"`
	State      monitor    `json:"state"`
	Samples    *[2]sample `json:"samples,omitempty"`
	Error      string     `json:"error,omitempty"`
	Passed     bool       `json:"passed"`
	Covered24h bool       `json:"covered24h"`
}

func fingerprint(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func (o options) run(parent context.Context, out io.Writer) error {
	client, err := o.client()
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	cfg := o.Limits
	ctx, cancel := context.WithTimeout(parent, cfg.Duration+2*cfg.Interval+cfg.MaxGap)
	defer cancel()
	event := record{
		Schema: "controller-http/v1", Run: rand.Text(), Kind: "start", At: time.Now().UTC(),
		ClusterID: fingerprint(o.Cluster), Endpoints: &[2]string{
			fingerprint(canonicalEndpoint(o.Endpoints[0])), fingerprint(canonicalEndpoint(o.Endpoints[1])),
		}, State: monitor{Limits: cfg},
	}
	encoder := json.NewEncoder(out)
	if err := encoder.Encode(event); err != nil {
		return err
	}
	event.ClusterID, event.Endpoints, event.Kind = "", nil, "sample"
	for ctx.Err() == nil {
		token, tokenErr := readToken(o.TokenFile)
		if tokenErr != nil {
			err = tokenErr
			break
		}
		started := time.Now()
		step, stop := context.WithTimeout(ctx, cfg.Timeout)
		var pair [2]sample
		var wg sync.WaitGroup
		for i, address := range o.Endpoints {
			wg.Go(func() {
				p := o.poll(step, client, address, token)
				if p.Status == "ok" && p.Peer == "" {
					p.Status, p.Fatal = "unknown_replica_address", true
				}
				pair[i] = p
			})
		}
		wg.Wait()
		stop()
		at := time.Now()
		event.At, event.Samples = at.UTC(), &pair
		err = event.State.observe(at, pair)
		if err != nil {
			event.Error = err.Error()
		}
		if writeErr := encoder.Encode(event); writeErr != nil {
			return writeErr
		}
		if err != nil || event.State.Elapsed >= cfg.Duration && event.State.Polls >= 3 {
			break
		}
		tick := time.NewTimer(time.Until(started.Add(cfg.Interval)))
		select {
		case <-ctx.Done():
			tick.Stop()
		case <-tick.C:
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = event.State.finish()
	}
	event.Kind, event.At, event.Samples = "summary", time.Now().UTC(), nil
	if err != nil {
		event.Error = err.Error()
	} else {
		event.Passed = true
		event.Covered24h = event.State.covered24h()
	}
	return errors.Join(err, encoder.Encode(event))
}
