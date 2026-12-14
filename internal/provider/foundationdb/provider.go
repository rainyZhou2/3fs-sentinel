package foundationdb

import (
	"bytes"
	"context"

	"fmt"
	"os/exec"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Provider struct {
	Binary, ClusterFile string
	Timeout             time.Duration
}

func (p Provider) Name() string { return "foundationdb" }
func (p Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{SupportedRPCs: []string{"status-json"}}, nil
}
func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	if p.Binary == "" || p.ClusterFile == "" {
		return model.Fragment{}, fmt.Errorf("fdbcli binary and cluster file are required")
	}
	if p.Timeout <= 0 {
		p.Timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, p.Timeout)
	defer cancel()
	command := exec.CommandContext(ctx, p.Binary, "--exec", "status json", "-C", p.ClusterFile)
	stdout := &cappedBuffer{limit: 16 * 1024 * 1024}
	stderr := &cappedBuffer{limit: 64 * 1024}
	command.Stdout, command.Stderr = stdout, stderr
	err := command.Run()
	if ctx.Err() != nil {
		return model.Fragment{}, fmt.Errorf("fdbcli status cancelled or timed out: %w", ctx.Err())
	}
	if stdout.overflow {
		return model.Fragment{}, fmt.Errorf("fdbcli status exceeds 16 MiB")
	}
	if err != nil {
		return model.Fragment{}, fmt.Errorf("fdbcli status failed without exposing stderr: %w", err)
	}
	return parseStatus(stdout.Bytes(), time.Now().UTC())
}

type cappedBuffer struct {
	buffer   bytes.Buffer
	limit    int
	overflow bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - b.buffer.Len()
	if len(p) > remaining {
		b.overflow = true
		return 0, fmt.Errorf("command output limit exceeded")
	}
	return b.buffer.Write(p)
}

func (b *cappedBuffer) Bytes() []byte { return b.buffer.Bytes() }
