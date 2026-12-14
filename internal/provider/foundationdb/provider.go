package foundationdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Provider struct {
	Binary, ClusterFile string
	Timeout             time.Duration
}

func (p Provider) Name() string { return "foundationdb" }
func (p Provider) Capabilities(ctx context.Context) (model.CapabilitySet, error) {
	if err := ctx.Err(); err != nil {
		return model.CapabilitySet{}, err
	}
	if err := CheckBinary(p.Binary); err != nil {
		return model.CapabilitySet{}, err
	}
	return model.CapabilitySet{SupportedRPCs: []string{"status-json"}}, nil
}

func absoluteFile(path string) bool {
	return len(path) <= 4096 && filepath.IsAbs(path) && filepath.Clean(path) == path && !strings.ContainsAny(path, "\x00\n\r")
}

// Preflight exercises the loader without a cluster file or controller credentials.
func Preflight(ctx context.Context, binary string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := CheckBinary(binary); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--version")
	cmd.Env = []string{}
	cmd.WaitDelay = 250 * time.Millisecond
	version := &cappedBuffer{limit: 4096}
	cmd.Stdout = version
	err := cmd.Run()
	if ctx.Err() != nil {
		return fmt.Errorf("fdbcli version check: %w", ctx.Err())
	}
	if err != nil {
		return fmt.Errorf("fdbcli loader or version check failed: %w", err)
	}
	if version.overflow || !bytes.HasPrefix(version.Bytes(), []byte("FoundationDB CLI ")) {
		return errors.New("unrecognized fdbcli version output")
	}
	return nil
}

// CheckBinary runs before fetching the cluster Secret and again before exec.
// The operator must bind the executable and libraries to a read-only image.
func CheckBinary(path string) error {
	if !absoluteFile(path) {
		return errors.New("fdbcli requires a clean absolute executable path")
	}
	for _, entry := range []string{filepath.Dir(path), path} {
		info, err := os.Lstat(entry)
		if err != nil {
			return fmt.Errorf("fdbcli installation unavailable: %w", err)
		}
		if info.Mode().Perm()&0022 != 0 || info.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 ||
			entry != path && !info.IsDir() || entry == path && (!info.Mode().IsRegular() || info.Size() == 0 || info.Mode().Perm()&0111 == 0) {
			return errors.New("unsafe fdbcli installation or execute permissions")
		}
	}
	if _, err := exec.LookPath(path); err != nil {
		return fmt.Errorf("fdbcli is not executable: %w", err)
	}
	return nil
}

func checkClusterFile(path string) error {
	if !absoluteFile(path) {
		return errors.New("invalid fdb cluster file path")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("fdb cluster file unavailable: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0400 && info.Mode().Perm() != 0600 || info.Size() <= 0 || info.Size() > 1<<20 {
		return errors.New("invalid fdb cluster file type, permissions or size")
	}
	return nil
}

func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	if _, err := p.Capabilities(ctx); err != nil {
		return model.Fragment{}, err
	}
	if err := checkClusterFile(p.ClusterFile); err != nil {
		return model.Fragment{}, err
	}
	if p.Timeout <= 0 || p.Timeout > 10*time.Second {
		p.Timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, p.Timeout)
	defer cancel()
	command := exec.CommandContext(ctx, p.Binary, "--exec", "status json", "-C", p.ClusterFile)
	command.WaitDelay = 250 * time.Millisecond
	command.Env = []string{}
	for _, key := range []string{"FDB_TLS_CERTIFICATE_FILE", "FDB_TLS_KEY_FILE", "FDB_TLS_CA_FILE", "FDB_TLS_VERIFY_PEERS", "FDB_TLS_PASSWORD"} {
		if value, ok := os.LookupEnv(key); ok {
			command.Env = append(command.Env, key+"="+value)
		}
	}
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
	if stderr.overflow {
		return model.Fragment{}, fmt.Errorf("fdbcli diagnostics exceed 64 KiB")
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
