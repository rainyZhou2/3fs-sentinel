package command

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Limits struct {
	MaxOutputBytes int64
	MaxStderrBytes int
	Timeout        time.Duration
}
type Runner struct {
	Binary, ConfigPath string
	Limits             Limits
}
type Result struct {
	CommandID             string
	StartedAt, FinishedAt time.Time
	OutputSHA256          string
	OutputBytes           int64
}

func (r Runner) Run(ctx context.Context, name, tableID, tableVersion string, output io.Writer) (Result, error) {
	var result Result
	commandID, err := newID()
	if err != nil {
		return result, err
	}
	result = Result{CommandID: commandID, StartedAt: time.Now().UTC()}
	if aware, ok := output.(interface{ SetCommandMetadata(string, time.Time) }); ok {
		aware.SetCommandMetadata(result.CommandID, result.StartedAt)
	}
	if r.Binary == "" || r.ConfigPath == "" {
		return result, fmt.Errorf("admin_cli binary and protected config are required")
	}
	command, err := fixedCommand(name, tableID, tableVersion)
	if err != nil {
		return result, err
	}
	timeout := r.Limits.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, r.Binary, "--cfg", r.ConfigPath, command)
	cmd.Args = append([]string(nil), cmd.Args...)
	cmd.Env = filteredEnvironment()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			return err
		}
		return nil
	}
	cmd.WaitDelay = 5 * time.Second
	maxOutput := r.Limits.MaxOutputBytes
	if maxOutput <= 0 {
		maxOutput = 2 << 30
	}
	hash := sha256.New()
	writer := &boundedWriter{writer: io.MultiWriter(output, hash), remaining: maxOutput}
	cmd.Stdout = writer
	maxStderr := r.Limits.MaxStderrBytes
	if maxStderr <= 0 {
		maxStderr = 64 * 1024
	}
	stderr := &limitedBuffer{limit: maxStderr}
	cmd.Stderr = stderr
	err = cmd.Run()
	result.FinishedAt = time.Now().UTC()
	result.OutputBytes = writer.written
	result.OutputSHA256 = "sha256:" + hex.EncodeToString(hash.Sum(nil))
	if ctx.Err() != nil {
		return result, fmt.Errorf("admin query cancelled or timed out: %w", ctx.Err())
	}
	if writer.overflow {
		return result, fmt.Errorf("admin query output exceeded %d bytes", maxOutput)
	}
	if err != nil {
		return result, fmt.Errorf("admin query failed without exposing stderr: %w", err)
	}
	return result, nil
}

func fixedCommand(name, tableID, tableVersion string) (string, error) {
	switch name {
	case "list-nodes", "list-targets", "list-chain-tables":
		if tableID != "" || tableVersion != "" {
			return "", fmt.Errorf("table selector is only valid for list-chains")
		}
		return name, nil
	case "list-chains":
		if tableID == "" && tableVersion == "" {
			return name, nil
		}
		if !decimal(tableID) {
			return "", fmt.Errorf("invalid chain table ID")
		}
		if !decimal(tableVersion) {
			return "", fmt.Errorf("invalid chain table version")
		}
		return "list-chains -t " + tableID + " -v " + tableVersion, nil
	default:
		return "", fmt.Errorf("command %q is not allowlisted", name)
	}
}

func decimal(value string) bool {
	if _, err := strconv.ParseUint(value, 10, 32); err != nil || (len(value) > 1 && value[0] == '0') {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func filteredEnvironment() []string {
	var out []string
	for _, entry := range syscall.Environ() {
		upper := strings.ToUpper(entry)
		if strings.Contains(upper, "TOKEN=") || strings.Contains(upper, "PASSWORD=") || strings.Contains(upper, "SECRET=") {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func newID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("system random source unavailable: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}

type boundedWriter struct {
	writer             io.Writer
	remaining, written int64
	overflow           bool
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining {
		allowed := w.remaining
		if allowed > 0 {
			n, _ := w.writer.Write(p[:allowed])
			w.written += int64(n)
			w.remaining -= int64(n)
		}
		w.overflow = true
		return 0, fmt.Errorf("output limit exceeded")
	}
	n, err := w.writer.Write(p)
	w.written += int64(n)
	w.remaining -= int64(n)
	return n, err
}

type limitedBuffer struct {
	buffer bytes.Buffer
	limit  int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - b.buffer.Len()
	if remaining > 0 {
		if len(p) > remaining {
			b.buffer.Write(p[:remaining])
		} else {
			b.buffer.Write(p)
		}
	}
	return len(p), nil
}
