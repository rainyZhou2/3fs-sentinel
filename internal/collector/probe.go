package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"golang.org/x/sys/unix"
)

type probeConfig struct {
	File      string `json:"file"`
	Size      int    `json:"sizeBytes"`
	Digest    string `json:"sha256"`
	TimeoutMS int    `json:"timeoutMs"`
	Mode      string `json:"mode"`
}

func (c probeConfig) validate(timeout time.Duration) error {
	if !absolute(c.File) || c.File == "/" || c.Size < 1 || c.Size > 1<<20 || c.TimeoutMS < 10 || c.TimeoutMS > 10000 || time.Duration(c.TimeoutMS)*time.Millisecond >= timeout {
		return errors.New("invalid read probe path, size or timeout")
	}
	if len(c.Digest) != 64 || strings.ToLower(c.Digest) != c.Digest {
		return errors.New("invalid read probe SHA256")
	}
	if _, err := hex.DecodeString(c.Digest); err != nil {
		return errors.New("invalid read probe SHA256")
	}
	if c.Mode != "buffered" && (c.Mode != "direct" || directFlag == 0 || c.Size%4096 != 0) {
		return errors.New("unsupported read probe mode or alignment")
	}
	return nil
}

type fileProbe struct {
	cfg  probeConfig
	busy atomic.Bool
	read func() error
}

func (p *fileProbe) run(ctx context.Context) (*telemetry.ReadProbe, error) {
	timeout := time.Duration(p.cfg.TimeoutMS) * time.Millisecond
	if end, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(end)/2)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := p.attempt(ctx)
	healthy := err == nil
	return &telemetry.ReadProbe{Observed: time.Now().UTC(), Healthy: &healthy, Mode: p.cfg.Mode}, err
}

func (p *fileProbe) attempt(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A stalled FUSE syscall can outlive its context. Retain its slot until
	// it actually returns, and never reuse that late result for a later poll.
	if !p.busy.CompareAndSwap(false, true) {
		return errors.New("previous read still running")
	}
	result := make(chan error, 1)
	go func() {
		err := p.read()
		p.busy.Store(false)
		result <- err
	}()
	select {
	case err := <-result:
		return errors.Join(ctx.Err(), err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c probeConfig) open() (*os.File, error) {
	flags := 0
	if c.Mode == "direct" {
		flags = directFlag
	}
	return openInput(c.File, flags)
}

func openInput(path string, finalFlags int) (*os.File, error) {
	const base = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	fd, err := unix.Open("/", base|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(path[1:], "/")
	for i, part := range parts {
		flags := base
		if i < len(parts)-1 {
			flags |= unix.O_DIRECTORY
		} else {
			flags |= finalFlags
		}
		next, err := unix.Openat(fd, part, flags, 0)
		closeErr := unix.Close(fd)
		if err != nil {
			return nil, errors.Join(err, closeErr)
		}
		if closeErr != nil {
			return nil, errors.Join(closeErr, unix.Close(next))
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), "collector-input"), nil
}

func (c probeConfig) verify() (err error) {
	file, err := c.open()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	before, err := file.Stat()
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() || before.Mode().Perm()&0022 != 0 || before.Size() != int64(c.Size) {
		return errors.New("invalid read probe metadata")
	}
	var data []byte
	if c.Mode == "direct" {
		data, err = directBuffer(int(file.Fd()), c.Size)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, unix.Munmap(data)) }()
	} else {
		data = make([]byte, c.Size)
	}
	n, err := file.ReadAt(data, 0)
	if err != nil {
		return err
	}
	if n != len(data) || fmt.Sprintf("%x", sha256.Sum256(data)) != c.Digest {
		return errors.New("probe content mismatch")
	}
	after, err := file.Stat()
	if err != nil {
		return err
	}
	if after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) || after.Mode() != before.Mode() {
		return errors.New("probe metadata changed")
	}
	return nil
}
