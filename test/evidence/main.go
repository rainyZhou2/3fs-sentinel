package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./test/evidence OUT_DIR < inventory.json")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := split(ctx, os.Stdin, os.Args[1])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func split(ctx context.Context, in io.Reader, dir string) error {
	raw, err := io.ReadAll(io.LimitReader(in, (64<<20)+1))
	if err != nil {
		return err
	}
	root, parts, err := clickhouse.SplitConfig(ctx, raw)
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for name, data := range parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0600); err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(dir, "config.json"), root, 0600)
}
