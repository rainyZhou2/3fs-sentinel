package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var err error
	switch {
	case len(os.Args) == 3 && os.Args[1] == "-preflight":
		err = checkFile(ctx, os.Stdin, os.Args[2])
	case len(os.Args) == 2 && os.Args[1] != "-preflight":
		err = split(ctx, os.Stdin, os.Args[1])
	default:
		stop()
		fmt.Fprintln(os.Stderr, "usage: go run ./test/evidence (OUT_DIR | -preflight ESTIMATE.tsv) < inventory.json")
		os.Exit(2)
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func checkFile(ctx context.Context, in io.Reader, path string) error {
	raw, err := io.ReadAll(io.LimitReader(in, (64<<20)+1))
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(preflight(ctx, raw, f), f.Close())
}

func preflight(ctx context.Context, inventory []byte, estimate io.Reader) error {
	raw, err := io.ReadAll(io.LimitReader(estimate, 1025))
	if err != nil {
		return err
	}
	fields := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\t")
	if len(raw) > 1024 || len(fields) != 5 || fields[0] != "3fs" || fields[1] != "counters" {
		return fmt.Errorf("expected one EXPLAIN ESTIMATE TSV row for 3fs.counters")
	}
	var counts [3]uint64
	for i, field := range fields[2:] {
		counts[i], err = strconv.ParseUint(field, 10, 64)
		if err != nil || counts[i] == 0 {
			return fmt.Errorf("missing or invalid estimated parts, rows or marks")
		}
	}
	root, shards, err := clickhouse.SplitConfig(ctx, inventory)
	if err != nil {
		return err
	}
	cfg, err := clickhouse.LoadConfigWithShards(ctx, root, "offline", func(_ context.Context, name string) ([]byte, error) {
		return shards[name], nil
	})
	if err != nil {
		return err
	}
	if cfg.QueryMode != clickhouse.QueryUpstream {
		return fmt.Errorf("native estimate requires queryMode upstream")
	}
	limit := cfg.ReadRowBudget()
	rows, tags := counts[1], uint64(len(cfg.TargetAliases))
	if rows > limit || tags > limit-rows {
		return fmt.Errorf("estimated table rows %d plus %d bound tags exceed read budget %d", rows, tags, limit)
	}
	fmt.Printf("parts=%d marks=%d tableRows=%d boundTags=%d maxReadRows=%d maxResultRows=%d\n",
		counts[0], counts[2], rows, tags, limit, cfg.MaxTotalRows)
	return nil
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
