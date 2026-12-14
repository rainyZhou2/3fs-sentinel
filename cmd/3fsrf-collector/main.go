package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/3fsrf/3fs-reliability-fabric/internal/collector"
)

func main() {
	path := flag.String("config", "", "collector configuration file")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if *path == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := collector.Run(ctx, *path, logger)
	stop()
	if err != nil {
		logger.Error("collector stopped", "error", err)
		os.Exit(1)
	}
}
