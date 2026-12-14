package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"lintel/internal/config"
	"lintel/internal/observability"
	"lintel/internal/server"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to gateway YAML configuration")
	flag.Parse()

	logger := observability.NewLogger(os.Stdout, slog.LevelInfo)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load configuration", slog.String("path", *configPath), slog.String("error", err.Error()))
		os.Exit(1)
	}

	srv, err := server.New(cfg, logger)
	if err != nil {
		logger.Error("failed to initialize server", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Run(ctx); err != nil {
		logger.Error("gateway terminated with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}
