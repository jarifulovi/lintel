package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"lintel/internal/auth"
	"lintel/internal/config"
	"lintel/internal/observability"
	"lintel/internal/server"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "hash-key" {
		os.Exit(runHashKey(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}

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

func runHashKey(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		fmt.Fprintln(stderr, "usage: lintel hash-key [api-key]")
		return 1
	}

	var rawKey string
	if len(args) == 1 {
		rawKey = args[0]
	} else {
		data, err := io.ReadAll(io.LimitReader(stdin, 4096))
		if err != nil {
			fmt.Fprintf(stderr, "failed to read api key from stdin: %v\n", err)
			return 1
		}
		rawKey = strings.TrimRight(string(data), "\r\n")
	}

	if rawKey == "" {
		fmt.Fprintln(stderr, "error: api key must not be empty")
		return 1
	}

	fmt.Fprintln(stdout, auth.HashAPIKey(rawKey))
	return 0
}
