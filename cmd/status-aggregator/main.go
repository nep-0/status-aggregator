package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nep-0/status-aggregator/internal/api"
	"github.com/nep-0/status-aggregator/internal/config"
	"github.com/nep-0/status-aggregator/internal/ntfy"
	"github.com/nep-0/status-aggregator/internal/store"
)

func run(ctx context.Context, configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}

	state, err := store.Open(cfg.Database.Path)
	if err != nil {
		return err
	}
	defer state.Close()

	accept := func(ctx context.Context, report api.Report, receivedAt time.Time, retention time.Duration) (int64, error) {
		storedReport := store.Report{
			Schema: report.Schema, Version: report.Version, MessageID: report.MessageID,
			Stream: report.Stream, Sequence: report.Sequence, SentAtMS: report.SentAtMS,
			LeaseMS: report.LeaseMS, Summary: report.Summary, Data: report.Data,
			Source: store.Source{ID: report.Source.ID, Label: report.Source.Label},
			Status: store.Status{Condition: report.Status.Condition, State: report.Status.State, SinceMS: report.Status.SinceMS},
		}
		if report.Progress != nil {
			storedReport.Progress = &store.Progress{Current: report.Progress.Current, Total: report.Progress.Total, Unit: report.Progress.Unit}
		}
		if report.Entity != nil {
			storedReport.Entity = &store.Entity{ID: report.Entity.ID, Type: report.Entity.Type, Label: report.Entity.Label}
		}
		returnRevision, err := state.Accept(ctx, storedReport, receivedAt, retention)
		if err != nil {
			if errors.Is(err, store.ErrSequenceConflict) || errors.Is(err, store.ErrMessageConflict) {
				return 0, api.ErrConflict
			}
			return 0, err
		}
		return returnRevision.Revision, nil
	}

	publisher := ntfy.NewPublisher(cfg.Ntfy.BaseURL, cfg.Ntfy.PublishToken, cfg.Streams, outboxSource{store: state}, nil)
	handler := api.NewHandler(cfg, accept)
	mux := http.NewServeMux()
	mux.Handle("POST /v1/reports", handler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := state.Ready(r.Context()); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	server := &http.Server{
		Addr: cfg.Server.Listen, Handler: requestLogger(mux),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		logger := slog.With("address", cfg.Server.Listen)
		logger.Info("starting HTTP server")
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	publishErr := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				publishErr <- nil
				return
			case <-ticker.C:
			}
			if err := state.Prune(ctx, time.Now(), cfg.Retention); err != nil {
				slog.Error("prune expired reports", "err", err)
				continue
			}
			for {
				if err := publisher.PublishOnce(ctx); err != nil {
					slog.Warn("ntfy snapshot publish failed", "err", err)
					break
				}
				item, err := state.NextOutbox(ctx)
				if err != nil {
					slog.Error("read snapshot outbox", "err", err)
					break
				}
				if item == nil {
					break
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-serverErr:
		if err != nil {
			return err
		}
	case <-publishErr:
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	return nil
}

// outboxSource adapts the storage model to the publisher package's contract.
type outboxSource struct {
	store *store.Store
}

func (s outboxSource) NextOutbox(ctx context.Context) (*ntfy.OutboxItem, error) {
	item, err := s.store.NextOutbox(ctx)
	if err != nil || item == nil {
		return nil, err
	}
	return &ntfy.OutboxItem{ID: item.ID, Stream: item.Stream, Revision: item.Revision, Payload: item.Payload}, nil
}

func (s outboxSource) MarkPublished(ctx context.Context, id int64) error {
	return s.store.MarkPublished(ctx, id)
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		slog.Info("HTTP request", "method", r.Method, "path", r.URL.Path, "duration", time.Since(start))
	})
}

func main() {
	configPath := flag.String("config", "config.yaml", "path to YAML configuration")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *configPath); err != nil {
		slog.Error("service stopped", "err", err)
		os.Exit(1)
	}
}
