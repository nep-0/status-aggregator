// Package ntfy publishes complete status snapshots to ntfy topics.
package ntfy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/nep-0/status-aggregator/internal/config"
)

const publishTimeout = 15 * time.Second

// OutboxItem is one durable snapshot awaiting publication.
type OutboxItem struct {
	ID       int64
	Stream   string
	Revision int64
	Payload  []byte
}

// Source supplies durable outbox items and marks successful publications.
type Source interface {
	NextOutbox(context.Context) (*OutboxItem, error)
	MarkPublished(context.Context, int64) error
}

// Publisher publishes complete snapshots and only acknowledges them after ntfy accepts them.
type Publisher struct {
	baseURL string
	token   string
	streams map[string]config.StreamConfig
	source  Source
	client  *http.Client
}

// NewPublisher creates an ntfy publisher. A nil client uses a client with a finite timeout.
func NewPublisher(baseURL, token string, streams map[string]config.StreamConfig, source Source, client *http.Client) *Publisher {
	if client == nil {
		client = &http.Client{Timeout: publishTimeout}
	}
	return &Publisher{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		streams: streams,
		source:  source,
		client:  client,
	}
}

// PublishOnce publishes the oldest pending snapshot. An empty outbox is successful.
func (p *Publisher) PublishOnce(ctx context.Context) error {
	if p.source == nil {
		return errors.New("ntfy: nil outbox source")
	}
	item, err := p.source.NextOutbox(ctx)
	if err != nil {
		return fmt.Errorf("next outbox item: %w", err)
	}
	if item == nil {
		return nil
	}
	stream, ok := p.streams[item.Stream]
	if !ok || stream.Topic == "" {
		return fmt.Errorf("stream %q has no ntfy topic", item.Stream)
	}
	endpoint, err := url.JoinPath(p.baseURL, stream.Topic)
	if err != nil {
		return fmt.Errorf("build ntfy URL: %w", err)
	}
	requestCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint, bytes.NewReader(item.Payload))
	if err != nil {
		return fmt.Errorf("create ntfy request: %w", err)
	}
	if p.token != "" {
		req.Header.Set("Authorization", "Bearer "+p.token)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Title", "Status snapshot "+strconv.FormatInt(item.Revision, 10))
	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("publish snapshot: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("publish snapshot: ntfy returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	if err := p.source.MarkPublished(ctx, item.ID); err != nil {
		return fmt.Errorf("mark outbox item %d published: %w", item.ID, err)
	}
	return nil
}
