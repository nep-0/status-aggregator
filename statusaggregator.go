// Package statusaggregator provides a client for submitting status reports.
package statusaggregator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"encoding/json/v2"
)

const (
	protocolSchema  = "status.report"
	protocolVersion = 1
	requestTimeout  = 15 * time.Second
	maxErrorBody    = 4 << 10
)

// Client submits reports to a status aggregator.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// Report describes the current status of one source or source entity.
type Report struct {
	Schema    string         `json:"schema,omitzero"`
	Version   int            `json:"version,omitzero"`
	MessageID string         `json:"message_id"`
	Stream    string         `json:"stream"`
	Source    Source         `json:"source"`
	Entity    *Entity        `json:"entity,omitzero"`
	Sequence  int64          `json:"sequence"`
	SentAtMS  int64          `json:"sent_at_ms"`
	LeaseMS   int64          `json:"lease_ms"`
	Status    Status         `json:"status"`
	Summary   string         `json:"summary,omitzero"`
	Progress  *Progress      `json:"progress,omitzero"`
	Data      map[string]any `json:"data,omitzero"`
}

// Source identifies the producer submitting a report.
type Source struct {
	ID    string `json:"id"`
	Label string `json:"label,omitzero"`
}

// Entity identifies an optional source-owned entity.
type Entity struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Label string `json:"label,omitzero"`
}

// Status describes the condition and producer-defined state of a report.
type Status struct {
	Condition string `json:"condition"`
	State     string `json:"state"`
	SinceMS   *int64 `json:"since_ms,omitzero"`
}

// Progress contains optional numeric progress information.
type Progress struct {
	Current float64 `json:"current"`
	Total   float64 `json:"total"`
	Unit    string  `json:"unit"`
}

// Result is returned after the aggregator accepts a report.
type Result struct {
	Revision int64 `json:"revision"`
}

// HTTPError reports a non-success response from the aggregator.
type HTTPError struct {
	StatusCode int
	Body       string
}

// Error implements error.
func (e *HTTPError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("status aggregator returned HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("status aggregator returned HTTP %d: %s", e.StatusCode, e.Body)
}

// NewClient creates a client for baseURL using token as the source bearer token.
func NewClient(baseURL, token string) (*Client, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parse aggregator URL: %w", err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("aggregator URL must include a scheme and host")
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    &http.Client{Timeout: requestTimeout},
	}, nil
}

// Submit sends report to the aggregator and returns the accepted stream revision.
// MessageID and Sequence belong to the caller's durable producer state. Reuse both
// values when retrying the same report.
func (c *Client) Submit(ctx context.Context, report Report) (Result, error) {
	if c == nil || c.http == nil {
		return Result{}, errors.New("nil status aggregator client")
	}
	if report.Schema == "" {
		report.Schema = protocolSchema
	}
	if report.Version == 0 {
		report.Version = protocolVersion
	}
	if report.Schema != protocolSchema || report.Version != protocolVersion {
		return Result{}, errors.New("unsupported status report schema")
	}
	body, err := json.Marshal(report)
	if err != nil {
		return Result{}, fmt.Errorf("encode status report: %w", err)
	}
	requestCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, c.baseURL+"/v1/reports", bytes.NewReader(body))
	if err != nil {
		return Result{}, fmt.Errorf("create status report request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Result{}, fmt.Errorf("submit status report: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		errBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		if readErr != nil {
			return Result{}, fmt.Errorf("read status report error response: %w", readErr)
		}
		return Result{}, &HTTPError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(errBody))}
	}
	var result Result
	if err := json.UnmarshalRead(resp.Body, &result); err != nil {
		return Result{}, fmt.Errorf("decode status report response: %w", err)
	}
	return result, nil
}
