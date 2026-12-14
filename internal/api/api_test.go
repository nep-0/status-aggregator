package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nep-0/status-aggregator/internal/config"
)

func TestHandlerAcceptsAuthorizedReport(t *testing.T) {
	token := "producer-token"
	digest := sha256.Sum256([]byte(token))
	var got Report
	var gotReceived time.Time
	accept := func(_ context.Context, report Report, received time.Time, retention time.Duration) (int64, error) {
		got = report
		gotReceived = received
		if retention != 2*time.Hour {
			t.Errorf("retention = %v, want 2h", retention)
		}
		return 7, nil
	}
	cfg := config.Config{
		Retention: 2 * time.Hour,
		Streams:   map[string]config.StreamConfig{"home": {Topic: "topic"}},
		Sources: map[string]config.SourceConfig{
			"producer": {TokenSHA256: []string{hex.EncodeToString(digest[:])}, Streams: []string{"home"}},
		},
	}
	h := NewHandler(cfg, accept)
	body := `{"schema":"status.report","version":1,"message_id":"m1","stream":"home","source":{"id":"producer"},"sequence":1,"sent_at_ms":10,"lease_ms":1000,"status":{"condition":"ok","state":"running"}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/reports", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202: %s", resp.Code, resp.Body.String())
	}
	if got.MessageID != "m1" || got.Source.ID != "producer" || gotReceived.IsZero() {
		t.Fatalf("callback report/time = %#v, %v", got, gotReceived)
	}
}

func TestHandlerRejectsUnknownMemberAndUnauthorizedSource(t *testing.T) {
	token := "producer-token"
	digest := sha256.Sum256([]byte(token))
	cfg := config.Config{
		Retention: time.Hour,
		Streams:   map[string]config.StreamConfig{"home": {Topic: "topic"}},
		Sources: map[string]config.SourceConfig{
			"producer": {TokenSHA256: []string{hex.EncodeToString(digest[:])}, Streams: []string{"home"}},
		},
	}
	h := NewHandler(cfg, func(context.Context, Report, time.Time, time.Duration) (int64, error) { return 1, nil })
	unknown := `{"schema":"status.report","version":1,"message_id":"m1","stream":"home","source":{"id":"producer"},"sequence":1,"sent_at_ms":10,"lease_ms":1000,"status":{"condition":"ok","state":"running"},"extra":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/reports", strings.NewReader(unknown))
	req.Header.Set("Authorization", "Bearer "+token)
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	if resp.Code != http.StatusBadRequest {
		t.Errorf("unknown member status = %d, want 400", resp.Code)
	}

	body := `{"schema":"status.report","version":1,"message_id":"m1","stream":"home","source":{"id":"other"},"sequence":1,"sent_at_ms":10,"lease_ms":1000,"status":{"condition":"ok","state":"running"}}`
	req = httptest.NewRequest(http.MethodPost, "/v1/reports", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	resp = httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Errorf("source mismatch status = %d, want 403", resp.Code)
	}
}
