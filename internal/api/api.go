// Package api serves the status report HTTP API.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nep-0/status-aggregator/internal/config"
)

// MaxBodyBytes is the largest report request body accepted by Handler.
const MaxBodyBytes = 1 << 20

// ErrConflict indicates that a report conflicts with an already accepted report.
var ErrConflict = errors.New("report conflict")

// Report is a versioned status report submitted by a source.
type Report struct {
	Schema    string         `json:"schema"`
	Version   int            `json:"version"`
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

// Source identifies the producer that submitted a report.
type Source struct {
	ID    string `json:"id"`
	Label string `json:"label,omitzero"`
}

// Entity identifies an optional producer-owned entity.
type Entity struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Label string `json:"label,omitzero"`
}

// Progress contains optional progress information for a report.
type Progress struct {
	Current float64 `json:"current"`
	Total   float64 `json:"total"`
	Unit    string  `json:"unit"`
}

// Status describes the current condition of a report.
type Status struct {
	Condition string `json:"condition"`
	State     string `json:"state"`
	SinceMS   *int64 `json:"since_ms,omitzero"`
}

// AcceptFunc persists a validated report and returns its stream revision.
type AcceptFunc func(context.Context, Report, time.Time, time.Duration) (int64, error)

type credential struct {
	source string
	hashes [][]byte
	grants map[string]struct{}
}

// Handler serves report submissions using the supplied configuration and store callback.
type Handler struct {
	cfg       config.Config
	accept    AcceptFunc
	creds     []credential
	retention time.Duration
}

// NewHandler creates a report HTTP handler.
func NewHandler(cfg config.Config, accept AcceptFunc) *Handler {
	h := &Handler{cfg: cfg, accept: accept, retention: cfg.Retention}
	for sourceID, source := range cfg.Sources {
		cred := credential{source: sourceID, grants: make(map[string]struct{}, len(source.Streams))}
		for _, stream := range source.Streams {
			cred.grants[stream] = struct{}{}
		}
		for _, encoded := range source.TokenSHA256 {
			if digest, err := hex.DecodeString(encoded); err == nil && len(digest) == sha256.Size {
				cred.hashes = append(cred.hashes, digest)
			}
		}
		h.creds = append(h.creds, cred)
	}
	return h
}

// ServeHTTP handles POST /v1/reports.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/reports" {
		http.NotFound(w, r)
		return
	}
	if h.accept == nil {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes+1))
	if err != nil || len(body) > MaxBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}
	var report Report
	if err := json.Unmarshal(body, &report, json.RejectUnknownMembers(true)); err != nil {
		http.Error(w, "invalid report", http.StatusBadRequest)
		return
	}
	if err := validateReport(report); err != nil {
		http.Error(w, "invalid report", http.StatusBadRequest)
		return
	}

	cred, ok := h.authenticate(r.Header.Get("Authorization"))
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if report.Source.ID != cred.source {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if _, ok := h.cfg.Streams[report.Stream]; !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if _, ok := cred.grants[report.Stream]; !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	revision, err := h.accept(r.Context(), report, time.Now(), h.retention)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			http.Error(w, "report conflicts with existing state", http.StatusConflict)
			return
		}
		http.Error(w, "could not store report", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	if err := json.MarshalWrite(w, struct {
		Revision int64 `json:"revision"`
	}{Revision: revision}); err != nil {
		return
	}
}

func (h *Handler) authenticate(header string) (credential, bool) {
	token, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || token == "" || strings.ContainsAny(token, " \t\r\n") {
		return credential{}, false
	}
	digest := sha256.Sum256([]byte(token))
	var match credential
	matches := 0
	for _, cred := range h.creds {
		credentialMatch := 0
		for _, expected := range cred.hashes {
			credentialMatch |= subtle.ConstantTimeCompare(digest[:], expected)
		}
		if credentialMatch == 1 {
			match = cred
			matches++
		}
	}
	return match, matches == 1
}

func validateReport(report Report) error {
	if report.Schema != "status.report" || report.Version != 1 || report.MessageID == "" || report.Stream == "" {
		return errors.New("invalid report identity")
	}
	if report.Source.ID == "" {
		return errors.New("invalid source")
	}
	if report.Entity != nil && (report.Entity.ID == "" || report.Entity.Type == "") {
		return errors.New("invalid entity")
	}
	if report.Sequence < 0 || report.SentAtMS < 0 || report.LeaseMS < 1 {
		return errors.New("invalid report timing")
	}
	if report.Status.Condition != "ok" && report.Status.Condition != "warning" && report.Status.Condition != "error" && report.Status.Condition != "unknown" {
		return errors.New("invalid status condition")
	}
	if report.Status.State == "" || report.Status.SinceMS != nil && *report.Status.SinceMS < 0 {
		return errors.New("invalid status")
	}
	if report.Progress != nil && (report.Progress.Current < 0 || report.Progress.Total <= 0 || report.Progress.Unit == "") {
		return errors.New("invalid progress")
	}
	return nil
}

var _ http.Handler = (*Handler)(nil)
