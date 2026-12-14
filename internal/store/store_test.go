package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"encoding/json/v2"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "status.db"))
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testReport(messageID, sourceID string, sequence, leaseMS int64) Report {
	return Report{
		Schema: "status.report", Version: 1, MessageID: messageID, Stream: "home",
		Source: Source{ID: sourceID, Label: sourceID}, Sequence: sequence,
		SentAtMS: 1000, LeaseMS: leaseMS,
		Status: Status{Condition: "ok", State: "running"},
	}
}

func TestAcceptIdempotencyAndSequence(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.UnixMilli(1000)
	report := testReport("m1", "source-a", 1, 1000)
	got, err := s.Accept(ctx, report, now, time.Hour)
	if err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	if !got.Accepted || got.Duplicate || got.Revision != 1 {
		t.Fatalf("first Accept() = %+v", got)
	}
	duplicate, err := s.Accept(ctx, report, now.Add(time.Second), time.Hour)
	if err != nil {
		t.Fatalf("duplicate Accept() error = %v", err)
	}
	if !duplicate.Accepted || !duplicate.Duplicate || duplicate.Revision != got.Revision {
		t.Fatalf("duplicate Accept() = %+v", duplicate)
	}
	sameSequence := report
	sameSequence.MessageID = "m2"
	if _, err := s.Accept(ctx, sameSequence, now, time.Hour); !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("same sequence with new message error = %v, want ErrSequenceConflict", err)
	}
	conflict := report
	conflict.MessageID = "m3"
	conflict.Summary = "changed"
	if _, err := s.Accept(ctx, conflict, now, time.Hour); !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("stale sequence error = %v, want ErrSequenceConflict", err)
	}
	messageConflict := report
	messageConflict.Sequence = 2
	if _, err := s.Accept(ctx, messageConflict, now, time.Hour); !errors.Is(err, ErrMessageConflict) {
		t.Fatalf("message conflict error = %v, want ErrMessageConflict", err)
	}

	outbox, err := s.NextOutbox(ctx)
	if err != nil {
		t.Fatalf("NextOutbox() error = %v", err)
	}
	if outbox == nil || outbox.Revision != 1 {
		t.Fatalf("NextOutbox() = %+v, want revision 1", outbox)
	}
	if err := s.MarkPublished(ctx, outbox.ID); err != nil {
		t.Fatalf("MarkPublished() error = %v", err)
	}
	outbox, err = s.NextOutbox(ctx)
	if err != nil {
		t.Fatalf("NextOutbox() after publish error = %v", err)
	}
	if outbox != nil {
		t.Fatalf("NextOutbox() after publish = %+v, want nil", outbox)
	}
}

func TestAcceptExpiryAndRetention(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.UnixMilli(1000)
	retention := 10 * time.Millisecond
	first := testReport("m1", "source-a", 1, 5)
	if _, err := s.Accept(ctx, first, now, retention); err != nil {
		t.Fatalf("first Accept() error = %v", err)
	}
	firstOutbox, err := s.NextOutbox(ctx)
	if err != nil || firstOutbox == nil {
		t.Fatalf("first NextOutbox() = (%+v, %v)", firstOutbox, err)
	}
	if err := s.MarkPublished(ctx, firstOutbox.ID); err != nil {
		t.Fatalf("MarkPublished(first) error = %v", err)
	}
	second := testReport("m2", "source-b", 1, time.Hour.Milliseconds())
	result, err := s.Accept(ctx, second, now.Add(6*time.Millisecond), retention)
	if err != nil {
		t.Fatalf("stale Accept() error = %v", err)
	}
	if result.Revision != 2 {
		t.Fatalf("stale Accept() revision = %d, want 2", result.Revision)
	}
	outbox, err := s.NextOutbox(ctx)
	if err != nil {
		t.Fatalf("NextOutbox() error = %v", err)
	}
	if outbox == nil {
		t.Fatal("NextOutbox() = nil")
	}
	var snapshot snapshot
	if err := json.Unmarshal(outbox.Payload, &snapshot); err != nil {
		t.Fatalf("snapshot JSON error = %v", err)
	}
	if len(snapshot.Items) != 2 {
		t.Fatalf("stale snapshot item count = %d, want 2", len(snapshot.Items))
	}
	if snapshot.Items[0].Status.Condition != "unknown" || snapshot.Items[0].Status.State != "stale" {
		t.Fatalf("expired item status = %+v, want unknown/stale", snapshot.Items[0].Status)
	}
	if err := s.MarkPublished(ctx, outbox.ID); err != nil {
		t.Fatalf("MarkPublished() error = %v", err)
	}
	third := testReport("m3", "source-c", 1, time.Hour.Milliseconds())
	if _, err := s.Accept(ctx, third, now.Add(16*time.Millisecond), retention); err != nil {
		t.Fatalf("pruning Accept() error = %v", err)
	}
	outbox, err = s.NextOutbox(ctx)
	if err != nil {
		t.Fatalf("NextOutbox() after pruning error = %v", err)
	}
	if outbox == nil {
		t.Fatal("NextOutbox() after pruning = nil")
	}
	if err := json.Unmarshal(outbox.Payload, &snapshot); err != nil {
		t.Fatalf("pruned snapshot JSON error = %v", err)
	}
	for _, item := range snapshot.Items {
		if item.Source.ID == "source-a" {
			t.Fatal("retained stale item still present after retention")
		}
	}
}
