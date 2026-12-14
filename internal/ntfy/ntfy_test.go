package ntfy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nep-0/status-aggregator/internal/config"
)

type fakeSource struct {
	item    *OutboxItem
	marked  int64
	markErr error
}

func (s *fakeSource) NextOutbox(context.Context) (*OutboxItem, error) { return s.item, nil }
func (s *fakeSource) MarkPublished(_ context.Context, id int64) error {
	s.marked = id
	return s.markErr
}

func TestPublishOnceSendsSnapshotAndMarksAfterSuccess(t *testing.T) {
	var gotAuth, gotPath, gotBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	source := &fakeSource{item: &OutboxItem{ID: 9, Stream: "home", Revision: 4, Payload: []byte(`{"schema":"status.snapshot"}`)}}
	p := NewPublisher(server.URL, "publish-token", map[string]config.StreamConfig{"home": {Topic: "topic-name"}}, source, server.Client())
	if err := p.PublishOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer publish-token" || gotPath != "/topic-name" || gotBody != string(source.item.Payload) || source.marked != 9 {
		t.Errorf("request auth/path/body/mark = %q, %q, %q, %d", gotAuth, gotPath, gotBody, source.marked)
	}
}

func TestPublishOnceDoesNotMarkFailedPublish(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "temporarily unavailable", http.StatusBadGateway)
	}))
	defer server.Close()
	source := &fakeSource{item: &OutboxItem{ID: 3, Stream: "home", Payload: []byte(`{}`)}}
	p := NewPublisher(server.URL, "token", map[string]config.StreamConfig{"home": {Topic: "topic"}}, source, server.Client())
	if err := p.PublishOnce(context.Background()); err == nil {
		t.Fatal("PublishOnce succeeded, want error")
	}
	if source.marked != 0 {
		t.Errorf("marked = %d, want 0", source.marked)
	}
}
