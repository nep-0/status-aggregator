package statusaggregator

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientSubmit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/reports" {
			t.Errorf("request = %s %s, want POST /v1/reports", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer token" {
			t.Errorf("Authorization = %q, want bearer token", got)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("ReadAll() error = %v", err)
		}
		if !strings.Contains(string(body), `"schema":"status.report"`) {
			t.Errorf("request body = %s, missing schema", body)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"revision":12}`)
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	result, err := client.Submit(context.Background(), Report{
		MessageID: "message-1",
		Stream:    "home",
		Source:    Source{ID: "producer"},
		Sequence:  1,
		SentAtMS:  1000,
		LeaseMS:   10000,
		Status:    Status{Condition: "ok", State: "running"},
	})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if result.Revision != 12 {
		t.Errorf("Submit() revision = %d, want 12", result.Revision)
	}
}

func TestClientSubmitHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "conflict", http.StatusConflict)
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	_, err = client.Submit(context.Background(), Report{})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("Submit() error = %v, want HTTPError", err)
	}
	if httpErr.StatusCode != http.StatusConflict || httpErr.Body != "conflict" {
		t.Errorf("HTTPError = %+v, want conflict response", httpErr)
	}
}

func TestNewClientRejectsInvalidURL(t *testing.T) {
	if _, err := NewClient("not a URL", "token"); err == nil {
		t.Error("NewClient() error = nil, want invalid URL error")
	}
}
