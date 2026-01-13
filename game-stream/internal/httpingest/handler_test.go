package httpingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"pulsestream/internal/event"
	"pulsestream/internal/pipeline"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
)

func setupTestServer(t *testing.T) (*Server, *pipeline.Pipeline, storage.ObjectStore) {
	store := storage.NewInMemoryStore()
	hub := pubsub.NewHub(pubsub.Config{SubscriberQueueSize: 100})
	pipe := pipeline.NewPipeline(
		context.Background(),
		pipeline.Config{
			IngestBufferSize: 100,
			WorkerBufferSize: 10,
		},
		store,
		hub,
	)
	srv := NewServer(":8080", pipe)
	return srv, pipe, store
}

func createGZIPBody(t *testing.T, events []event.RawEvent) *bytes.Buffer {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if err := json.NewEncoder(gz).Encode(events); err != nil {
		t.Fatalf("failed to encode: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("failed to close gzip: %v", err)
	}
	return &buf
}

func createJSONBody(t *testing.T, events []event.RawEvent) *bytes.Buffer {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(events); err != nil {
		t.Fatalf("failed to encode: %v", err)
	}
	return &buf
}

func TestHandleIngest_Success(t *testing.T) {
	now := time.Now().UnixMilli()

	tests := []struct {
		name           string
		events         []event.RawEvent
		useGZIP        bool
		expectedStatus int
	}{
		{
			name: "single event with gzip",
			events: []event.RawEvent{
				{MatchID: "match-1", TimestampMs: now, Payload: map[string]any{"test": "data"}},
			},
			useGZIP:        true,
			expectedStatus: http.StatusAccepted,
		},
		{
			name: "multiple events without gzip",
			events: []event.RawEvent{
				{MatchID: "match-1", TimestampMs: now, Payload: map[string]any{"seq": 1}},
				{MatchID: "match-1", TimestampMs: now + 100, Payload: map[string]any{"seq": 2}},
			},
			useGZIP:        false,
			expectedStatus: http.StatusAccepted,
		},
		{
			name:           "empty batch",
			events:         []event.RawEvent{},
			useGZIP:        false,
			expectedStatus: http.StatusNoContent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, pipe, _ := setupTestServer(t)
			defer pipe.Stop(context.Background())

			var body *bytes.Buffer
			if tt.useGZIP {
				body = createGZIPBody(t, tt.events)
			} else {
				body = createJSONBody(t, tt.events)
			}

			req := httptest.NewRequest("POST", "/ingest", body)
			req.Header.Set("Content-Type", "application/json")
			if tt.useGZIP {
				req.Header.Set("Content-Encoding", "gzip")
			}

			w := httptest.NewRecorder()
			srv.handleIngest(w, req)

			if w.Code != tt.expectedStatus {
				t.Errorf("expected status %d, got %d", tt.expectedStatus, w.Code)
			}
		})
	}
}

func TestHandleIngest_ValidationErrors(t *testing.T) {
	tests := []struct {
		name           string
		events         []event.RawEvent
		expectedStatus int
		expectedCode   string
	}{
		{
			name: "missing match_id",
			events: []event.RawEvent{
				{MatchID: "", TimestampMs: 1000, Payload: map[string]any{"test": "data"}},
			},
			expectedStatus: http.StatusBadRequest,
			expectedCode:   "MISSING_MATCH_ID",
		},
		{
			name: "invalid timestamp",
			events: []event.RawEvent{
				{MatchID: "match-1", TimestampMs: 0, Payload: map[string]any{"test": "data"}},
			},
			expectedStatus: http.StatusBadRequest,
			expectedCode:   "INVALID_TIMESTAMP",
		},
		{
			name: "timestamp too far in future",
			events: []event.RawEvent{
				{MatchID: "match-1", TimestampMs: 9999999999999, Payload: map[string]any{"test": "data"}},
			},
			expectedStatus: http.StatusBadRequest,
			expectedCode:   "TIMESTAMP_TOO_FUTURE",
		},
		{
			name: "timestamp too old",
			events: []event.RawEvent{
				{MatchID: "match-1", TimestampMs: time.Now().UnixMilli() - 86400000*8, Payload: map[string]any{"test": "data"}},
			},
			expectedStatus: http.StatusBadRequest,
			expectedCode:   "TIMESTAMP_TOO_OLD",
		},
		{
			name: "batch too large",
			events: func() []event.RawEvent {
				events := make([]event.RawEvent, 1001)
				for i := 0; i < 1001; i++ {
					events[i] = event.RawEvent{
						MatchID:     "match-1",
						TimestampMs: int64(1000 + i),
						Payload:     map[string]any{"seq": i},
					}
				}
				return events
			}(),
			expectedStatus: http.StatusBadRequest,
			expectedCode:   "BATCH_TOO_LARGE",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, pipe, _ := setupTestServer(t)
			defer pipe.Stop(context.Background())

			body := createJSONBody(t, tt.events)
			req := httptest.NewRequest("POST", "/ingest", body)
			req.Header.Set("Content-Type", "application/json")

			w := httptest.NewRecorder()
			srv.handleIngest(w, req)

			if w.Code != tt.expectedStatus {
				t.Errorf("expected status %d, got %d", tt.expectedStatus, w.Code)
			}

			// Verify error response format
			var errResp ErrorResponse
			if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
				t.Fatalf("failed to decode error response: %v", err)
			}

			if errResp.Code != tt.expectedCode {
				t.Errorf("expected error code %s, got %s", tt.expectedCode, errResp.Code)
			}
		})
	}
}

func TestHandleIngest_MethodNotAllowed(t *testing.T) {
	srv, pipe, _ := setupTestServer(t)
	defer pipe.Stop(context.Background())

	methods := []string{"GET", "PUT", "DELETE", "PATCH"}

	for _, method := range methods {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/ingest", nil)
			w := httptest.NewRecorder()
			srv.handleIngest(w, req)

			if w.Code != http.StatusMethodNotAllowed {
				t.Errorf("expected status %d for %s, got %d", http.StatusMethodNotAllowed, method, w.Code)
			}

			var errResp ErrorResponse
			if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
				t.Fatalf("failed to decode error response: %v", err)
			}

			if errResp.Code != "METHOD_NOT_ALLOWED" {
				t.Errorf("expected error code METHOD_NOT_ALLOWED, got %s", errResp.Code)
			}
		})
	}
}

func TestHandleIngest_InvalidGZIP(t *testing.T) {
	srv, pipe, _ := setupTestServer(t)
	defer pipe.Stop(context.Background())

	body := bytes.NewBuffer([]byte("invalid gzip data"))
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}
}

func TestHandleIngest_InvalidJSON(t *testing.T) {
	srv, pipe, _ := setupTestServer(t)
	defer pipe.Stop(context.Background())

	body := bytes.NewBufferString("invalid json")
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}

	var errResp ErrorResponse
	if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Code != "INVALID_JSON" {
		t.Errorf("expected error code INVALID_JSON, got %s", errResp.Code)
	}
}

func TestHandleIngest_EmptyBody(t *testing.T) {
	srv, pipe, _ := setupTestServer(t)
	defer pipe.Stop(context.Background())

	body := bytes.NewBufferString("")
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}

	var errResp ErrorResponse
	if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Code != "EMPTY_BODY" {
		t.Errorf("expected error code EMPTY_BODY, got %s", errResp.Code)
	}
}

func TestHandleIngest_Concurrent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping concurrent test in short mode")
	}

	srv, pipe, _ := setupTestServer(t)
	defer pipe.Stop(context.Background())

	const numRequests = 10
	done := make(chan bool, numRequests)

	for i := 0; i < numRequests; i++ {
		go func(id int) {
			now := time.Now().UnixMilli()
			events := []event.RawEvent{
				{MatchID: "match-1", TimestampMs: now + int64(id*100), Payload: map[string]any{"id": id}},
			}
			body := createJSONBody(t, events)
			req := httptest.NewRequest("POST", "/ingest", body)
			req.Header.Set("Content-Type", "application/json")

			w := httptest.NewRecorder()
			srv.handleIngest(w, req)

			if w.Code != http.StatusAccepted {
				t.Errorf("request %d: expected status %d, got %d", id, http.StatusAccepted, w.Code)
			}
			done <- true
		}(i)
	}

	for i := 0; i < numRequests; i++ {
		<-done
	}
}

func TestHandleIngest_Ordering_SingleMatch(t *testing.T) {
	srv, pipe, store := setupTestServer(t)
	defer pipe.Stop(context.Background())

	now := time.Now().UnixMilli()
	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: now + 3000, Payload: map[string]any{"seq": 3}},
		{MatchID: "match-1", TimestampMs: now + 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: now + 2000, Payload: map[string]any{"seq": 2}},
	}

	body := createJSONBody(t, events)
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusAccepted {
		t.Fatalf("expected status %d, got %d", http.StatusAccepted, w.Code)
	}

	time.Sleep(300 * time.Millisecond)

	stored, err := store.LoadEvents(context.Background(), "match-1", 0, 0)
	if err != nil {
		t.Fatalf("failed to load events: %v", err)
	}

	if len(stored) != 3 {
		t.Fatalf("expected 3 events, got %d", len(stored))
	}

	for i := 0; i < len(stored)-1; i++ {
		if stored[i].TimestampMs > stored[i+1].TimestampMs {
			t.Errorf("events not sorted: event %d has timestamp %d, event %d has timestamp %d",
				i, stored[i].TimestampMs, i+1, stored[i+1].TimestampMs)
		}
	}

	expectedTimestamps := []int64{now + 1000, now + 2000, now + 3000}
	for i, ev := range stored {
		if ev.TimestampMs != expectedTimestamps[i] {
			t.Errorf("event %d: expected timestamp %d, got %d", i, expectedTimestamps[i], ev.TimestampMs)
		}
	}
}

func TestHandleIngest_Ordering_MultipleMatches(t *testing.T) {
	srv, pipe, store := setupTestServer(t)
	defer pipe.Stop(context.Background())

	now := time.Now().UnixMilli()

	events := []event.RawEvent{
		{MatchID: "match-2", TimestampMs: now + 2000, Payload: map[string]any{"match": "2", "seq": 2}},
		{MatchID: "match-1", TimestampMs: now + 3000, Payload: map[string]any{"match": "1", "seq": 3}},
		{MatchID: "match-1", TimestampMs: now + 1000, Payload: map[string]any{"match": "1", "seq": 1}},
		{MatchID: "match-2", TimestampMs: now + 1000, Payload: map[string]any{"match": "2", "seq": 1}},
		{MatchID: "match-1", TimestampMs: now + 2000, Payload: map[string]any{"match": "1", "seq": 2}},
	}

	body := createJSONBody(t, events)
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusAccepted {
		t.Fatalf("expected status %d, got %d", http.StatusAccepted, w.Code)
	}

	time.Sleep(300 * time.Millisecond)

	match1Events, err := store.LoadEvents(context.Background(), "match-1", 0, 0)
	if err != nil {
		t.Fatalf("failed to load match-1 events: %v", err)
	}
	if len(match1Events) != 3 {
		t.Fatalf("expected 3 events for match-1, got %d", len(match1Events))
	}

	for i := 0; i < len(match1Events)-1; i++ {
		if match1Events[i].TimestampMs > match1Events[i+1].TimestampMs {
			t.Errorf("match-1 events not sorted: event %d has timestamp %d, event %d has timestamp %d",
				i, match1Events[i].TimestampMs, i+1, match1Events[i+1].TimestampMs)
		}
	}

	match2Events, err := store.LoadEvents(context.Background(), "match-2", 0, 0)
	if err != nil {
		t.Fatalf("failed to load match-2 events: %v", err)
	}
	if len(match2Events) != 2 {
		t.Fatalf("expected 2 events for match-2, got %d", len(match2Events))
	}

	for i := 0; i < len(match2Events)-1; i++ {
		if match2Events[i].TimestampMs > match2Events[i+1].TimestampMs {
			t.Errorf("match-2 events not sorted: event %d has timestamp %d, event %d has timestamp %d",
				i, match2Events[i].TimestampMs, i+1, match2Events[i+1].TimestampMs)
		}
	}
}

func TestHandleIngest_Ordering_Complex(t *testing.T) {
	srv, pipe, store := setupTestServer(t)
	defer pipe.Stop(context.Background())

	now := time.Now().UnixMilli()
	events := []event.RawEvent{
		{MatchID: "match-3", TimestampMs: now + 5000, Payload: map[string]any{"seq": 5}},
		{MatchID: "match-1", TimestampMs: now + 5000, Payload: map[string]any{"seq": 5}},
		{MatchID: "match-2", TimestampMs: now + 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: now + 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-3", TimestampMs: now + 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: now + 4000, Payload: map[string]any{"seq": 4}},
		{MatchID: "match-2", TimestampMs: now + 4000, Payload: map[string]any{"seq": 4}},
		{MatchID: "match-1", TimestampMs: now + 2000, Payload: map[string]any{"seq": 2}},
		{MatchID: "match-3", TimestampMs: now + 3000, Payload: map[string]any{"seq": 3}},
		{MatchID: "match-1", TimestampMs: now + 3000, Payload: map[string]any{"seq": 3}},
	}

	body := createJSONBody(t, events)
	req := httptest.NewRequest("POST", "/ingest", body)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.handleIngest(w, req)

	if w.Code != http.StatusAccepted {
		t.Fatalf("expected status %d, got %d", http.StatusAccepted, w.Code)
	}

	time.Sleep(400 * time.Millisecond)

	for _, matchID := range []string{"match-1", "match-2", "match-3"} {
		stored, err := store.LoadEvents(context.Background(), matchID, 0, 0)
		if err != nil {
			t.Fatalf("failed to load events for %s: %v", matchID, err)
		}

		for i := 0; i < len(stored)-1; i++ {
			if stored[i].TimestampMs > stored[i+1].TimestampMs {
				t.Errorf("%s: events not sorted: event %d has timestamp %d, event %d has timestamp %d",
					matchID, i, stored[i].TimestampMs, i+1, stored[i+1].TimestampMs)
			}
		}
	}

	match1Events, _ := store.LoadEvents(context.Background(), "match-1", 0, 0)
	expectedMatch1Timestamps := []int64{now + 1000, now + 2000, now + 3000, now + 4000, now + 5000}
	if len(match1Events) != len(expectedMatch1Timestamps) {
		t.Fatalf("match-1: expected %d events, got %d", len(expectedMatch1Timestamps), len(match1Events))
	}
	for i, ev := range match1Events {
		if ev.TimestampMs != expectedMatch1Timestamps[i] {
			t.Errorf("match-1 event %d: expected timestamp %d, got %d", i, expectedMatch1Timestamps[i], ev.TimestampMs)
		}
	}
}
