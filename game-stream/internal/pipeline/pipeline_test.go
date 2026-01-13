package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	"pulsestream/internal/event"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
)

func setupTestPipeline(t *testing.T) (*Pipeline, storage.ObjectStore, *pubsub.Hub) {
	store := storage.NewInMemoryStore()
	hub := pubsub.NewHub(pubsub.Config{SubscriberQueueSize: 100})
	pipe := NewPipeline(
		context.Background(),
		Config{
			IngestBufferSize: 100,
			WorkerBufferSize: 10,
		},
		store,
		hub,
	)
	return pipe, store, hub
}

func TestOrdering(t *testing.T) {
	pipe, store, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: 2000, Payload: map[string]any{"seq": 2}},
		{MatchID: "match-1", TimestampMs: 3000, Payload: map[string]any{"seq": 3}},
	}

	if err := pipe.Ingest(events); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	stored, err := store.LoadEvents(context.Background(), "match-1", 0, 0)
	if err != nil {
		t.Fatalf("failed to load events: %v", err)
	}

	if len(stored) != 3 {
		t.Fatalf("expected 3 events, got %d", len(stored))
	}

	for i, ev := range stored {
		expected := int64((i + 1) * 1000)
		if ev.TimestampMs != expected {
			t.Errorf("event %d: expected timestamp %d, got %d", i, expected, ev.TimestampMs)
		}
	}
}

func TestOrdering_MultipleMatches(t *testing.T) {
	pipe, store, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-2", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: 2000, Payload: map[string]any{"seq": 2}},
		{MatchID: "match-2", TimestampMs: 2000, Payload: map[string]any{"seq": 2}},
	}

	if err := pipe.Ingest(events); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	for _, matchID := range []string{"match-1", "match-2"} {
		stored, err := store.LoadEvents(context.Background(), matchID, 0, 0)
		if err != nil {
			t.Fatalf("failed to load events for %s: %v", matchID, err)
		}

		if len(stored) != 2 {
			t.Errorf("expected 2 events for %s, got %d", matchID, len(stored))
		}
	}
}

func TestGracefulShutdown(t *testing.T) {
	pipe, store, _ := setupTestPipeline(t)

	events := make([]event.RawEvent, 10)
	for i := 0; i < 10; i++ {
		events[i] = event.RawEvent{
			MatchID:     "match-1",
			TimestampMs: int64(1000 + i*100),
			Payload:     map[string]any{"seq": i},
		}
	}

	if err := pipe.Ingest(events); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()

	done := make(chan struct{})
	go func() {
		pipe.Stop(shutdownCtx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown timed out")
	}

	stored, err := store.LoadEvents(context.Background(), "match-1", 0, 0)
	if err != nil {
		t.Fatalf("failed to load events: %v", err)
	}

	if len(stored) < 10 {
		t.Errorf("expected at least 10 events after shutdown, got %d", len(stored))
	}
}

func TestIngest_BackPressure(t *testing.T) {
	store := storage.NewInMemoryStore()
	hub := pubsub.NewHub(pubsub.Config{SubscriberQueueSize: 100})
	pipe := NewPipeline(
		context.Background(),
		Config{
			IngestBufferSize: 2,
			WorkerBufferSize: 10,
		},
		store,
		hub,
	)
	defer pipe.Stop(context.Background())

	events := make([]event.RawEvent, 5)
	for i := 0; i < 5; i++ {
		events[i] = event.RawEvent{
			MatchID:     "match-1",
			TimestampMs: int64(1000 + i),
			Payload:     map[string]any{"seq": i},
		}
	}

	err := pipe.Ingest(events)
	if err == nil {
		t.Error("expected error when ingest channel is full, got nil")
	}
}

func TestWorkerCreation_Race(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping race test in short mode")
	}

	pipe, _, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	const numGoroutines = 10
	const eventsPerGoroutine = 10

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()
			events := make([]event.RawEvent, eventsPerGoroutine)
			for j := 0; j < eventsPerGoroutine; j++ {
				events[j] = event.RawEvent{
					MatchID:     "match-1",
					TimestampMs: int64(1000 + id*eventsPerGoroutine + j),
					Payload:     map[string]any{"id": id, "seq": j},
				}
			}
			pipe.Ingest(events)
		}(i)
	}

	wg.Wait()

	time.Sleep(200 * time.Millisecond)
}

func TestWorkerEviction(t *testing.T) {
	pipe, _, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	pipe.workerTTL = 100 * time.Millisecond
	pipe.startWorkerEviction()

	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
	}
	pipe.Ingest(events)

	time.Sleep(50 * time.Millisecond)

	pipe.mu.RLock()
	_, exists := pipe.workers["match-1"]
	pipe.mu.RUnlock()

	if !exists {
		t.Fatal("expected worker to exist")
	}

	time.Sleep(200 * time.Millisecond)

	pipe.evictInactiveWorkers()

	pipe.mu.RLock()
	_, exists = pipe.workers["match-1"]
	pipe.mu.RUnlock()

	if exists {
		t.Error("expected worker to be evicted after TTL")
	}
}

func TestWorkerEviction_ActiveWorkerNotEvicted(t *testing.T) {
	pipe, _, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	pipe.workerTTL = 200 * time.Millisecond
	pipe.startWorkerEviction()

	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
	}
	pipe.Ingest(events)

	time.Sleep(100 * time.Millisecond)

	events = []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 2000, Payload: map[string]any{"seq": 2}},
	}
	pipe.Ingest(events)

	time.Sleep(100 * time.Millisecond)

	events = []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 3000, Payload: map[string]any{"seq": 3}},
	}
	pipe.Ingest(events)

	time.Sleep(100 * time.Millisecond)

	pipe.evictInactiveWorkers()

	pipe.mu.RLock()
	_, exists := pipe.workers["match-1"]
	pipe.mu.RUnlock()

	if !exists {
		t.Error("expected active worker to not be evicted")
	}
}

func TestDoubleCheckLocking(t *testing.T) {
	pipe, _, _ := setupTestPipeline(t)
	defer pipe.Stop(context.Background())

	const numGoroutines = 10
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	workers := make([]*matchWorker, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()
			workers[id] = pipe.getOrCreateWorker("match-1", 10)
		}(i)
	}

	wg.Wait()

	firstWorker := workers[0]
	for i := 1; i < numGoroutines; i++ {
		if workers[i] != firstWorker {
			t.Errorf("expected all workers to be the same instance, got different at index %d", i)
		}
	}
}
