//go:build integration
// +build integration

package pipeline

import (
	"context"
	"testing"
	"time"

	"pulsestream/internal/event"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
)

func TestPipelineEndToEnd(t *testing.T) {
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
	defer pipe.Stop(context.Background())

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1"})

	events := []event.RawEvent{
		{MatchID: "match-1", TimestampMs: 1000, Payload: map[string]any{"seq": 1}},
		{MatchID: "match-1", TimestampMs: 2000, Payload: map[string]any{"seq": 2}},
	}

	if err := pipe.Ingest(events); err != nil {
		t.Fatalf("failed to ingest: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	stored, err := store.LoadEvents(context.Background(), "match-1", 0, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(stored) != 2 {
		t.Errorf("expected 2 events in storage, got %d", len(stored))
	}

	received := 0
	for received < 2 {
		select {
		case ev := <-sub.Events:
			if ev.MatchID != "match-1" {
				t.Errorf("expected match-1, got %s", ev.MatchID)
			}
			received++
		case <-time.After(1 * time.Second):
			t.Fatalf("timeout waiting for events, received %d/2", received)
		}
	}
}

func TestPipelineEndToEnd_MultipleMatches(t *testing.T) {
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
	defer pipe.Stop(context.Background())

	sub1 := hub.NewSubscriber()
	sub2 := hub.NewSubscriber()
	hub.Subscribe(sub1.ID, []string{"match-1"})
	hub.Subscribe(sub2.ID, []string{"match-2"})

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
			t.Fatalf("unexpected error for %s: %v", matchID, err)
		}
		if len(stored) != 2 {
			t.Errorf("expected 2 events for %s, got %d", matchID, len(stored))
		}
	}
}
