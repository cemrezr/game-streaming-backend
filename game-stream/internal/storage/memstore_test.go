package storage

import (
	"context"
	"sync"
	"testing"

	"pulsestream/internal/event"
)

func TestSaveEvent(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	ev := &event.Event{
		MatchID:      "match-1",
		TimestampMs:  1000,
		PayloadBytes: []byte(`{"test": "data"}`),
	}

	if err := store.SaveEvent(ctx, ev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	events, err := store.LoadEvents(ctx, "match-1", 0, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}

	if events[0].MatchID != "match-1" {
		t.Errorf("expected match-1, got %s", events[0].MatchID)
	}

	if events[0].TimestampMs != 1000 {
		t.Errorf("expected timestamp 1000, got %d", events[0].TimestampMs)
	}
}

func TestReplay(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	matchID := "match-1"

	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
		{MatchID: matchID, TimestampMs: 3000, PayloadBytes: []byte(`{"seq": 3}`)},
		{MatchID: matchID, TimestampMs: 4000, PayloadBytes: []byte(`{"seq": 4}`)},
		{MatchID: matchID, TimestampMs: 5000, PayloadBytes: []byte(`{"seq": 5}`)},
	}

	for _, ev := range events {
		if err := store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	replayed, err := store.LoadEvents(ctx, matchID, 2000, 4000)
	if err != nil {
		t.Fatalf("failed to load events: %v", err)
	}

	if len(replayed) != 2 {
		t.Fatalf("expected 2 events in range [2000, 4000), got %d", len(replayed))
	}

	if replayed[0].TimestampMs != 2000 {
		t.Errorf("expected first event timestamp 2000, got %d", replayed[0].TimestampMs)
	}
	if replayed[1].TimestampMs != 3000 {
		t.Errorf("expected second event timestamp 3000, got %d", replayed[1].TimestampMs)
	}

	all, err := store.LoadEvents(ctx, matchID, 0, 0)
	if err != nil {
		t.Fatalf("failed to load all events: %v", err)
	}

	if len(all) != 5 {
		t.Fatalf("expected 5 events, got %d", len(all))
	}

	for i, ev := range all {
		expected := int64((i + 1) * 1000)
		if ev.TimestampMs != expected {
			t.Errorf("event %d: expected timestamp %d, got %d", i, expected, ev.TimestampMs)
		}
	}
}

func TestReplayEmptyMatch(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	events, err := store.LoadEvents(ctx, "non-existent", 0, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(events) != 0 {
		t.Errorf("expected empty result for non-existent match, got %d events", len(events))
	}
}

func TestLoadEvents_InvalidRange(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	matchID := "match-1"

	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
	}

	for _, ev := range events {
		if err := store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	result, err := store.LoadEvents(ctx, matchID, 3000, 1000)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(result) != 0 {
		t.Errorf("expected empty result for invalid range, got %d events", len(result))
	}
}

func TestLoadEvents_NoUpperBound(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	matchID := "match-1"

	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
		{MatchID: matchID, TimestampMs: 3000, PayloadBytes: []byte(`{"seq": 3}`)},
	}

	for _, ev := range events {
		if err := store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	result, err := store.LoadEvents(ctx, matchID, 2000, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(result) != 2 {
		t.Fatalf("expected 2 events, got %d", len(result))
	}

	if result[0].TimestampMs != 2000 {
		t.Errorf("expected first event timestamp 2000, got %d", result[0].TimestampMs)
	}
	if result[1].TimestampMs != 3000 {
		t.Errorf("expected second event timestamp 3000, got %d", result[1].TimestampMs)
	}
}

func TestSaveEvent_NilEvent(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	if err := store.SaveEvent(ctx, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	events, err := store.LoadEvents(ctx, "match-1", 0, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(events) != 0 {
		t.Errorf("expected no events, got %d", len(events))
	}
}

func TestConcurrentSaveLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping concurrent test in short mode")
	}

	store := NewInMemoryStore()
	ctx := context.Background()

	matchID := "match-1"
	const numGoroutines = 10
	const eventsPerGoroutine = 10

	var wg sync.WaitGroup
	wg.Add(numGoroutines * 2)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < eventsPerGoroutine; j++ {
				ev := &event.Event{
					MatchID:      matchID,
					TimestampMs:  int64(id*eventsPerGoroutine + j),
					PayloadBytes: []byte(`{"id": ` + string(rune(id)) + `, "seq": ` + string(rune(j)) + `}`),
				}
				if err := store.SaveEvent(ctx, ev); err != nil {
					t.Errorf("failed to save event: %v", err)
				}
			}
		}(i)
	}

	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			_, err := store.LoadEvents(ctx, matchID, 0, 0)
			if err != nil {
				t.Errorf("failed to load events: %v", err)
			}
		}()
	}

	wg.Wait()

	events, err := store.LoadEvents(ctx, matchID, 0, 0)
	if err != nil {
		t.Fatalf("failed to load events: %v", err)
	}

	expectedCount := numGoroutines * eventsPerGoroutine
	if len(events) != expectedCount {
		t.Errorf("expected %d events, got %d", expectedCount, len(events))
	}
}

func TestLoadEvents_MultipleMatches(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	matches := []string{"match-1", "match-2", "match-3"}
	for _, matchID := range matches {
		for i := 0; i < 3; i++ {
			ev := &event.Event{
				MatchID:      matchID,
				TimestampMs:  int64(1000 + i*100),
				PayloadBytes: []byte(`{"seq": ` + string(rune(i)) + `}`),
			}
			if err := store.SaveEvent(ctx, ev); err != nil {
				t.Fatalf("failed to save event: %v", err)
			}
		}
	}

	for _, matchID := range matches {
		events, err := store.LoadEvents(ctx, matchID, 0, 0)
		if err != nil {
			t.Fatalf("failed to load events for %s: %v", matchID, err)
		}

		if len(events) != 3 {
			t.Errorf("expected 3 events for %s, got %d", matchID, len(events))
		}
	}
}
