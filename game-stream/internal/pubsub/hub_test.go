package pubsub

import (
	"context"
	"sync"
	"testing"
	"time"

	"pulsestream/internal/event"
)

func TestSlowSubscriber(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 2})

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1"})

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		ev := &event.Event{
			MatchID:      "match-1",
			TimestampMs:  int64(1000 + i*100),
			PayloadBytes: []byte(`{"seq": ` + string(rune(i)) + `}`),
		}
		hub.PublishRealTime(ctx, ev)
	}

	time.Sleep(50 * time.Millisecond)

	hub.mu.RLock()
	_, exists := hub.subscribers[sub.ID]
	hub.mu.RUnlock()

	if exists {
		t.Error("expected slow subscriber to be dropped, but it still exists")
	}
}

func TestSubscribeUnsubscribe(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	sub := hub.NewSubscriber()

	hub.Subscribe(sub.ID, []string{"match-1", "match-2"})

	hub.mu.RLock()
	match1Subs := hub.matchSubs["match-1"]
	match2Subs := hub.matchSubs["match-2"]
	hub.mu.RUnlock()

	if len(match1Subs) != 1 || len(match2Subs) != 1 {
		t.Errorf("expected 1 subscriber for each match, got match-1: %d, match-2: %d", len(match1Subs), len(match2Subs))
	}

	hub.Unsubscribe(sub.ID, []string{"match-1"})

	hub.mu.RLock()
	match1Subs = hub.matchSubs["match-1"]
	match2Subs = hub.matchSubs["match-2"]
	hub.mu.RUnlock()

	if len(match1Subs) != 0 {
		t.Errorf("expected 0 subscribers for match-1 after unsubscribe, got %d", len(match1Subs))
	}
	if len(match2Subs) != 1 {
		t.Errorf("expected 1 subscriber for match-2, got %d", len(match2Subs))
	}
}

func TestPublishRealTime_MultipleSubscribers(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	const numSubs = 5
	subs := make([]*Subscriber, numSubs)
	for i := 0; i < numSubs; i++ {
		subs[i] = hub.NewSubscriber()
		hub.Subscribe(subs[i].ID, []string{"match-1"})
	}

	ev := &event.Event{
		MatchID:      "match-1",
		TimestampMs:  1000,
		PayloadBytes: []byte(`{"test": "data"}`),
	}

	hub.PublishRealTime(context.Background(), ev)

	time.Sleep(50 * time.Millisecond)

	received := 0
	for _, sub := range subs {
		select {
		case <-sub.Events:
			received++
		default:
		}
	}

	if received != numSubs {
		t.Errorf("expected %d subscribers to receive event, got %d", numSubs, received)
	}
}

func TestPublishRealTime_NoSubscribers(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	ev := &event.Event{
		MatchID:      "match-1",
		TimestampMs:  1000,
		PayloadBytes: []byte(`{"test": "data"}`),
	}

	hub.PublishRealTime(context.Background(), ev)
}

func TestPublishRealTime_ConcurrentSubscribeUnsubscribe(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping concurrent test in short mode")
	}

	hub := NewHub(Config{SubscriberQueueSize: 100})

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1"})

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			ev := &event.Event{
				MatchID:      "match-1",
				TimestampMs:  int64(1000 + i),
				PayloadBytes: []byte(`{"seq": ` + string(rune(i)) + `}`),
			}
			hub.PublishRealTime(context.Background(), ev)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			hub.Unsubscribe(sub.ID, []string{"match-1"})
			hub.Subscribe(sub.ID, []string{"match-1"})
		}
	}()

	wg.Wait()

}

func TestPublishRealTime_DuringUnsubscribe(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1"})

	done := make(chan bool)
	go func() {
		for i := 0; i < 10; i++ {
			ev := &event.Event{
				MatchID:      "match-1",
				TimestampMs:  int64(1000 + i),
				PayloadBytes: []byte(`{"seq": ` + string(rune(i)) + `}`),
			}
			hub.PublishRealTime(context.Background(), ev)
		}
		done <- true
	}()

	time.Sleep(10 * time.Millisecond)
	hub.Unsubscribe(sub.ID, []string{"match-1"})

	<-done

}

func TestRemoveSubscriber(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1", "match-2"})

	hub.mu.RLock()
	_, exists := hub.subscribers[sub.ID]
	hub.mu.RUnlock()

	if !exists {
		t.Fatal("expected subscriber to exist")
	}

	hub.RemoveSubscriber(sub.ID)

	hub.mu.RLock()
	_, exists = hub.subscribers[sub.ID]
	match1Subs := hub.matchSubs["match-1"]
	match2Subs := hub.matchSubs["match-2"]
	hub.mu.RUnlock()

	if exists {
		t.Error("expected subscriber to be removed")
	}

	if len(match1Subs) != 0 {
		t.Errorf("expected 0 subscribers for match-1, got %d", len(match1Subs))
	}

	if len(match2Subs) != 0 {
		t.Errorf("expected 0 subscribers for match-2, got %d", len(match2Subs))
	}
}

func TestPublishRealTime_SubscriberQueueExactlyFull(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 3})

	sub := hub.NewSubscriber()
	hub.Subscribe(sub.ID, []string{"match-1"})

	for i := 0; i < 3; i++ {
		ev := &event.Event{
			MatchID:      "match-1",
			TimestampMs:  int64(1000 + i),
			PayloadBytes: []byte(`{"seq": ` + string(rune(i)) + `}`),
		}
		hub.PublishRealTime(context.Background(), ev)
	}

	hub.mu.RLock()
	_, exists := hub.subscribers[sub.ID]
	hub.mu.RUnlock()

	if !exists {
		t.Error("expected subscriber to exist when queue is exactly full")
	}

	ev := &event.Event{
		MatchID:      "match-1",
		TimestampMs:  4000,
		PayloadBytes: []byte(`{"seq": 4}`),
	}
	hub.PublishRealTime(context.Background(), ev)

	time.Sleep(10 * time.Millisecond)

	hub.mu.RLock()
	_, exists = hub.subscribers[sub.ID]
	hub.mu.RUnlock()

	if exists {
		t.Error("expected subscriber to be dropped when queue is full")
	}
}

func TestNewSubscriber(t *testing.T) {
	hub := NewHub(Config{SubscriberQueueSize: 100})

	sub1 := hub.NewSubscriber()
	sub2 := hub.NewSubscriber()

	if sub1.ID == sub2.ID {
		t.Error("expected different subscriber IDs")
	}

	hub.mu.RLock()
	_, exists1 := hub.subscribers[sub1.ID]
	_, exists2 := hub.subscribers[sub2.ID]
	hub.mu.RUnlock()

	if !exists1 || !exists2 {
		t.Error("expected both subscribers to exist")
	}
}
