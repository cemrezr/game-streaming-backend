package pubsub

import (
	"context"
	"log"
	"strconv"
	"sync"

	"pulsestream/internal/event"
	"pulsestream/internal/metrics"
)

type Config struct {
	SubscriberQueueSize int
}

type Subscriber struct {
	ID string

	Events <-chan *event.Event

	ch chan *event.Event
}

type Hub struct {
	cfg Config

	mu sync.RWMutex

	subscribers map[string]*Subscriber

	matchSubs map[string]map[string]*Subscriber

	nextID int64
}

func NewHub(cfg Config) *Hub {
	if cfg.SubscriberQueueSize <= 0 {
		cfg.SubscriberQueueSize = 256
	}
	return &Hub{
		cfg:         cfg,
		subscribers: make(map[string]*Subscriber),
		matchSubs:   make(map[string]map[string]*Subscriber),
	}
}

func (h *Hub) NewSubscriber() *Subscriber {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.nextID++
	id := h.nextID

	ch := make(chan *event.Event, h.cfg.SubscriberQueueSize)
	sub := &Subscriber{
		ID:     formatSubscriberID(id),
		Events: ch,
		ch:     ch,
	}

	h.subscribers[sub.ID] = sub
	metrics.ActiveSubscribers.Inc()
	return sub
}

func (h *Hub) RemoveSubscriber(subID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	sub, ok := h.subscribers[subID]
	if !ok {
		return
	}

	for matchID, subs := range h.matchSubs {
		if _, exists := subs[subID]; exists {
			delete(subs, subID)
			if len(subs) == 0 {
				delete(h.matchSubs, matchID)
			}
		}
	}

	delete(h.subscribers, subID)

	close(sub.ch)
	metrics.ActiveSubscribers.Dec()
}

func (h *Hub) Subscribe(subID string, matchIDs []string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	sub, ok := h.subscribers[subID]
	if !ok {
		return
	}

	for _, matchID := range matchIDs {
		if matchID == "" {
			continue
		}
		subs, ok := h.matchSubs[matchID]
		if !ok {
			subs = make(map[string]*Subscriber)
			h.matchSubs[matchID] = subs
		}
		subs[sub.ID] = sub
	}
}

func (h *Hub) Unsubscribe(subID string, matchIDs []string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, matchID := range matchIDs {
		if matchID == "" {
			continue
		}
		subs, ok := h.matchSubs[matchID]
		if !ok {
			continue
		}
		delete(subs, subID)
		if len(subs) == 0 {
			delete(h.matchSubs, matchID)
		}
	}
}

func (h *Hub) PublishRealTime(ctx context.Context, ev *event.Event) {
	if ev == nil {
		return
	}

	h.mu.RLock()
	subsForMatch, ok := h.matchSubs[ev.MatchID]
	if !ok || len(subsForMatch) == 0 {
		h.mu.RUnlock()
		return
	}
	snapshot := make([]*Subscriber, 0, len(subsForMatch))
	for _, sub := range subsForMatch {
		if _, exists := h.subscribers[sub.ID]; exists {
			snapshot = append(snapshot, sub)
		}
	}
	h.mu.RUnlock()

	if len(snapshot) == 0 {
		return
	}

	for _, sub := range snapshot {
		func(sub *Subscriber) {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("hub: panic while sending to %s: %v\n", sub.ID, r)
					metrics.DroppedSubscribers.Inc()
					h.RemoveSubscriber(sub.ID)
				}
			}()

			select {
			case <-ctx.Done():
				return
			case sub.ch <- ev:
				metrics.EventsDelivered.WithLabelValues(ev.MatchID).Inc()
			default:
				log.Printf("hub: subscriber %s is too slow, dropping\n", sub.ID)
				metrics.DroppedSubscribers.Inc()
				h.RemoveSubscriber(sub.ID)
			}
		}(sub)
	}
}

func formatSubscriberID(id int64) string {
	return "sub-" + strconv.FormatInt(id, 10)
}
