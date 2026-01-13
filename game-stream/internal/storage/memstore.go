package storage

import (
	"context"
	"sort"
	"sync"

	"pulsestream/internal/event"
)

type InMemoryStore struct {
	mu     sync.RWMutex
	events map[string][]*event.Event
}

func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{
		events: make(map[string][]*event.Event),
	}
}

func (s *InMemoryStore) SaveEvent(ctx context.Context, ev *event.Event) error {
	if ev == nil {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	list := s.events[ev.MatchID]
	list = append(list, ev)
	s.events[ev.MatchID] = list

	return nil
}

func (s *InMemoryStore) LoadEvents(ctx context.Context, matchID string, fromTimestampMs, toTimestampMs int64) ([]*event.Event, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list, ok := s.events[matchID]
	if !ok || len(list) == 0 {
		return nil, nil
	}

	res := make([]*event.Event, 0, len(list))

	for _, ev := range list {
		ts := ev.TimestampMs
		if ts < fromTimestampMs {
			continue
		}
		if toTimestampMs > 0 && ts >= toTimestampMs {
			continue
		}
		res = append(res, ev)
	}

	if len(res) > 0 {
		sort.Slice(res, func(i, j int) bool {
			return res[i].TimestampMs < res[j].TimestampMs
		})
	}

	return res, nil
}
