package storage

import (
	"context"

	"pulsestream/internal/event"
)

type ObjectStore interface {
	SaveEvent(ctx context.Context, ev *event.Event) error
	LoadEvents(ctx context.Context, matchID string, fromTimestampMs, toTimestampMs int64) ([]*event.Event, error)
}
