package event

import (
	"encoding/json"
	"fmt"
	"time"
)

func BuildEventFromRaw(raw RawEvent, arrivalTime time.Time) (*Event, error) {
	if raw.MatchID == "" {
		return nil, fmt.Errorf("missing match_id")
	}
	if raw.TimestampMs <= 0 {
		return nil, fmt.Errorf("invalid timestamp_ms")
	}

	if arrivalTime.IsZero() {
		arrivalTime = time.Now().UTC()
	}

	payloadBytes, err := json.Marshal(raw.Payload)
	if err != nil {
		return nil, fmt.Errorf("encode payload as json: %w", err)
	}

	tsTime := timeFromUnixMillis(raw.TimestampMs)
	arrivalMs := timeToUnixMillis(arrivalTime)

	ev := &Event{
		MatchID:         raw.MatchID,
		TimestampMs:     raw.TimestampMs,
		TimestampTime:   tsTime,
		ArrivalTimeMs:   arrivalMs,
		ArrivalTimeTime: arrivalTime,
		PayloadBytes:    payloadBytes,
	}

	return ev, nil
}

func (e *Event) DecodePayloadToMap() (map[string]any, error) {
	if len(e.PayloadBytes) == 0 {
		return map[string]any{}, nil
	}

	var m map[string]any
	if err := json.Unmarshal(e.PayloadBytes, &m); err != nil {
		return nil, fmt.Errorf("decode json payload: %w", err)
	}
	return m, nil
}
