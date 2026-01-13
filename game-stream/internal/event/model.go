package event

import (
	"time"

	pb "pulsestream/api/gen/pulsestream/v1"
)

type RawEvent struct {
	MatchID     string         `json:"match_id"`
	TimestampMs int64          `json:"timestamp"`
	Payload     map[string]any `json:"payload"`
}

type Event struct {
	MatchID       string
	TimestampMs   int64
	TimestampTime time.Time

	ArrivalTimeMs   int64
	ArrivalTimeTime time.Time

	PayloadBytes []byte
}

func (e *Event) ToProto() *pb.Event {
	if e == nil {
		return nil
	}

	return &pb.Event{
		MatchId:       e.MatchID,
		TimestampMs:   e.TimestampMs,
		ArrivalTimeMs: e.ArrivalTimeMs,
		Payload:       e.PayloadBytes,
	}
}

func FromProto(p *pb.Event) *Event {
	if p == nil {
		return nil
	}

	ts := timeFromUnixMillis(p.GetTimestampMs())
	arrival := timeFromUnixMillis(p.GetArrivalTimeMs())

	return &Event{
		MatchID:         p.GetMatchId(),
		TimestampMs:     p.GetTimestampMs(),
		TimestampTime:   ts,
		ArrivalTimeMs:   p.GetArrivalTimeMs(),
		ArrivalTimeTime: arrival,
		PayloadBytes:    p.GetPayload(),
	}
}

func timeFromUnixMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	sec := ms / 1000
	nsec := (ms % 1000) * int64(time.Millisecond)
	return time.Unix(sec, nsec).UTC()
}

func timeToUnixMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano() / int64(time.Millisecond)
}
