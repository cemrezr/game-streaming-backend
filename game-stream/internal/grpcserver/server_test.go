package grpcserver

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "pulsestream/api/gen/pulsestream/v1"
	"pulsestream/internal/event"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
)

const bufSize = 1024 * 1024

func setupTestServer(t *testing.T) (*Server, *bufconn.Listener, func()) {
	store := storage.NewInMemoryStore()
	hub := pubsub.NewHub(pubsub.Config{SubscriberQueueSize: 100})
	srv := NewServer(Config{Addr: ":50051"}, store, hub)

	lis := bufconn.Listen(bufSize)

	go func() {
		if err := srv.grpc.Serve(lis); err != nil {
			t.Logf("server error: %v", err)
		}
	}()

	cleanup := func() {
		srv.Stop()
		lis.Close()
	}

	return srv, lis, cleanup
}

func dialTestServer(ctx context.Context, lis *bufconn.Listener) (*grpc.ClientConn, error) {
	return grpc.DialContext(ctx, "bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
}

func TestStreamEvents_Subscribe(t *testing.T) {
	_, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	// Subscribe to match
	subscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"match-1"},
			},
		},
	}

	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}

	ack := msg.GetAck()
	if ack == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	if ack.Message == "" {
		t.Error("ack message is empty")
	}

	stream.CloseSend()
}

func TestStreamEvents_Unsubscribe(t *testing.T) {
	_, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	subscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"match-1"},
			},
		},
	}
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive subscribe ack: %v", err)
	}

	unsubscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Unsubscribe{
			Unsubscribe: &pb.UnsubscribeRequest{
				MatchIds: []string{"match-1"},
			},
		},
	}
	if err := stream.Send(unsubscribeReq); err != nil {
		t.Fatalf("failed to send unsubscribe: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive unsubscribe ack: %v", err)
	}

	ack := msg.GetAck()
	if ack == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	stream.CloseSend()
}

func TestStreamEvents_DynamicSubscribeUnsubscribe(t *testing.T) {
	_, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	subscribe1 := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"match-1"},
			},
		},
	}
	if err := stream.Send(subscribe1); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}
	if msg.GetAck() == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	subscribe2 := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"match-2"},
			},
		},
	}
	if err := stream.Send(subscribe2); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	msg, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}
	if msg.GetAck() == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	unsubscribe := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Unsubscribe{
			Unsubscribe: &pb.UnsubscribeRequest{
				MatchIds: []string{"match-1"},
			},
		},
	}
	if err := stream.Send(unsubscribe); err != nil {
		t.Fatalf("failed to send unsubscribe: %v", err)
	}

	msg, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}
	if msg.GetAck() == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	stream.CloseSend()
}

func TestStreamEvents_Replay(t *testing.T) {
	srv, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	matchID := "replay-match"
	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
		{MatchID: matchID, TimestampMs: 3000, PayloadBytes: []byte(`{"seq": 3}`)},
	}

	for _, ev := range events {
		if err := srv.store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	replayReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Replay{
			Replay: &pb.ReplayRequest{
				MatchId:         matchID,
				FromTimestampMs: 0,
				ToTimestampMs:   0,
			},
		},
	}

	if err := stream.Send(replayReq); err != nil {
		t.Fatalf("failed to send replay: %v", err)
	}

	received := 0
	for received < 3 {
		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("failed to receive replay event: %v", err)
		}

		eventMsg := msg.GetEvent()
		if eventMsg != nil {
			if eventMsg.Source != pb.EventMessage_SOURCE_REPLAY {
				t.Errorf("expected SOURCE_REPLAY, got %v", eventMsg.Source)
			}
			if eventMsg.Event.MatchId != matchID {
				t.Errorf("expected match_id %s, got %s", matchID, eventMsg.Event.MatchId)
			}
			received++
		} else if msg.GetAck() != nil {
			break
		}
	}

	if received != 3 {
		t.Errorf("expected 3 replay events, got %d", received)
	}

	stream.CloseSend()
}

func TestStreamEvents_ReplayWithTimeRange(t *testing.T) {
	srv, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	matchID := "replay-range-match"
	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
		{MatchID: matchID, TimestampMs: 3000, PayloadBytes: []byte(`{"seq": 3}`)},
		{MatchID: matchID, TimestampMs: 4000, PayloadBytes: []byte(`{"seq": 4}`)},
	}

	for _, ev := range events {
		if err := srv.store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	replayReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Replay{
			Replay: &pb.ReplayRequest{
				MatchId:         matchID,
				FromTimestampMs: 2000,
				ToTimestampMs:   4000,
			},
		},
	}

	if err := stream.Send(replayReq); err != nil {
		t.Fatalf("failed to send replay: %v", err)
	}

	received := 0
	for received < 2 {
		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("failed to receive replay event: %v", err)
		}

		eventMsg := msg.GetEvent()
		if eventMsg != nil {
			if eventMsg.Source != pb.EventMessage_SOURCE_REPLAY {
				t.Errorf("expected SOURCE_REPLAY, got %v", eventMsg.Source)
			}
			received++
		} else if msg.GetAck() != nil {
			break
		}
	}

	if received != 2 {
		t.Errorf("expected 2 replay events, got %d", received)
	}

	stream.CloseSend()
}

func TestStreamEvents_ReplayNonExistentMatch(t *testing.T) {
	_, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	replayReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Replay{
			Replay: &pb.ReplayRequest{
				MatchId:         "non-existent",
				FromTimestampMs: 0,
			},
		},
	}

	if err := stream.Send(replayReq); err != nil {
		t.Fatalf("failed to send replay: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}

	ack := msg.GetAck()
	if ack == nil {
		t.Fatalf("expected ack for non-existent match, got %v", msg)
	}

	stream.CloseSend()
}

func TestStreamEvents_RealTimeDelivery(t *testing.T) {
	srv, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	subscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"realtime-match"},
			},
		},
	}
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive subscribe ack: %v", err)
	}

	matchID := "realtime-match"
	now := time.Now()
	ev := &event.Event{
		MatchID:         matchID,
		TimestampMs:     now.UnixMilli(),
		TimestampTime:   now,
		ArrivalTimeMs:   now.UnixMilli(),
		ArrivalTimeTime: now,
		PayloadBytes:    []byte(`{"test": "realtime"}`),
	}

	srv.hub.PublishRealTime(ctx, ev)

	timeout := time.After(2 * time.Second)
	received := false
	for !received {
		select {
		case <-timeout:
			t.Fatal("timeout waiting for realtime event")
		default:
			msg, err := stream.Recv()
			if err != nil {
				t.Fatalf("failed to receive realtime event: %v", err)
			}

			eventMsg := msg.GetEvent()
			if eventMsg != nil {
				if eventMsg.Source != pb.EventMessage_SOURCE_REALTIME {
					t.Errorf("expected SOURCE_REALTIME, got %v", eventMsg.Source)
				}
				if eventMsg.Event.MatchId != matchID {
					t.Errorf("expected match_id %s, got %s", matchID, eventMsg.Event.MatchId)
				}
				received = true
			}
		}
	}

	stream.CloseSend()
}

func TestStreamEvents_SubscribeReplayRealTime(t *testing.T) {
	srv, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	matchID := "combined-match"
	events := []*event.Event{
		{MatchID: matchID, TimestampMs: 1000, PayloadBytes: []byte(`{"seq": 1}`)},
		{MatchID: matchID, TimestampMs: 2000, PayloadBytes: []byte(`{"seq": 2}`)},
	}

	for _, ev := range events {
		if err := srv.store.SaveEvent(ctx, ev); err != nil {
			t.Fatalf("failed to save event: %v", err)
		}
	}

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	subscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{matchID},
			},
		},
	}
	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive subscribe ack: %v", err)
	}

	replayReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Replay{
			Replay: &pb.ReplayRequest{
				MatchId:         matchID,
				FromTimestampMs: 0,
			},
		},
	}
	if err := stream.Send(replayReq); err != nil {
		t.Fatalf("failed to send replay: %v", err)
	}

	replayCount := 0
	replayAckReceived := false
	for !replayAckReceived {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive replay event: %v", err)
		}

		eventMsg := msg.GetEvent()
		if eventMsg != nil {
			if eventMsg.Source != pb.EventMessage_SOURCE_REPLAY {
				t.Errorf("expected SOURCE_REPLAY, got %v", eventMsg.Source)
			}
			replayCount++
		} else if msg.GetAck() != nil {
			replayAckReceived = true
		}
	}

	if replayCount != 2 {
		t.Errorf("expected 2 replay events, got %d", replayCount)
	}

	now := time.Now()
	realtimeEv := &event.Event{
		MatchID:         matchID,
		TimestampMs:     now.UnixMilli(),
		TimestampTime:   now,
		ArrivalTimeMs:   now.UnixMilli(),
		ArrivalTimeTime: now,
		PayloadBytes:    []byte(`{"seq": 3}`),
	}
	srv.hub.PublishRealTime(ctx, realtimeEv)

	realtimeReceived := false
	timeout := time.After(2 * time.Second)
	for !realtimeReceived {
		select {
		case <-timeout:
			t.Fatal("timeout waiting for realtime event")
		default:
			msg, err := stream.Recv()
			if err != nil {
				t.Fatalf("failed to receive realtime event: %v", err)
			}

			eventMsg := msg.GetEvent()
			if eventMsg != nil {
				if eventMsg.Source != pb.EventMessage_SOURCE_REALTIME {
					t.Errorf("expected SOURCE_REALTIME, got %v", eventMsg.Source)
				}
				realtimeReceived = true
			}
		}
	}

	stream.CloseSend()
}

func TestStreamEvents_ErrorHandling(t *testing.T) {
	tests := []struct {
		name    string
		message *pb.ClientMessage
		wantErr bool
		errCode string
	}{
		{
			name: "empty subscribe",
			message: &pb.ClientMessage{
				Payload: &pb.ClientMessage_Subscribe{
					Subscribe: &pb.SubscribeRequest{
						MatchIds: []string{},
					},
				},
			},
			wantErr: true,
			errCode: "EMPTY_SUBSCRIBE",
		},
		{
			name: "empty unsubscribe",
			message: &pb.ClientMessage{
				Payload: &pb.ClientMessage_Unsubscribe{
					Unsubscribe: &pb.UnsubscribeRequest{
						MatchIds: []string{},
					},
				},
			},
			wantErr: true,
			errCode: "EMPTY_UNSUBSCRIBE",
		},
		{
			name: "replay without match_id",
			message: &pb.ClientMessage{
				Payload: &pb.ClientMessage_Replay{
					Replay: &pb.ReplayRequest{
						MatchId: "",
					},
				},
			},
			wantErr: true,
			errCode: "REPLAY_ERROR",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, lis, cleanup := setupTestServer(t)
			defer cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			conn, err := dialTestServer(ctx, lis)
			if err != nil {
				t.Fatalf("failed to dial: %v", err)
			}
			defer conn.Close()

			client := pb.NewEventStreamClient(conn)
			stream, err := client.StreamEvents(ctx)
			if err != nil {
				t.Fatalf("failed to create stream: %v", err)
			}

			if err := stream.Send(tt.message); err != nil {
				t.Fatalf("failed to send message: %v", err)
			}

			msg, err := stream.Recv()
			if err != nil {
				t.Fatalf("failed to receive error: %v", err)
			}

			errMsg := msg.GetError()
			if errMsg == nil {
				t.Fatalf("expected error message, got %v", msg)
			}

			if errMsg.Code != tt.errCode {
				t.Errorf("expected error code %s, got %s", tt.errCode, errMsg.Code)
			}

			stream.CloseSend()
		})
	}
}

func TestStreamEvents_MultipleSubscriptions(t *testing.T) {
	_, lis, cleanup := setupTestServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := dialTestServer(ctx, lis)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("failed to create stream: %v", err)
	}

	subscribeReq := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Subscribe{
			Subscribe: &pb.SubscribeRequest{
				MatchIds: []string{"match-1", "match-2", "match-3"},
			},
		},
	}

	if err := stream.Send(subscribeReq); err != nil {
		t.Fatalf("failed to send subscribe: %v", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive ack: %v", err)
	}

	ack := msg.GetAck()
	if ack == nil {
		t.Fatalf("expected ack, got %v", msg)
	}

	stream.CloseSend()
}
