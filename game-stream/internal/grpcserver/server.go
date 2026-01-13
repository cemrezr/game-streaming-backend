package grpcserver

import (
	"context"
	"fmt"
	"log"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "pulsestream/api/gen/pulsestream/v1"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
)

type Config struct {
	Addr string
}

type Server struct {
	pb.UnimplementedEventStreamServer
	cfg   Config
	grpc  *grpc.Server
	store storage.ObjectStore
	hub   *pubsub.Hub
}

func NewServer(cfg Config, store storage.ObjectStore, hub *pubsub.Hub) *Server {
	s := &Server{
		cfg:   cfg,
		store: store,
		hub:   hub,
	}
	s.grpc = grpc.NewServer()
	pb.RegisterEventStreamServer(s.grpc, s)
	return s
}

func (s *Server) Start() error {
	lis, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", s.cfg.Addr, err)
	}
	log.Printf("gRPC server listening on %s\n", s.cfg.Addr)
	if err := s.grpc.Serve(lis); err != nil {
		return fmt.Errorf("gRPC server failed: %w", err)
	}
	return nil
}

func (s *Server) Stop() {
	log.Println("stopping gRPC server...")
	s.grpc.GracefulStop()
}

var _ pb.EventStreamServer = (*Server)(nil)

func (s *Server) StreamEvents(stream pb.EventStream_StreamEventsServer) error {
	ctx := stream.Context()

	sub := s.hub.NewSubscriber()
	log.Printf("new subscriber connected: %s\n", sub.ID)

	defer func() {
		s.hub.RemoveSubscriber(sub.ID)
		log.Printf("subscriber disconnected: %s\n", sub.ID)
	}()

	errCh := make(chan error, 1)
	go func() {
		for ev := range sub.Events {
			protoEvent := ev.ToProto()
			msg := &pb.ServerMessage{
				Payload: &pb.ServerMessage_Event{
					Event: &pb.EventMessage{
						Event:  protoEvent,
						Source: pb.EventMessage_SOURCE_REALTIME,
					},
				},
			}
			if err := stream.Send(msg); err != nil {
				errCh <- fmt.Errorf("send realtime event: %w", err)
				return
			}
		}
		errCh <- nil
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errCh:
			return err
		default:
		}

		req, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}

		if req.GetSubscribe() != nil {
			s.handleSubscribe(sub, req.GetSubscribe(), stream)
		} else if req.GetUnsubscribe() != nil {
			s.handleUnsubscribe(sub, req.GetUnsubscribe(), stream)
		} else if req.GetReplay() != nil {
			if err := s.handleReplay(ctx, sub, req.GetReplay(), stream); err != nil {
				_ = s.sendError(stream, "REPLAY_ERROR", err.Error())
			}
		} else {
			_ = s.sendError(stream, "INVALID_MESSAGE", "empty or unknown client message")
		}
	}
}

func (s *Server) handleSubscribe(sub *pubsub.Subscriber, req *pb.SubscribeRequest, stream pb.EventStream_StreamEventsServer) {
	matchIDs := req.GetMatchIds()
	if len(matchIDs) == 0 {
		_ = s.sendError(stream, "EMPTY_SUBSCRIBE", "subscribe request without match_ids")
		return
	}

	s.hub.Subscribe(sub.ID, matchIDs)

	msg := fmt.Sprintf("subscribed to %v", matchIDs)
	_ = s.sendAck(stream, msg)
}

func (s *Server) handleUnsubscribe(sub *pubsub.Subscriber, req *pb.UnsubscribeRequest, stream pb.EventStream_StreamEventsServer) {
	matchIDs := req.GetMatchIds()
	if len(matchIDs) == 0 {
		_ = s.sendError(stream, "EMPTY_UNSUBSCRIBE", "unsubscribe request without match_ids")
		return
	}

	s.hub.Unsubscribe(sub.ID, matchIDs)

	msg := fmt.Sprintf("unsubscribed from %v", matchIDs)
	_ = s.sendAck(stream, msg)
}

func (s *Server) handleReplay(
	ctx context.Context,
	sub *pubsub.Subscriber,
	req *pb.ReplayRequest,
	stream pb.EventStream_StreamEventsServer,
) error {
	matchID := req.GetMatchId()
	if matchID == "" {
		return status.Error(codes.InvalidArgument, "replay requires match_id")
	}

	from := req.GetFromTimestampMs()
	to := req.GetToTimestampMs()

	events, err := s.store.LoadEvents(ctx, matchID, from, to)
	if err != nil {
		return fmt.Errorf("load events for replay: %w", err)
	}
	if len(events) == 0 {
		_ = s.sendAck(stream, fmt.Sprintf("no events to replay for match_id=%s", matchID))
		return nil
	}

	for _, ev := range events {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		protoEvent := ev.ToProto()
		msg := &pb.ServerMessage{
			Payload: &pb.ServerMessage_Event{
				Event: &pb.EventMessage{
					Event:  protoEvent,
					Source: pb.EventMessage_SOURCE_REPLAY,
				},
			},
		}

		if err := stream.Send(msg); err != nil {
			return fmt.Errorf("send replay event: %w", err)
		}
	}

	_ = s.sendAck(stream, fmt.Sprintf("replay completed for match_id=%s", matchID))
	return nil
}

func (s *Server) sendAck(stream pb.EventStream_StreamEventsServer, text string) error {
	msg := &pb.ServerMessage{
		Payload: &pb.ServerMessage_Ack{
			Ack: &pb.Ack{
				Message: text,
			},
		},
	}
	return stream.Send(msg)
}

func (s *Server) sendError(stream pb.EventStream_StreamEventsServer, code, text string) error {
	msg := &pb.ServerMessage{
		Payload: &pb.ServerMessage_Error{
			Error: &pb.Error{
				Code:    code,
				Message: text,
			},
		},
	}
	return stream.Send(msg)
}
