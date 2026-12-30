package xconn

import (
	"context"
	"fmt"
)

const ErrNoResult = "io.xconn.no_result"

func (s *Session) Call(procedure string) *CallRequest {
	return &CallRequest{session: s, procedure: procedure}
}

func (s *Session) Register(procedure string, handler InvocationHandler) *RegisterRequest {
	return &RegisterRequest{session: s, procedure: procedure, handler: handler}
}

func (s *Session) register(
	ctx context.Context,
	procedure string,
	handler InvocationHandler,
	options map[string]any,
) RegisterResponse {
	if handler == nil {
		return RegisterResponse{Err: fmt.Errorf("invocation handler is required")}
	}

	registration, err := s.registerContext(
		ctx,
		procedure,
		func(ctx context.Context, result *Result) (*Result, error) {
			invocation := NewInvocation(result.Args, result.Kwargs, result.Details)
			invocation.streams = result.streams
			invocation.SendProgress = func(args []any, kwargs map[string]any) error {
				_, err := s.request(
					ctx,
					"invocation_progress",
					map[string]any{"id": result.invocationID, "args": args, "kwargs": kwargs},
				)
				return err
			}

			response := handler(ctx, invocation)
			if response == nil {
				return nil, nil
			}

			if response.Err != nil {
				return nil, response.Err
			}

			return &Result{Args: response.Args, Kwargs: response.Kwargs, Details: response.Details}, nil
		},
		options,
	)
	return RegisterResponse{registration: registration, Err: err}
}

func (s *Session) Subscribe(topic string, handler EventHandler) *SubscribeRequest {
	return &SubscribeRequest{session: s, topic: topic, handler: handler}
}

func (s *Session) subscribe(
	ctx context.Context,
	topic string,
	handler EventHandler,
	options map[string]any,
) SubscribeResponse {
	if handler == nil {
		return SubscribeResponse{Err: fmt.Errorf("event handler is required")}
	}

	subscription, err := s.subscribeContext(ctx, topic, func(result *Result) {
		handler(NewEvent(result.Args, result.Kwargs, result.Details))
	}, options)
	return SubscribeResponse{subscription: subscription, Err: err}
}

func (s *Session) Publish(topic string) *PublishRequest {
	return &PublishRequest{session: s, topic: topic}
}

func (s *Session) publish(
	ctx context.Context,
	topic string,
	args []any,
	kwargs, options map[string]any,
) PublishResponse {
	_, err := s.request(
		ctx,
		"publish",
		map[string]any{"uri": topic, "args": args, "kwargs": kwargs, "options": options},
	)
	return PublishResponse{Err: err}
}

func (s *Session) Leave() error { return s.LeaveContext(context.Background()) }

func (s *Session) Transport() string { return s.transport }

func (s *Session) Details() *SessionDetails { return s.details }

func (s *Session) ID() uint64 { return s.details.ID() }

func (s *Session) Connected() bool {
	select {
	case <-s.done:
		return false
	default:
		return true
	}
}

func (s *Session) SetOnLeaveListener(listener func()) {
	s.mu.Lock()
	s.onLeave = listener
	s.mu.Unlock()
}

func (s *Session) GoodBye() *GoodBye {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.goodBye
}
