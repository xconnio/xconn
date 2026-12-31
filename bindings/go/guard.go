package xconn

import (
	"context"
	"fmt"

	"github.com/xconnio/xconn/bindings/go/protocol"
)

// SubscriptionGuardRequest is a subscription that a guard decides on. The router supplies the identity, so
// the subscriber cannot forge it.
type SubscriptionGuardRequest struct {
	// Topic is the exact topic.
	Topic     string
	SessionID uint64
	AuthID    string
	AuthRole  string
}

// SubscriptionGuardHandler returns whether to allow a subscription. Its context ends if the router stops
// waiting for the decision.
type SubscriptionGuardHandler func(context.Context, SubscriptionGuardRequest) bool

// GuardRequest declares a subscription guard. It guards one exact topic unless Prefix or Wildcard is set.
type GuardRequest struct {
	session *Session

	topic   string
	handler SubscriptionGuardHandler
	options map[string]any
}

// GuardResponse is a declared guard. The guard stays active if the response is dropped.
type GuardResponse struct {
	registration RegisterResponse
	Err          error
}

// GuardSubscription prepares a guard that decides who may subscribe to a topic. The session's role needs the
// guard permission on it. The guard lasts until it is removed or the session disconnects.
func (s *Session) GuardSubscription(topic string, handler SubscriptionGuardHandler) *GuardRequest {
	return &GuardRequest{session: s, topic: topic, handler: handler}
}

// Prefix guards every topic that starts with the URI.
func (g *GuardRequest) Prefix() *GuardRequest {
	g.options = map[string]any{protocol.OptionMatch: protocol.MatchPrefix}
	return g
}

// Wildcard guards every topic that matches the URI, in which an empty component matches any.
func (g *GuardRequest) Wildcard() *GuardRequest {
	g.options = map[string]any{protocol.OptionMatch: protocol.MatchWildcard}
	return g
}

// Send fails if the role may not guard the whole pattern, or an active guard overlaps it.
func (g *GuardRequest) Send() GuardResponse {
	return g.SendContext(context.Background())
}

func (g *GuardRequest) SendContext(ctx context.Context) GuardResponse {
	if g.handler == nil {
		return GuardResponse{Err: fmt.Errorf("subscription guard handler is required")}
	}

	registration := g.session.register(ctx, "io.xconn.guard.subscription."+g.topic, g.decide, g.options)
	return GuardResponse{registration: registration, Err: registration.Err}
}

func (g *GuardRequest) decide(ctx context.Context, invocation *Invocation) *Result {
	request, err := decodeGuardRequest(invocation)
	if err != nil {
		return NewResultError("wamp.error.invalid_argument", err.Error())
	}

	return NewResult(g.handler(ctx, request))
}

// Remove stops guarding. The router rejects new subscriptions to the topics until another guard is
// available, and keeps approved ones.
func (g GuardResponse) Remove() error {
	return g.RemoveContext(context.Background())
}

func (g GuardResponse) RemoveContext(ctx context.Context) error {
	return g.registration.UnregisterContext(ctx)
}

func decodeGuardRequest(invocation *Invocation) (request SubscriptionGuardRequest, err error) {
	if request.Topic, err = invocation.KwargString("topic"); err != nil {
		return request, err
	}

	if request.SessionID, err = invocation.KwargUInt64("session"); err != nil {
		return request, err
	}

	if request.AuthID, err = invocation.KwargString("authid"); err != nil {
		return request, err
	}

	request.AuthRole, err = invocation.KwargString("authrole")
	return request, err
}
