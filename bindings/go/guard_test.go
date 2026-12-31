package xconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
)

const (
	alice         = "alice"
	customerRole  = "customer"
	notAuthorized = "wamp.error.not_authorized"
)

const guardConfig = `
version: '1'
listen:
  websocket: 127.0.0.1:0
realms:
  realm:
    roles:
      backend:
        - uri: orders.
          match: prefix
          allow: [publish, guard]
      customer:
        - uri: orders.
          match: prefix
          allow: [subscribe]
        - uri: news
          allow: [subscribe]
    users:
      - {authid: backend, role: backend, ticket: backend-ticket}
      - {authid: alice, role: customer, ticket: alice-ticket}
      - {authid: bob, role: customer, ticket: bob-ticket}
`

func guardSession(t *testing.T, address, authID string) *xconn.Session {
	t.Helper()
	session, err := xconn.ConnectTicket(t.Context(), address, "realm", authID, authID+"-ticket")
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func allowAll(context.Context, xconn.SubscriptionGuardRequest) bool { return true }

func requireURI(t *testing.T, err error, uri string) {
	t.Helper()
	var failure *xconn.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, uri, failure.URI)
}

func trySubscribe(session *xconn.Session, topic string) error {
	return session.Subscribe(topic, func(*xconn.Event) {}).Send().Err
}

func requireDenied(t *testing.T, session *xconn.Session, topic string) {
	t.Helper()
	require.ErrorContains(t, trySubscribe(session, topic), notAuthorized)
}

func TestGuardDecidesWhoSubscribes(t *testing.T) {
	address, _ := cliRouter(t, guardConfig)
	backend, customer := guardSession(t, address, "backend"), guardSession(t, address, alice)
	bob := guardSession(t, address, "bob")
	requireDenied(t, customer, "orders.42")

	requests := make(chan xconn.SubscriptionGuardRequest, 10)
	guard := backend.GuardSubscription("orders.", func(_ context.Context, request xconn.SubscriptionGuardRequest) bool {
		requests <- request
		return request.AuthID == alice
	}).Prefix().Send()
	require.NoError(t, guard.Err)

	events := make(chan string, 10)
	subscribe := func(session *xconn.Session, name string) error {
		return session.Subscribe("orders.42", func(*xconn.Event) { events <- name }).Send().Err
	}
	require.NoError(t, subscribe(customer, alice))
	require.Equal(t, xconn.SubscriptionGuardRequest{
		Topic: "orders.42", SessionID: customer.ID(), AuthID: alice, AuthRole: customerRole,
	}, <-requests)
	require.ErrorContains(t, subscribe(bob, "bob"), notAuthorized)
	require.Equal(t, "bob", (<-requests).AuthID)

	// Removing the guard denies new subscriptions and keeps approved ones.
	require.Equal(t, 1, xconn.Handlers(backend))
	require.NoError(t, guard.Remove())
	require.Zero(t, xconn.Handlers(backend))
	requireDenied(t, customer, "orders.43")
	require.Empty(t, requests)
	require.NoError(t, backend.Publish("orders.42").Acknowledge(true).Send().Err)
	select {
	case name := <-events:
		require.Equal(t, alice, name)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the approved subscription ended")
	}
	require.Never(t, func() bool { return len(events) > 0 }, 50*time.Millisecond, 10*time.Millisecond)
}

func TestGuardMatching(t *testing.T) {
	address, _ := cliRouter(t, guardConfig)
	backend, customer := guardSession(t, address, "backend"), guardSession(t, address, alice)
	require.NoError(t, backend.GuardSubscription("orders.1", allowAll).Send().Err)
	require.NoError(t, backend.GuardSubscription("orders..status", allowAll).Wildcard().Send().Err)
	require.NoError(t, trySubscribe(customer, "orders.1"))
	require.NoError(t, trySubscribe(customer, "orders.2.status"))
	requireDenied(t, customer, "orders.1.total")
	requireDenied(t, customer, "orders.2")

	overlapping := backend.GuardSubscription("orders.", allowAll).Prefix().Send()
	requireURI(t, overlapping.Err, "io.xconn.error.guard_overlap")
	require.Error(t, overlapping.Remove())
	requireURI(t, customer.GuardSubscription("orders.3", allowAll).Send().Err, notAuthorized)
	requireURI(t, backend.GuardSubscription("news", allowAll).Send().Err, notAuthorized)
	require.EqualError(t, backend.GuardSubscription("orders.3", nil).Send().Err, "subscription guard handler is required")
}

func TestGuardDisconnect(t *testing.T) {
	address, _ := cliRouter(t, guardConfig)
	backend, customer := guardSession(t, address, "backend"), guardSession(t, address, alice)
	deciding := make(chan struct{})
	require.NoError(t, backend.GuardSubscription("orders.", func(
		ctx context.Context, request xconn.SubscriptionGuardRequest,
	) bool {
		if request.Topic == "orders.slow" {
			close(deciding)
			<-ctx.Done()
		}
		return true
	}).Prefix().Send().Err)
	events := make(chan struct{}, 1)
	require.NoError(t, customer.Subscribe("orders.1", func(*xconn.Event) { events <- struct{}{} }).Send().Err)

	pending := make(chan error, 1)
	go func() { pending <- trySubscribe(customer, "orders.slow") }()
	<-deciding
	require.NoError(t, backend.Close())
	require.ErrorContains(t, <-pending, notAuthorized)
	require.Zero(t, xconn.Handlers(backend))
	requireDenied(t, customer, "orders.2")

	replacement := guardSession(t, address, "backend")
	require.NoError(t, replacement.Publish("orders.1").Acknowledge(true).Send().Err)
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the approved subscription ended")
	}
	require.NoError(t, replacement.GuardSubscription("orders.", allowAll).Prefix().Send().Err)
	require.NoError(t, trySubscribe(customer, "orders.2"))
}

func TestGuardTimeout(t *testing.T) {
	t.Parallel()
	address, _ := cliRouter(t, guardConfig)
	backend, customer := guardSession(t, address, "backend"), guardSession(t, address, alice)
	require.NoError(t, backend.GuardSubscription("orders.1", func(
		ctx context.Context, _ xconn.SubscriptionGuardRequest,
	) bool {
		<-ctx.Done()
		return true
	}).Send().Err)
	requireDenied(t, customer, "orders.1")
}

func TestGuardRejectsMalformedRequests(t *testing.T) {
	valid := func() map[string]any {
		return map[string]any{"topic": "orders.1", "session": int64(7), "authid": alice, "authrole": customerRole}
	}
	request, err := xconn.DecodeGuardRequest(xconn.NewInvocation(nil, valid(), nil))
	require.NoError(t, err)
	require.Equal(t, xconn.SubscriptionGuardRequest{
		Topic: "orders.1", SessionID: 7, AuthID: alice, AuthRole: customerRole,
	}, request)
	for key := range valid() {
		for name, change := range map[string]func(map[string]any){
			"missing": func(kwargs map[string]any) { delete(kwargs, key) },
			"invalid": func(kwargs map[string]any) { kwargs[key] = true },
		} {
			kwargs := valid()
			change(kwargs)
			_, err = xconn.DecodeGuardRequest(xconn.NewInvocation(nil, kwargs, nil))
			require.Error(t, err, name+" "+key)
		}
	}
}
