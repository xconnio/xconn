package xconn_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
)

func TestFluentTerminalsPropagateCancelledContext(t *testing.T) {
	session, other := connectedLocalSessions(t, xconn.JSONSerializerSpec.Serializer())
	defer session.Close()
	defer other.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	registered := session.Register("test.cancelled", func(context.Context, *xconn.Invocation) *xconn.Result {
		return xconn.NewResult()
	}).SendContext(ctx)
	require.ErrorIs(t, registered.Err, context.Canceled)
	subscribed := session.Subscribe("test.cancelled", func(*xconn.Event) {}).SendContext(ctx)
	require.ErrorIs(t, subscribed.Err, context.Canceled)
	published := session.Publish("test.cancelled").SendContext(ctx)
	require.ErrorIs(t, published.Err, context.Canceled)
	require.True(t, session.Connected())
}

func TestFluentCleanupPropagatesCancelledContext(t *testing.T) {
	session, other := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
	defer session.Close()
	defer other.Close()
	registration := session.Register("test.cleanup", func(context.Context, *xconn.Invocation) *xconn.Result {
		return xconn.NewResult()
	}).Send()
	require.NoError(t, registration.Err)
	subscription := session.Subscribe("test.cleanup", func(*xconn.Event) {}).Send()
	require.NoError(t, subscription.Err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, registration.UnregisterContext(ctx), context.Canceled)
	require.ErrorIs(t, subscription.UnsubscribeContext(ctx), context.Canceled)
	require.NoError(t, registration.UnregisterContext(context.Background()))
	require.NoError(t, subscription.UnsubscribeContext(context.Background()))
}

func TestConnectAnonymousDefaultsToMsgPack(t *testing.T) {
	ctx := context.Background()
	router, err := newTestRouter()
	require.NoError(t, err)
	defer router.Close()
	listener, err := router.Listen(ctx, "127.0.0.1:0", "websocket")
	require.NoError(t, err)
	session, err := xconn.ConnectAnonymous(ctx, "ws://"+listener.Address, "realm")
	require.NoError(t, err)
	defer session.Close()

	registration := session.Register("test.binary", func(_ context.Context, inv *xconn.Invocation) *xconn.Result {
		return xconn.NewResult(inv.Args()...)
	}).Send()
	require.NoError(t, registration.Err)
	payload := []byte{0, 255}
	result := session.Call("test.binary").Arg(payload).SendContext(ctx)
	require.NoError(t, result.Err)
	require.Equal(t, payload, result.ArgBytesOr(0, nil))
}
