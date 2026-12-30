package xconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
)

func TestPublishHelpers(t *testing.T) {
	forEachSerializer(func(name string, spec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			session, other := connectedLocalSessions(t, spec.Serializer())
			defer session.Close()
			defer other.Close()
			own := make(chan *xconn.Event, 10)
			others := make(chan *xconn.Event, 10)
			require.NoError(t, session.Subscribe("events", func(event *xconn.Event) { own <- event }).Send().Err)
			require.NoError(t, other.Subscribe("events", func(event *xconn.Event) { others <- event }).Send().Err)

			publish := func(id int) *xconn.PublishRequest {
				return session.Publish("events").Arg(id).Acknowledge(true)
			}
			require.NoError(t, publish(1).Send().Err)
			require.NoError(t, publish(2).ExcludeMe(true).DiscloseMe(false).Send().Err)
			require.NoError(t, publish(3).ExcludeMe(false).DiscloseMe(true).Send().Err)

			for id := int64(1); id <= 3; id++ {
				event := receiveEvent(t, others)
				require.Equal(t, id, event.ArgInt64Or(0, 0))
				if id == 3 {
					require.EqualValues(t, session.ID(), event.Details()["publisher"])
				} else {
					require.NotContains(t, event.Details(), "publisher")
				}
			}
			// Events arrive in order, so the first two were not delivered to their publisher.
			require.Equal(t, int64(3), receiveEvent(t, own).ArgInt64Or(0, 0))
		})
	})
}

func TestPublishAcknowledge(t *testing.T) {
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	defer router.Close()
	require.NoError(t, router.AddRealm(realmName, &xconn.RealmConfig{Roles: []xconn.RealmRole{{Name: "guest"}}}))
	serializer := xconn.CBORSerializerSpec.Serializer()
	base, err := xconn.ConnectInMemoryBase(router, realmName, "alice", "guest", serializer, 0)
	require.NoError(t, err)
	session, err := xconn.NewSession(base, serializer)
	require.NoError(t, err)
	defer session.Close()

	// The router reports a refused publish only when it is acknowledged.
	require.ErrorContains(t, session.Publish("events").Acknowledge(true).Send().Err, "wamp.error.not_authorized")
	require.NoError(t, session.Publish("events").Acknowledge(false).Send().Err)
	require.NoError(t, session.Publish("events").Send().Err)
}

func TestCallTimeout(t *testing.T) {
	forEachSerializer(func(name string, spec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			callee, caller := connectedLocalSessions(t, spec.Serializer())
			defer callee.Close()
			defer caller.Close()
			require.NoError(t, callee.Register("slow", func(ctx context.Context, _ *xconn.Invocation) *xconn.Result {
				select {
				case <-ctx.Done():
				case <-time.After(200 * time.Millisecond):
				}
				return xconn.NewResult("done")
			}).Send().Err)

			// Anything above zero is a limit, even below the protocol's millisecond.
			for _, timeout := range []time.Duration{time.Nanosecond, 20 * time.Millisecond} {
				require.EqualError(t, caller.Call("slow").CallTimeout(timeout).Send().Err, "wamp.error.timeout")
			}
			for _, timeout := range []time.Duration{-time.Second, 0, 10 * time.Second} {
				result := caller.Call("slow").CallTimeout(timeout).Send()
				require.NoError(t, result.Err)
				require.Equal(t, "done", result.ArgStringOr(0, ""))
			}

			// A local deadline applies on its own.
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			result := caller.Call("slow").CallTimeout(10 * time.Second).SendContext(ctx)
			require.ErrorIs(t, result.Err, context.DeadlineExceeded)
		})
	})
}

func receiveEvent(t *testing.T, events <-chan *xconn.Event) *xconn.Event {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no event arrived")
		return nil
	}
}
