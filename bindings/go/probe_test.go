package xconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/messages"
)

const probedURI = "app.lamp"

func probeSessions(t *testing.T) (*xconn.Session, *xconn.Session) {
	t.Helper()
	session, other := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
	t.Cleanup(func() {
		_ = session.Close()
		_ = other.Close()
	})
	return session, other
}

func subscribeProbed(t *testing.T, session *xconn.Session) xconn.SubscribeResponse {
	t.Helper()
	response := session.Subscribe(probedURI, func(*xconn.Event) {}).Send()
	require.NoError(t, response.Err)
	return response
}

func watchProbe(t *testing.T, request *xconn.ProbeRequest) (*xconn.ProbeWatcher, <-chan bool) {
	t.Helper()
	updates := make(chan bool, 100)
	watcher, err := request.Watch(t.Context(), func(available bool) { updates <- available })
	require.NoError(t, err)
	return watcher, updates
}

func requireUpdate(t *testing.T, updates <-chan bool, expected bool) {
	t.Helper()
	select {
	case available := <-updates:
		require.Equal(t, expected, available)
	case <-time.After(5 * time.Second):
		require.Fail(t, "no update")
	}
}

func requireNoUpdate(t *testing.T, updates <-chan bool) {
	t.Helper()
	select {
	case available := <-updates:
		require.Fail(t, "unexpected update", available)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestProbe(t *testing.T) {
	session, other := probeSessions(t)
	requireProbe := func(request *xconn.ProbeRequest, expected bool) {
		t.Helper()
		response := request.Send()
		require.NoError(t, response.Err)
		require.Equal(t, expected, response.Available)
	}
	callees, subscribers := session.Probe(probedURI).Callees(), session.Probe(probedURI).Subscribers()
	requireProbe(callees, false)
	requireProbe(subscribers, false)

	// The session's own registrations count, but its own subscriptions do not.
	registration := session.Register(probedURI, echo).Send()
	require.NoError(t, registration.Err)
	requireProbe(callees, true)
	require.NoError(t, registration.Unregister())
	requireProbe(callees, false)
	subscribeProbed(t, session)
	requireProbe(subscribers, false)

	require.NoError(t, other.Register("app.", echo).Prefix().Send().Err)
	requireProbe(callees, true)
	require.NoError(t, other.Subscribe("app.", func(*xconn.Event) {}).Prefix().Send().Err)
	requireProbe(subscribers, true)
	requireProbe(session.Probe("other").Callees(), false)
}

func TestProbeWait(t *testing.T) {
	session, other := probeSessions(t)
	request := session.Probe(probedURI).Subscribers()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, request.Wait(ctx), context.DeadlineExceeded)

	wait := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { done <- request.Wait(ctx) }()
		time.Sleep(20 * time.Millisecond)
		return done
	}
	ctx, cancel = context.WithCancel(t.Context())
	canceled := wait(ctx)
	cancel()
	require.ErrorIs(t, <-canceled, context.Canceled)

	found := wait(t.Context())
	subscription := subscribeProbed(t, other)
	require.NoError(t, <-found)
	require.NoError(t, request.Wait(t.Context()), "already there")

	require.NoError(t, subscription.Unsubscribe())
	lost := wait(t.Context())
	require.NoError(t, session.Close())
	select {
	case err := <-lost:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "wait outlived its session")
	}
}

func TestProbeWatch(t *testing.T) {
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	t.Cleanup(router.Close)
	require.NoError(t, router.AddRealm(realmName, nil))
	session := connectInMemory(t, router, xconn.CBORSerializerSpec.Serializer())
	other := connectInMemory(t, router, xconn.CBORSerializerSpec.Serializer())
	another := connectInMemory(t, router, xconn.CBORSerializerSpec.Serializer())

	_, updates := watchProbe(t, session.Probe(probedURI).Subscribers())
	requireUpdate(t, updates, false)
	exact := subscribeProbed(t, other)
	requireUpdate(t, updates, true)
	pattern := another.Subscribe("app.", func(*xconn.Event) {}).Prefix().Send()
	require.NoError(t, pattern.Err)
	require.NoError(t, exact.Unsubscribe())
	requireNoUpdate(t, updates)
	require.NoError(t, pattern.Unsubscribe())
	requireUpdate(t, updates, false)

	_, callees := watchProbe(t, session.Probe(probedURI).Callees())
	requireUpdate(t, callees, false)
	require.NoError(t, other.Register(probedURI, echo).Send().Err)
	requireUpdate(t, callees, true)
	require.NoError(t, another.Register("app.", echo).Prefix().Send().Err)
	require.NoError(t, other.Close())
	requireNoUpdate(t, callees)
	require.NoError(t, another.Close())
	requireUpdate(t, callees, false)
	require.NoError(t, session.Close())

	_, err = session.Probe(probedURI).Callees().Watch(t.Context(), nil)
	require.EqualError(t, err, "probe handler is required")
}

func TestProbeWatchEnds(t *testing.T) {
	session, other := probeSessions(t)
	request := session.Probe(probedURI).Subscribers()
	closed, afterClose := watchProbe(t, request)
	requireUpdate(t, afterClose, false)
	require.NoError(t, closed.Close())
	require.NoError(t, closed.Close())

	ctx, cancel := context.WithCancel(t.Context())
	afterCancel := make(chan bool, 100)
	_, err := request.Watch(ctx, func(available bool) { afterCancel <- available })
	require.NoError(t, err)
	requireUpdate(t, afterCancel, false)
	cancel()

	// A handler can close its own watch.
	watchers := make(chan *xconn.ProbeWatcher, 1)
	afterOwnClose := make(chan bool, 100)
	watcher, err := request.Watch(t.Context(), func(available bool) {
		if available {
			_ = (<-watchers).Close()
		}
		afterOwnClose <- available
	})
	require.NoError(t, err)
	watchers <- watcher
	requireUpdate(t, afterOwnClose, false)

	_, open := watchProbe(t, request)
	requireUpdate(t, open, false)
	subscription := subscribeProbed(t, other)
	requireUpdate(t, open, true)
	requireUpdate(t, afterOwnClose, true)
	require.NoError(t, subscription.Unsubscribe())
	requireUpdate(t, open, false)
	require.NoError(t, session.Close())
	for _, updates := range []<-chan bool{afterClose, afterCancel, afterOwnClose, open} {
		requireNoUpdate(t, updates)
	}
}

func TestProbeWatchSkipsUndoneChanges(t *testing.T) {
	session, other := probeSessions(t)
	updates, resume := make(chan bool, 1000), make(chan struct{})
	watcher, err := session.Probe(probedURI).Subscribers().Watch(t.Context(), func(available bool) {
		updates <- available
		<-resume
	})
	require.NoError(t, err)
	requireUpdate(t, updates, false)
	for range 100 {
		require.NoError(t, subscribeProbed(t, other).Unsubscribe())
	}
	requireNoUpdate(t, updates)
	resume <- struct{}{}
	requireNoUpdate(t, updates)
	subscription := subscribeProbed(t, other)
	requireUpdate(t, updates, true)

	// Closing the watch also drops a change that waits for the handler.
	require.NoError(t, subscription.Unsubscribe())
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, watcher.Close())
	close(resume)
	requireNoUpdate(t, updates)
}

func TestProbeWatchDeliversAChangeBeforeTheFirstDelivery(t *testing.T) {
	for _, first := range []bool{false, true} {
		// The state changes before the handler gets the first one, which replaces it.
		latest := make(chan bool, 1)
		latest <- first
		<-latest
		latest <- !first
		close(latest)

		var updates []bool
		xconn.DeliverProbes(t.Context(), latest, func(available bool) { updates = append(updates, available) })
		require.Equal(t, []bool{!first}, updates)
	}
}

func TestProbeNeedsPermission(t *testing.T) {
	router, err := newTestRouter()
	require.NoError(t, err)
	t.Cleanup(router.Close)
	server := xconn.NewServer(router, nil, nil)
	t.Cleanup(func() { _ = server.Close() })
	listener, err := server.ListenAndServeWebSocket(xconn.NetworkTCP, "127.0.0.1:0")
	require.NoError(t, err)
	session, err := xconn.ConnectAnonymous(t.Context(), "ws://"+listener.Address, "realm")
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })

	request := session.Probe(probedURI).Callees()
	_, watchErr := request.Watch(t.Context(), func(bool) {})
	for _, err := range []error{request.Send().Err, request.Wait(t.Context()), watchErr} {
		var failure *xconn.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "wamp.error.not_authorized", failure.URI)
	}
}

func TestProbeRejectsMalformedResults(t *testing.T) {
	for name, args := range map[string][]any{
		"no arguments":   {},
		"extra argument": {true, true},
		"not a boolean":  {1},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := xconn.DecodeProbe(&xconn.Result{Args: args})
			require.EqualError(t, err, "invalid probe result")
		})
	}
}

func TestProbeAsksTheHub(t *testing.T) {
	config := anonymousRealmConfig()
	config.Authorizer = policyFunc(func(xconn.BaseSession, messages.Message) (bool, error) { return true, nil })
	hub, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	t.Cleanup(hub.Close)
	require.NoError(t, hub.AddRealm("realm", config))
	edge, err := newTestRouter()
	require.NoError(t, err)
	t.Cleanup(edge.Close)
	signaling, err := xconn.ConnectInMemory(hub, "realm")
	require.NoError(t, err)
	t.Cleanup(func() { _ = signaling.Close() })
	endpoint, err := signaling.Expose(t.Context(), edge, &xconn.ExposeConfig{ICEServers: []xconn.WebRTCICEServer{}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = endpoint.Close() })

	server := xconn.NewServer(hub, nil, nil)
	t.Cleanup(func() { _ = server.Close() })
	listener, err := server.ListenAndServeWebSocket(xconn.NetworkTCP, "127.0.0.1:0")
	require.NoError(t, err)
	client := xconn.Client{Direct: &xconn.DirectConfig{
		ICEServers: []xconn.WebRTCICEServer{}, RetryInterval: 10 * time.Millisecond,
	}}
	session, err := client.Connect(t.Context(), "ws://"+listener.Address, "realm")
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	require.Eventually(t, func() bool { return session.Path() == xconn.PathDirect }, 10*time.Second, time.Millisecond)

	_, updates := watchProbe(t, session.Probe(probedURI).Subscribers())
	requireUpdate(t, updates, false)
	subscribeProbed(t, signaling)
	requireUpdate(t, updates, true)
	response := session.Probe(probedURI).Subscribers().Send()
	require.NoError(t, response.Err)
	require.True(t, response.Available)
}
