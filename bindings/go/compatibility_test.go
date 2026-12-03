package xconn_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/auth"
)

// Exercise fluent builders and handlers using the shared Result payload.
const missingProcedureURI = "wamp.error.no_such_procedure"

func TestLegacyClientAPI(t *testing.T) {
	for _, spec := range []xconn.SerializerSpec{
		xconn.JSONSerializerSpec, xconn.CBORSerializerSpec, xconn.MsgPackSerializerSpec,
	} {
		t.Run(spec.SubProtocol(), func(t *testing.T) {
			router, err := xconn.NewRouter(xconn.DefaultRouterConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer router.Close()
			if err = router.AddRealm("legacy", anonymousRealmConfig()); err != nil {
				t.Fatal(err)
			}
			if !router.HasRealm("legacy") {
				t.Fatal("missing realm")
			}
			server := xconn.NewServer(router, nil, nil)
			listener, err := server.ListenAndServeWebSocket(xconn.NetworkTCP, "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client := xconn.Client{SerializerSpec: spec, Authenticator: auth.NewAnonymousAuthenticator("legacy", nil)}
			callee, err := client.Connect(ctx, "ws://"+listener.Addr().String()+"/ws", "legacy")
			if err != nil {
				t.Fatal(err)
			}
			defer callee.Close()
			caller, err := client.Connect(ctx, "ws://"+listener.Addr().String()+"/ws", "legacy")
			if err != nil {
				t.Fatal(err)
			}
			defer caller.Close()
			if caller.ID() == 0 || caller.Details().Realm() != "legacy" || !caller.Connected() {
				t.Fatal("invalid details")
			}
			registration := callee.Register("legacy.echo", func(
				_ context.Context, inv *xconn.Invocation,
			) *xconn.Result {
				return &xconn.Result{Args: inv.Args(), Kwargs: inv.Kwargs()}
			}).
				Send()
			if registration.Err != nil {
				t.Fatal(registration.Err)
			}
			result := caller.Call("legacy.echo").Arg("hello").Kwarg("count", 7).SendContext(ctx)
			if result.Err != nil {
				t.Fatal(result.Err)
			}
			if result.ArgStringOr(0, "") != "hello" || result.KwargInt64Or("count", 0) != 7 {
				t.Fatal(result.Args, result.Kwargs)
			}
			if err = registration.Unregister(); err != nil {
				t.Fatal(err)
			}
			result = caller.Call("legacy.echo").Send()
			var application *xconn.Error
			if !errors.As(result.Err, &application) || application.URI != missingProcedureURI {
				t.Fatal(result.Err)
			}
			if result.Err.Error() != missingProcedureURI {
				t.Fatal(result.Err)
			}
			events := make(chan *xconn.Event, 1)
			subscription := callee.Subscribe("legacy.events", func(event *xconn.Event) { events <- event }).Send()
			if subscription.Err != nil {
				t.Fatal(subscription.Err)
			}
			published := caller.Publish("legacy.events").Args("event").Acknowledge(true).ExcludeMe(false).Send()
			if published.Err != nil {
				t.Fatal(published.Err)
			}
			select {
			case event := <-events:
				if event.ArgStringOr(0, "") != "event" {
					t.Fatal(event.Args())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err = subscription.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
			left := make(chan struct{})
			caller.SetOnLeaveListener(func() { close(left) })
			if err = caller.Leave(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-left:
			case <-ctx.Done():
				t.Fatal("leave callback missing")
			}
			if caller.Connected() {
				t.Fatal("session still connected")
			}
		})
	}
}

func TestLegacyProgressiveCalls(t *testing.T) {
	router, err := newTestRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callee, err := router.Connect(ctx, "cbor")
	if err != nil {
		t.Fatal(err)
	}
	defer callee.Close()
	caller, err := router.Connect(ctx, "cbor")
	if err != nil {
		t.Fatal(err)
	}
	defer caller.Close()
	registration := callee.Register("progress", func(_ context.Context, inv *xconn.Invocation) *xconn.Result {
		if err := inv.SendProgress([]any{1}, nil); err != nil {
			return xconn.NewResultError("example.progress_error", err.Error())
		}
		return xconn.NewResult("done")
	}).Send()
	if registration.Err != nil {
		t.Fatal(registration.Err)
	}
	call, err := caller.Call("progress").StreamContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer call.Close()
	update, err := call.Receive(ctx)
	if err != nil || !update.Progress() || update.ArgInt64Or(0, 0) != 1 {
		t.Fatalf("unexpected progress: %v, %v", update, err)
	}
	result, err := call.Receive(ctx)
	if err != nil || result.ArgStringOr(0, "") != "done" {
		t.Fatalf("unexpected result: %v, %v", result, err)
	}
	if err = registration.Unregister(); err != nil {
		t.Fatal(err)
	}
	registration = callee.Register("inputs", func(_ context.Context, inv *xconn.Invocation) *xconn.Result {
		if inv.Progress() {
			return xconn.NewResultError(xconn.ErrNoResult)
		}
		return xconn.NewResult(inv.Args()...)
	}).Send()
	if registration.Err != nil {
		t.Fatal(registration.Err)
	}
	input, err := caller.Call("inputs").Arg(1).StreamContext(ctx, xconn.StreamOptions{ProgressiveInput: true})
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	if err := input.Write(ctx, []any{2}, nil); err != nil {
		t.Fatal(err)
	}
	if err := input.End(ctx, []any{"last"}, nil); err != nil {
		t.Fatal(err)
	}
	result, err = input.Receive(ctx)
	if err != nil || result.ArgStringOr(0, "") != "last" {
		t.Fatalf("unexpected input result: %v, %v", result, err)
	}
}

func anonymousRealmConfig() *xconn.RealmConfig {
	return &xconn.RealmConfig{
		Roles: []xconn.RealmRole{
			{
				Name: "anonymous",
				Permissions: []xconn.Permission{
					{
						URI:            "",
						MatchPolicy:    "prefix",
						AllowCall:      true,
						AllowRegister:  true,
						AllowPublish:   true,
						AllowSubscribe: true,
					},
				},
			},
		},
	}
}
