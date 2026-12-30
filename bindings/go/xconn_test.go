//go:build cgo && (linux || darwin || (windows && amd64))

package xconn_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xconnio/xconn/bindings/go"
)

func echo(_ context.Context, inv *xconn.Invocation) *xconn.Result {
	return &xconn.Result{Args: inv.Args(), Kwargs: inv.Kwargs()}
}

func TestClientRouterMatrix(t *testing.T) {
	for _, codec := range []string{"json", "cbor", "msgpack"} {
		for _, transport := range []string{"memory", "websocket", "rawsocket"} {
			t.Run(codec+"/"+transport, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				router, err := newTestRouter()
				if err != nil {
					t.Fatal(err)
				}
				defer router.Close()
				connect := func() (*xconn.Session, error) { return router.Connect(ctx, codec) }
				if transport != "memory" {
					listener, err := router.Listen(ctx, "127.0.0.1:0", transport)
					if err != nil {
						t.Fatal(err)
					}
					scheme := "ws"
					if transport == "rawsocket" {
						scheme = "rs"
					}
					connect = func() (*xconn.Session, error) {
						return (&xconn.Client{Serializer: codec}).Connect(ctx, scheme+"://"+listener.Address, "realm")
					}
				}
				callee, err := connect()
				if err != nil {
					t.Fatal(err)
				}
				defer callee.Close()
				caller, err := connect()
				if err != nil {
					t.Fatal(err)
				}
				defer caller.Close()
				registration := callee.Register("echo", echo).SendContext(ctx)
				if registration.Err != nil {
					t.Fatal(registration.Err)
				}
				result := caller.Call("echo").Args("hello", uint64(1<<63)+7).Kwarg("key", "value").SendContext(ctx)
				if result.Err != nil {
					t.Fatal(result.Err)
				}
				if result.Args[1] != uint64(1<<63)+7 || result.Kwargs["key"] != "value" {
					t.Fatalf("bad result: %#v", result)
				}
				if codec != "json" {
					result = caller.Call("echo").Arg([]byte{0, 255}).SendContext(ctx)
					if result.Err != nil {
						t.Fatal(result.Err)
					}
					if string(result.Args[0].([]byte)) != string([]byte{0, 255}) {
						t.Fatal("binary changed")
					}
				}
				events := make(chan int, 4)
				first := callee.Subscribe("events", func(*xconn.Event) { events <- 1 }).SendContext(ctx)
				if first.Err != nil {
					t.Fatal(first.Err)
				}
				second := callee.Subscribe("events", func(*xconn.Event) { events <- 2 }).SendContext(ctx)
				if second.Err != nil {
					t.Fatal(second.Err)
				}
				if err = caller.Publish("events").Arg(42).Acknowledge(true).SendContext(ctx).Err; err != nil {
					t.Fatal(err)
				}
				labels := map[int]bool{}
				for range 2 {
					select {
					case label := <-events:
						labels[label] = true
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				if len(labels) != 2 {
					t.Fatal(labels)
				}
				if err = first.UnsubscribeContext(ctx); err != nil {
					t.Fatal(err)
				}
				if err = caller.Publish("events").Acknowledge(true).SendContext(ctx).Err; err != nil {
					t.Fatal(err)
				}
				select {
				case label := <-events:
					if label != 2 {
						t.Fatal(label)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err = second.UnsubscribeContext(ctx); err != nil {
					t.Fatal(err)
				}
				if err = registration.UnregisterContext(ctx); err != nil {
					t.Fatal(err)
				}
				err = caller.Call("echo").SendContext(ctx).Err
				var app *xconn.Error
				if !errors.As(err, &app) || app.URI != missingProcedureURI {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestContextCancellationReachesCallee(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	router, err := newTestRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	callee, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer callee.Close()
	caller, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer caller.Close()
	started, interrupted := make(chan struct{}), make(chan struct{})
	err = callee.Register("wait", func(ctx context.Context, _ *xconn.Invocation) *xconn.Result {
		close(started)
		<-ctx.Done()
		close(interrupted)
		return &xconn.Result{Err: ctx.Err()}
	}).SendContext(ctx).Err
	if err != nil {
		t.Fatal(err)
	}
	callCtx, stop := context.WithCancel(ctx)
	response := make(chan error, 1)
	go func() {
		response <- caller.Call("wait").SendContext(callCtx).Err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if err = <-response; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-interrupted:
	case <-ctx.Done():
		t.Fatal("remote context not canceled")
	}
	registration := callee.Register("echo", echo).SendContext(ctx)
	if registration.Err != nil {
		t.Fatal(registration.Err)
	}
	if err = caller.Call("echo").SendContext(ctx).Err; err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentCallsAndApplicationErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	router, err := newTestRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	callee, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer callee.Close()
	caller, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer caller.Close()
	registration := callee.Register("echo", echo).SendContext(ctx)
	if registration.Err != nil {
		t.Fatal(registration.Err)
	}
	var group sync.WaitGroup
	for i := range 30 {
		group.Go(func() {
			result := caller.Call("echo").Arg(i).SendContext(ctx)
			if result.Err != nil {
				t.Error(result.Err)
				return
			}
			if result.Args[0] != int64(i) {
				t.Error(result)
			}
		})
	}
	group.Wait()
	err = callee.Register("fail", func(context.Context, *xconn.Invocation) *xconn.Result {
		return &xconn.Result{Err: fmt.Errorf(
			"wrapped: %w",
			&xconn.Error{
				URI:    "example.failure",
				Args:   []any{"detail"},
				Kwargs: map[string]any{"reason": "test"},
			},
		)}
	}).SendContext(ctx).Err
	if err != nil {
		t.Fatal(err)
	}
	err = caller.Call("fail").SendContext(ctx).Err
	var app *xconn.Error
	if !errors.As(err, &app) || app.URI != "example.failure" || app.Kwargs["reason"] != "test" {
		t.Fatal(err)
	}
}

func TestOriginalGoClient(t *testing.T) {
	binary := originalReference(t)
	for _, transport := range []string{"websocket", "rawsocket"} {
		t.Run(transport, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			router, err := newTestRouter()
			if err != nil {
				t.Fatal(err)
			}
			defer router.Close()
			callee, err := router.Connect(ctx, "json")
			if err != nil {
				t.Fatal(err)
			}
			defer callee.Close()
			registration := callee.Register("rust.echo", echo).SendContext(ctx)
			if registration.Err != nil {
				t.Fatal(registration.Err)
			}
			listener, err := router.Listen(ctx, "127.0.0.1:0", transport)
			if err != nil {
				t.Fatal(err)
			}
			scheme := "ws"
			if transport == "rawsocket" {
				scheme = "rs"
			}
			output, err := exec.CommandContext(ctx, binary, "client", scheme+"://"+listener.Address).CombinedOutput()
			if err != nil {
				t.Fatalf("%v: %s", err, output)
			}
		})
	}
}

func TestOriginalGoRouterAuthentication(t *testing.T) {
	binary := originalReference(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	}()
	var metadata map[string]string
	if err = json.NewDecoder(stdout).Decode(&metadata); err != nil {
		t.Fatal(err)
	}
	for _, codec := range []string{"json", "cbor", "msgpack"} {
		for _, transport := range []string{"ws", "rs"} {
			for _, auth := range []xconn.Authenticator{
				{}, {Method: "ticket", ID: "interop", Secret: "secret"},
				{Method: "wampcra", ID: "interop", Secret: "secret"},
				{Method: "wampcra", ID: "salted", Secret: "secret"},
				{Method: "cryptosign", ID: "interop", Secret: strings.Repeat("11", 32)},
			} {
				client := xconn.Client{Serializer: codec, Authenticator: auth}
				session, err := client.Connect(ctx, metadata[transport], "realm")
				if err != nil {
					t.Fatal(codec, transport, auth.Method, err)
				}
				result := session.Call("echo").Arg("Go binding").SendContext(ctx)
				if result.Err != nil || result.Args[0] != "Go binding" {
					t.Fatal(result)
				}
				if err = session.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for _, auth := range []xconn.Authenticator{
				{Method: "ticket", ID: "interop", Secret: "wrong"},
				{Method: "wampcra", ID: "interop", Secret: "wrong"},
				{Method: "wampcra", ID: "salted", Secret: "wrong"},
				{Method: "cryptosign", ID: "interop", Secret: strings.Repeat("22", 32)},
			} {
				client := xconn.Client{Serializer: codec, Authenticator: auth}
				session, err := client.Connect(ctx, metadata[transport], "realm")
				if err == nil {
					_ = session.Close()
					t.Fatal("invalid credential accepted")
				}
			}
		}
	}
}

func TestCloseReleasesPendingCallAndRemoteContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	router, err := newTestRouter()
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	callee, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer callee.Close()
	caller, err := router.Connect(ctx, "json")
	if err != nil {
		t.Fatal(err)
	}
	defer caller.Close()
	started, interrupted := make(chan struct{}), make(chan struct{})
	err = callee.Register("wait", func(ctx context.Context, _ *xconn.Invocation) *xconn.Result {
		close(started)
		<-ctx.Done()
		close(interrupted)
		return &xconn.Result{Err: ctx.Err()}
	}).SendContext(ctx).Err
	if err != nil {
		t.Fatal(err)
	}
	response := make(chan error, 1)
	go func() {
		response <- caller.Call("wait").Send().Err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_ = caller.Close()
	select {
	case err = <-response:
		if err == nil {
			t.Fatal("pending call succeeded after close")
		}
	case <-ctx.Done():
		t.Fatal("pending call leaked")
	}
	select {
	case <-interrupted:
	case <-ctx.Done():
		t.Fatal("callee not interrupted")
	}
	select {
	case <-caller.Done():
	case <-ctx.Done():
		t.Fatal("event pump leaked")
	}
}

func originalReference(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("XCONN_REFERENCE_GO_BIN")
	if binary == "" {
		t.Skip("requires original Go reference")
	}
	output, err := exec.Command(binary, "provenance").Output()
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		Kind      string            `json:"kind"`
		CGO       bool              `json:"cgo_enabled"`
		Revisions map[string]string `json:"revisions"`
	}
	if err = json.Unmarshal(output, &p); err != nil {
		t.Fatal(err)
	}
	if p.Kind != "independent-pure-go" || p.CGO ||
		p.Revisions["wampproto-go"] != "ecb54c6c2318d7d3184f77ca95cf5f49c779edae" {
		t.Fatal("fixture is not the independent Go reference")
	}
	return binary
}

func newTestRouter() (*xconn.Router, error) {
	router, err := xconn.NewRouter(nil)
	if err != nil {
		return nil, err
	}
	if err = router.AddRealm("realm", anonymousRealmConfig()); err != nil {
		router.Close()
		return nil, err
	}
	return router, nil
}
