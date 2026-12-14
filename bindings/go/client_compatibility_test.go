// Original client scenarios adapted to the shared runtime and unified Result API.
package xconn_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/serializers"
	"github.com/xconnio/xconn/bindings/go/util"
)

const (
	realmName   = "realm"
	trustedRole = "trusted"
)

func forEachSerializer(fn func(name string, spec xconn.SerializerSpec)) {
	serializersToTest := []struct {
		name string
		spec xconn.SerializerSpec
	}{
		{"json", xconn.JSONSerializerSpec},
		{"cbor", xconn.CBORSerializerSpec},
		{"msgpack", xconn.MsgPackSerializerSpec},
	}

	for _, s := range serializersToTest {
		fn(s.name, s.spec)
	}
}

func connectInMemory(t *testing.T, router *xconn.Router, serializer serializers.Serializer) *xconn.Session {
	authID := fmt.Sprintf("%012x", rand.Uint64())[:12]
	authRole := trustedRole

	base, err := xconn.ConnectInMemoryBase(router, realmName, authID, authRole, serializer, 0)
	require.NoError(t, err)

	session, err := xconn.NewSession(base, base.Serializer())
	require.NoError(t, err)

	return session
}

func connectedLocalSessions(t *testing.T, serializer serializers.Serializer) (*xconn.Session, *xconn.Session) {
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	err = router.AddRealm(realmName, xconn.DefaultRealmConfig())
	require.NoError(t, err)

	callee := connectInMemory(t, router, serializer)

	caller := connectInMemory(t, router, serializer)
	return callee, caller
}

func TestCall(t *testing.T) {
	forEachSerializer(func(name string, spec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			session, _ := connectedLocalSessions(t, spec.Serializer())
			t.Run("CallNoProc", func(t *testing.T) {
				callResponse := session.Call("foo.bar").Send()
				require.Error(t, callResponse.Err)

				var er *xconn.Error
				errors.As(callResponse.Err, &er)
				require.Equal(t, "wamp.error.no_such_procedure", er.URI)
			})
		})
	})
}

func TestRegisterCall(t *testing.T) {
	forEachSerializer(func(name string, spec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			callee, caller := connectedLocalSessions(t, spec.Serializer())
			regResp := callee.Register("io.xconn.test",
				func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
					return xconn.NewResult("hello")
				}).Send()
			require.NoError(t, regResp.Err)
			var wg sync.WaitGroup
			for i := 0; i < 16; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					callResponse := caller.Call("io.xconn.test").Send()
					require.NoError(t, callResponse.Err)
					require.NotNil(t, callResponse)
					require.Equal(t, "hello", callResponse.ArgStringOr(0, ""))
				}()
			}
			wg.Wait()

			require.NoError(t, regResp.Unregister())

			callResp := caller.Call("io.xconn.test").Send()
			require.EqualError(t, callResp.Err, "wamp.error.no_such_procedure")
		})
	})
}

func TestPublishSubscribe(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			subscriber, publisher := connectedLocalSessions(t, serializerSpec.Serializer())
			eventCh := make(chan *xconn.Event, 100)

			subResp := subscriber.Subscribe("foo.bar",
				func(event *xconn.Event) {
					eventCh <- event
				}).Send()
			require.NoError(t, subResp.Err)

			for i := 0; i < 16; i++ {
				go func() {
					pubResp := publisher.Publish("foo.bar").ExcludeMe(false).Send()
					require.NoError(t, pubResp.Err)
				}()
			}

			for i := 0; i < 16; i++ {
				ev := <-eventCh
				require.NotNil(t, ev)
			}

			require.NoError(t, subResp.Unsubscribe())

			pubResp := publisher.Publish("foo.bar").Send()
			require.NoError(t, pubResp.Err)

			select {
			case <-eventCh:
				t.Fatal("received event after unsubscribe")
			case <-time.After(100 * time.Millisecond):
			}
		})
	})
}

func TestProgressiveCallResults(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			callee, caller := connectedLocalSessions(t, serializerSpec.Serializer())
			registerResponse := callee.Register("foo.bar.progress",
				func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
					for i := 1; i <= 3; i++ {
						err := invocation.SendProgress([]any{i}, nil)
						require.NoError(t, err)
					}

					return xconn.NewResult("done")
				}).Send()
			require.NoError(t, registerResponse.Err)

			t.Run("ProgressiveCall", func(t *testing.T) {
				call, err := caller.Call("foo.bar.progress").Stream()
				require.NoError(t, err)
				defer call.Close()
				for want := int64(1); want <= 3; want++ {
					update, err := call.Receive(t.Context())
					require.NoError(t, err)
					require.True(t, update.Progress())
					require.Equal(t, want, update.ArgInt64Or(0, 0))
				}
				result, err := call.Receive(t.Context())
				require.NoError(t, err)
				require.Equal(t, "done", result.ArgStringOr(0, ""))
			})
		})
	})
}

func TestProgressiveCallInvocation(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			callee, caller := connectedLocalSessions(t, serializerSpec.Serializer())
			var mu sync.Mutex
			progressUpdates := make([]int, 0)
			registerResponse := callee.Register("foo.bar.progress",
				func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
					progress, _ := util.AsInt(invocation.Args()[0])
					mu.Lock()
					progressUpdates = append(progressUpdates, progress)
					mu.Unlock()
					if invocation.Progress() {
						return xconn.NewResultError(xconn.ErrNoResult)
					}

					return xconn.NewResult("done")
				}).Send()
			require.NoError(t, registerResponse.Err)

			t.Run("ProgressiveCall", func(t *testing.T) {
				ctx := t.Context()
				call, err := caller.Call("foo.bar.progress").Arg(1).
					StreamContext(ctx, xconn.StreamOptions{ProgressiveInput: true, Results: xconn.ResultsFinalOnly})
				require.NoError(t, err)
				defer call.Close()
				for chunk := 2; chunk <= 4; chunk++ {
					require.NoError(t, call.Write(ctx, []any{chunk}, nil))
				}
				require.NoError(t, call.End(ctx, []any{5}, nil))
				result, err := call.Receive(ctx)
				require.NoError(t, err)
				mu.Lock()
				defer mu.Unlock()
				require.Equal(t, []int{1, 2, 3, 4, 5}, progressUpdates)
				require.Equal(t, "done", result.ArgStringOr(0, ""))
			})
		})
	})
}

func TestCallProgressiveProgress(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run("With"+name, func(t *testing.T) {
			callee, caller := connectedLocalSessions(t, serializerSpec.Serializer())
			var mu sync.Mutex
			progressUpdates := make([]int, 0)
			registerResponse := callee.Register("foo.bar.progress",
				func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
					progress, _ := util.AsInt(invocation.Args()[0])
					mu.Lock()
					progressUpdates = append(progressUpdates, progress)
					mu.Unlock()

					if invocation.Progress() {
						err := invocation.SendProgress([]any{progress}, nil)
						require.NoError(t, err)
						return xconn.NewResultError(xconn.ErrNoResult)
					}

					return xconn.NewResult(progress)
				}).Send()

			require.NoError(t, registerResponse.Err)

			t.Run("ProgressiveCall", func(t *testing.T) {
				ctx := t.Context()
				call, err := caller.Call("foo.bar.progress").Arg(1).
					StreamContext(ctx, xconn.StreamOptions{ProgressiveInput: true})
				require.NoError(t, err)
				defer call.Close()
				for chunk := 2; chunk <= 5; chunk++ {
					update, err := call.Receive(ctx)
					require.NoError(t, err)
					require.True(t, update.Progress())
					require.Equal(t, int64(chunk-1), update.ArgInt64Or(0, 0))
					if chunk < 5 {
						require.NoError(t, call.Write(ctx, []any{chunk}, nil))
					} else {
						require.NoError(t, call.End(ctx, []any{chunk}, nil))
					}
				}
				result, err := call.Receive(ctx)
				require.NoError(t, err)
				require.False(t, result.Progress())
				require.Equal(t, int64(5), result.ArgInt64Or(0, 0))
				mu.Lock()
				defer mu.Unlock()
				require.Equal(t, []int{1, 2, 3, 4, 5}, progressUpdates)
			})
		})
	})
}

func TestInMemorySession(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run(name, func(t *testing.T) {
			role := trustedRole
			procedure := "com.hello"

			router, err := xconn.NewRouter(nil)
			require.NoError(t, err)
			err = router.AddRealm(realmName, xconn.DefaultRealmConfig())
			require.NoError(t, err)

			session, err := xconn.ConnectInMemory(router, realmName)
			require.NoError(t, err)

			response := session.Register(
				procedure,
				func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
					return xconn.NewResult("hello")
				},
			).Send()
			require.NoError(t, response.Err)

			cResponse := session.Call(procedure).Send()
			require.NoError(t, cResponse.Err)

			require.Equal(t, realmName, session.Details().Realm())
			require.Equal(t, role, session.Details().AuthRole())
		})
	})
}

func createUnixPath(t *testing.T) string {
	tmpFile, err := os.CreateTemp("", "unix-*.sock")
	require.NoError(t, err)
	require.NoError(t, os.Remove(tmpFile.Name()))
	return tmpFile.Name()
}

func TestUnixSocket(t *testing.T) {
	forEachSerializer(func(name string, serializerSpec xconn.SerializerSpec) {
		t.Run("UnixSocketWith"+name, func(t *testing.T) {
			router, err := xconn.NewRouter(nil)
			require.NoError(t, err)
			err = router.AddRealm("unix", &xconn.RealmConfig{})
			require.NoError(t, err)
			server := xconn.NewServer(router, nil, nil)

			t.Run("websocket-over-unix", func(t *testing.T) {
				tmpFile := createUnixPath(t)
				path := "unix+ws://" + tmpFile

				closer, err := server.ListenAndServeWebSocket("unix", tmpFile)
				require.NoError(t, err)
				t.Cleanup(func() { _ = closer.Close() })

				session, err := xconn.ConnectAnonymous(context.Background(), path, "unix")
				require.NoError(t, err)
				require.NotNil(t, session)
			})

			t.Run("rawsocket-over-unix", func(t *testing.T) {
				tmpFile := createUnixPath(t)
				closer, err := server.ListenAndServeRawSocket("unix", tmpFile)
				require.NoError(t, err)
				t.Cleanup(func() { _ = closer.Close() })

				path := "unix://" + tmpFile
				session, err := xconn.ConnectAnonymous(context.Background(), path, "unix")
				require.NoError(t, err)
				require.NotNil(t, session)

				path = "unix+rs://" + tmpFile
				session, err = xconn.ConnectAnonymous(context.Background(), path, "unix")
				require.NoError(t, err)
				require.NotNil(t, session)
			})
		})
	})
}

func TestAddRealm(t *testing.T) {
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	err = router.AddRealm(realmName, xconn.DefaultRealmConfig())
	require.NoError(t, err)

	err = router.AddRealm(realmName, xconn.DefaultRealmConfig())
	require.EqualError(t, err, fmt.Sprintf("realm '%s' already registered", realmName))
}

func TestConcurrentLargeRawSocketCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	defer router.Close()
	err = router.AddRealm("realm1", &xconn.RealmConfig{})
	require.NoError(t, err)

	err = router.AddRealmRole("realm1", xconn.RealmRole{Name: "anonymous", Permissions: []xconn.Permission{{
		URI:            "",
		MatchPolicy:    "prefix",
		AllowCall:      true,
		AllowRegister:  true,
		AllowPublish:   true,
		AllowSubscribe: true,
	}}})
	require.NoError(t, err)

	server := xconn.NewServer(router, nil, nil)
	listener, err := server.ListenAndServeRawSocket(xconn.NetworkTCP, "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	client := xconn.Client{SerializerSpec: xconn.CBORSerializerSpec}
	uri := "rs://" + listener.Addr().String()
	caller, err := client.Connect(ctx, uri, "realm1")
	require.NoError(t, err)
	defer caller.Close()
	callee, err := client.Connect(ctx, uri, "realm1")
	require.NoError(t, err)
	defer callee.Close()

	response := callee.Register(
		"io.xconn.proto",
		func(ctx context.Context, invocation *xconn.Invocation) *xconn.Result {
			return xconn.NewResult(invocation.Args()...)
		},
	).SendContext(ctx)
	require.NoError(t, response.Err)

	// The 1 MiB limit includes the encoded CALL envelope.
	oversized := caller.Call("io.xconn.proto").Arg(make([]byte, 1<<20)).SendContext(ctx)
	require.ErrorContains(t, oversized.Err, "rawsocket send limit exceeded")

	data := bytes.Repeat([]byte{0, 1, 127, 255}, 1<<17)
	var replies [10]*xconn.Result
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() {
			replies[i] = caller.Call("io.xconn.proto").Arg(data).Arg(i).SendContext(ctx)
		})
	}
	wg.Wait()

	for i, reply := range replies {
		require.NotNil(t, reply)
		require.NoError(t, reply.Err)
		require.Equal(t, int64(i), reply.ArgInt64Or(1, -1))
		got, err := reply.ArgBytes(0)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got), "the echoed payload changed")
	}
}
