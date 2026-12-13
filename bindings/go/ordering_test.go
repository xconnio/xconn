package xconn_test

import (
	"context"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/serializers"
	"github.com/xconnio/xconn/bindings/go/util"
)

const orderedCount = 100

// jitter delays a handler so that handlers running concurrently finish out of order.
func jitter() {
	time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond)
}

func sequence(n int) []int {
	values := make([]int, n)
	for i := range values {
		values[i] = i
	}

	return values
}

func TestEventsArriveInPublishOrder(t *testing.T) {
	subscriber, publisher := connectedLocalSessions(t, &serializers.MsgPackSerializer{})
	var mu sync.Mutex
	received := make([]int, 0, orderedCount)
	done := make(chan struct{})
	subscribed := subscriber.Subscribe("ordered.events", func(event *xconn.Event) {
		jitter()
		value, _ := util.AsInt(event.Args()[0])
		mu.Lock()
		defer mu.Unlock()

		received = append(received, value)
		if len(received) == orderedCount {
			close(done)
		}
	}).Send()
	require.NoError(t, subscribed.Err)

	for i := range orderedCount {
		require.NoError(t, publisher.Publish("ordered.events").Args(i).Acknowledge(true).Send().Err)
	}

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for events")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, sequence(orderedCount), received)
}

func TestProgressiveInputArrivesInOrder(t *testing.T) {
	callee, caller := connectedLocalSessions(t, &serializers.MsgPackSerializer{})
	var mu sync.Mutex
	received := make([]int, 0, orderedCount)
	registered := callee.Register("ordered.chunks",
		func(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
			jitter()
			value, _ := util.AsInt(invocation.Args()[0])
			mu.Lock()
			received = append(received, value)
			mu.Unlock()
			if invocation.Progress() {
				return xconn.NewResultError(xconn.ErrNoResult)
			}

			return xconn.NewResult("done")
		}).Send()
	require.NoError(t, registered.Err)

	ctx := t.Context()
	call, err := caller.Call("ordered.chunks").Arg(0).
		StreamContext(ctx, xconn.StreamOptions{ProgressiveInput: true, Results: xconn.ResultsFinalOnly})
	require.NoError(t, err)
	defer call.Close()

	for chunk := 1; chunk < orderedCount-1; chunk++ {
		require.NoError(t, call.Write(ctx, []any{chunk}, nil))
	}
	require.NoError(t, call.End(ctx, []any{orderedCount - 1}, nil))
	result, err := call.Receive(ctx)
	require.NoError(t, err)
	require.Equal(t, "done", result.ArgStringOr(0, ""))

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, sequence(orderedCount), received)
}

func TestCancelledProgressiveInputSkipsQueuedChunks(t *testing.T) {
	callee, caller := connectedLocalSessions(t, &serializers.MsgPackSerializer{})
	var runs atomic.Int32
	started := make(chan struct{})
	registered := callee.Register("ordered.cancel",
		func(ctx context.Context, _ *xconn.Invocation) *xconn.Result {
			if runs.Add(1) == 1 {
				close(started)
				<-ctx.Done()
			}

			return xconn.NewResultError(xconn.ErrNoResult)
		}).Send()
	require.NoError(t, registered.Err)

	ctx := t.Context()
	call, err := caller.Call("ordered.cancel").Arg(0).
		StreamContext(ctx, xconn.StreamOptions{ProgressiveInput: true, Results: xconn.ResultsFinalOnly})
	require.NoError(t, err)
	<-started
	for chunk := 1; chunk <= 5; chunk++ {
		require.NoError(t, call.Write(ctx, []any{chunk}, nil))
	}
	// Let the chunks queue behind the first before cancelling.
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, call.Cancel())

	time.Sleep(300 * time.Millisecond)
	require.Equal(t, int32(1), runs.Load())
}

func TestEventsContinueAfterHandlerExitsGoroutine(t *testing.T) {
	subscriber, publisher := connectedLocalSessions(t, &serializers.MsgPackSerializer{})
	received := make(chan int, 2)
	subscribed := subscriber.Subscribe("ordered.exit", func(event *xconn.Event) {
		value, _ := util.AsInt(event.Args()[0])
		received <- value
		if value == 0 {
			runtime.Goexit()
		}
	}).Send()
	require.NoError(t, subscribed.Err)

	for i := range 2 {
		require.NoError(t, publisher.Publish("ordered.exit").Args(i).Acknowledge(true).Send().Err)
	}

	for want := range 2 {
		select {
		case value := <-received:
			require.Equal(t, want, value)
		case <-time.After(5 * time.Second):
			t.Fatalf("event %d was not delivered", want)
		}
	}
}
