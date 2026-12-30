package xconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/protocol"
)

func TestBuildersMergeOptions(t *testing.T) {
	var session *xconn.Session
	shared := map[string]any{"a": 1, "b": 1}
	expected := map[string]any{"a": 1, "b": 2, "c": false}

	require.Equal(t, expected, session.Register("test", nil).
		Option("a", 0).Options(shared).Option("b", 2).Options(map[string]any{"c": false}).ToRegister(1).Options())
	require.Equal(t, expected, session.Subscribe("test", nil).
		Option("a", 0).Options(shared).Option("b", 2).Options(map[string]any{"c": false}).ToSubscribe(1).Options())
	require.Equal(t, expected, session.Publish("test").
		Option("a", 0).Options(shared).Option("b", 2).Options(map[string]any{"c": false}).ToPublish(1).Options())
	require.Equal(t, map[string]any{"a": 1, "b": 2},
		session.Publish("test").Options(shared).Option("b", 2).ToPublish(1).Options())
	require.Equal(t, map[string]any{"a": 1, "b": 1}, shared, "the caller's map must not change")

	// Helpers and options follow the same rule.
	require.Equal(t, map[string]any{protocol.OptAcknowledge: true, "exclude_me": false, "disclose_me": true},
		session.Publish("test").Acknowledge(true).DiscloseMe(false).
			Options(map[string]any{"exclude_me": true, "disclose_me": true}).ExcludeMe(false).ToPublish(1).Options())
	require.Equal(t,
		map[string]any{protocol.OptionMatch: protocol.MatchWildcard, protocol.OptionInvoke: protocol.InvokeLast},
		session.Register("test", nil).Prefix().Invoke(protocol.InvokeLast).
			Options(map[string]any{protocol.OptionMatch: protocol.MatchWildcard}).ToRegister(1).Options())
}

func TestBuildersMergePayloads(t *testing.T) {
	callee, caller := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
	defer callee.Close()
	defer caller.Close()
	require.NoError(t, callee.Register("echo", func(_ context.Context, inv *xconn.Invocation) *xconn.Result {
		return &xconn.Result{Args: inv.Args(), Kwargs: inv.Kwargs()}
	}).Send().Err)

	args, kwargs := []any{"b", "c"}, map[string]any{"x": "1", "y": "1"}
	call := caller.Call("echo").Arg("a").Args(args...).Args().Arg("d").
		Kwarg("x", "0").Kwargs(kwargs).Kwarg("y", "2").Kwargs(map[string]any{"z": false})
	result := call.Send()
	require.NoError(t, result.Err)
	require.Equal(t, []any{"a", "b", "c", "d"}, result.Args)
	require.Equal(t, map[string]any{"x": "1", "y": "2", "z": false}, result.Kwargs)

	message := caller.Publish("test").Arg("a").Args(args...).Args().Arg("d").
		Kwarg("x", "0").Kwargs(kwargs).Kwarg("y", "2").Kwargs(map[string]any{"z": false}).ToPublish(1)
	require.Equal(t, []any{"a", "b", "c", "d"}, message.Args())
	require.Equal(t, map[string]any{"x": "1", "y": "2", "z": false}, message.KwArgs())
	message = caller.Publish("test").Kwargs(kwargs).Kwarg("y", "2").ToPublish(1)
	require.Equal(t, map[string]any{"x": "1", "y": "2"}, message.KwArgs())
	require.Equal(t, []any{"b", "c"}, args, "the caller's slice must not change")
	require.Equal(t, map[string]any{"x": "1", "y": "1"}, kwargs, "the caller's map must not change")
}

func TestBuildersKeepExplicitlyEmptyArguments(t *testing.T) {
	const uri = "test"
	var session *xconn.Session
	call := func() *xconn.CallRequest { return session.Call(uri) }
	publish := func() *xconn.PublishRequest { return session.Publish(uri) }
	empty := []any{}

	for _, args := range [][]any{
		xconn.CallArgs(call()), xconn.CallArgs(call().Args()),
		publish().ToPublish(1).Args(), publish().Args().ToPublish(1).Args(),
	} {
		require.Nil(t, args, "omitted arguments")
	}
	for _, args := range [][]any{
		xconn.CallArgs(call().Args(empty...)), xconn.CallArgs(call().Args(empty...).Args()),
		publish().Args(empty...).ToPublish(1).Args(), publish().Args(empty...).Args().ToPublish(1).Args(),
	} {
		require.Equal(t, empty, args, "explicitly empty arguments")
	}
	for _, args := range [][]any{
		xconn.CallArgs(call().Arg(1).Args(empty...)), xconn.CallArgs(call().Args(empty...).Arg(1)),
		publish().Arg(1).Args(empty...).ToPublish(1).Args(), publish().Args(empty...).Arg(1).ToPublish(1).Args(),
	} {
		require.Equal(t, []any{1}, args)
	}
	require.Equal(t, []any{int64(16), uint64(1), map[string]any{}, uri, empty},
		publish().Args(empty...).ToPublish(1).Marshal())
}

func TestCallOptionsKeepTimeout(t *testing.T) {
	callee, caller := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
	defer callee.Close()
	defer caller.Close()
	require.NoError(t, callee.Register("wait", func(ctx context.Context, _ *xconn.Invocation) *xconn.Result {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
		return nil
	}).Send().Err)

	result := caller.Call("wait").CallTimeout(20 * time.Millisecond).Options(map[string]any{"x_test": 1}).Send()
	require.EqualError(t, result.Err, "wamp.error.timeout")
}

func TestResponsesExposeIDs(t *testing.T) {
	session, other := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
	defer session.Close()
	defer other.Close()

	registration := session.Register("test", echo).Send()
	require.NoError(t, registration.Err)
	require.NotZero(t, registration.ID())
	refused := other.Register("test", echo).Send()
	require.Error(t, refused.Err)
	require.Zero(t, refused.ID())

	// Sessions that subscribe to the same topic share a subscription.
	first := session.Subscribe("test", func(*xconn.Event) {}).Send()
	require.NoError(t, first.Err)
	require.NotZero(t, first.ID())
	second := other.Subscribe("test", func(*xconn.Event) {}).Send()
	require.NoError(t, second.Err)
	require.Equal(t, first.ID(), second.ID())
	require.Zero(t, session.Subscribe("test", nil).Send().ID())
}
