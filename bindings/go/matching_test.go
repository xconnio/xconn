package xconn_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
	"github.com/xconnio/xconn/bindings/go/protocol"
)

func TestPatternMatching(t *testing.T) {
	tests := []struct {
		name      string
		uri       string
		register  func(*xconn.RegisterRequest) *xconn.RegisterRequest
		subscribe func(*xconn.SubscribeRequest) *xconn.SubscribeRequest
		matching  []string
		others    []string
	}{
		{
			name:      protocol.MatchExact,
			uri:       "app.clock",
			register:  func(r *xconn.RegisterRequest) *xconn.RegisterRequest { return r },
			subscribe: func(r *xconn.SubscribeRequest) *xconn.SubscribeRequest { return r },
			matching:  []string{"app.clock"},
			others:    []string{"app.clock.on", "app.clocks", "app"},
		},
		{
			name:      protocol.MatchPrefix,
			uri:       "app.lamp.",
			register:  (*xconn.RegisterRequest).Prefix,
			subscribe: (*xconn.SubscribeRequest).Prefix,
			matching:  []string{"app.lamp.on", "app.lamp.on.now"},
			others:    []string{"app.lamp", "app.fan.on"},
		},
		{
			name:      protocol.MatchWildcard,
			uri:       "app..on",
			register:  (*xconn.RegisterRequest).Wildcard,
			subscribe: (*xconn.SubscribeRequest).Wildcard,
			matching:  []string{"app.lamp.on", "app.fan.on"},
			others:    []string{"app.lamp.off", "app.on", "app.lamp.on.now"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session, other := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
			defer session.Close()
			defer other.Close()
			require.NoError(t, test.register(session.Register(test.uri,
				func(context.Context, *xconn.Invocation) *xconn.Result { return xconn.NewResult("done") })).Send().Err)
			events := make(chan *xconn.Event, 10)
			require.NoError(t, test.subscribe(session.Subscribe(test.uri,
				func(event *xconn.Event) { events <- event })).Send().Err)

			for _, uri := range test.others {
				require.EqualError(t, other.Call(uri).Send().Err, "wamp.error.no_such_procedure", uri)
				require.NoError(t, other.Publish(uri).Arg(uri).Acknowledge(true).Send().Err)
			}
			for _, uri := range test.matching {
				require.NoError(t, other.Call(uri).Send().Err, uri)
				require.NoError(t, other.Publish(uri).Arg(uri).Acknowledge(true).Send().Err)
				// Events arrive in order, so the others were not delivered.
				require.Equal(t, uri, receiveEvent(t, events).ArgStringOr(0, ""))
			}
		})
	}
}

func TestInvocationPolicies(t *testing.T) {
	tests := map[string][]string{
		protocol.InvokeFirst:      {"a", "a", "a", "a"},
		protocol.InvokeLast:       {"b", "b", "b", "b"},
		protocol.InvokeRoundRobin: {"a", "b", "a", "b"},
		protocol.InvokeRandom:     nil,
		protocol.InvokeSingle:     nil,
	}
	for policy, expected := range tests {
		t.Run(policy, func(t *testing.T) {
			first, second := connectedLocalSessions(t, xconn.CBORSerializerSpec.Serializer())
			defer first.Close()
			defer second.Close()
			register := func(session *xconn.Session, name string) error {
				return session.Register("work", func(context.Context, *xconn.Invocation) *xconn.Result {
					return xconn.NewResult(name)
				}).Invoke(policy).Send().Err
			}
			require.NoError(t, register(first, "a"))
			if policy == protocol.InvokeSingle {
				require.EqualError(t, register(second, "b"), "wamp.error.procedure_already_exists")
				return
			}
			require.NoError(t, register(second, "b"))

			var callees []string
			for range 4 {
				result := first.Call("work").Send()
				require.NoError(t, result.Err)
				callees = append(callees, result.ArgStringOr(0, ""))
			}
			if policy == protocol.InvokeRandom {
				require.Subset(t, []string{"a", "b"}, callees)
			} else {
				require.Equal(t, expected, callees)
			}
		})
	}
}
