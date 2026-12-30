package xconn

import (
	"context"
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"github.com/xconnio/xconn/bindings/go/messages"
	"github.com/xconnio/xconn/bindings/go/protocol"
)

// merge copies values into target, which it creates if needed. The last value of a repeated key wins.
func merge(target, values map[string]any) map[string]any {
	if target == nil && values != nil {
		target = make(map[string]any, len(values))
	}

	maps.Copy(target, values)
	return target
}

// appendArgs adds values to target. An explicitly empty list stays distinct from omitted arguments.
func appendArgs(target, values []any) []any {
	if target == nil && values != nil {
		target = make([]any, 0, len(values))
	}

	return append(target, values...)
}

type RegisterRequest struct {
	session *Session

	procedure string
	handler   InvocationHandler
	options   map[string]any
}

func (r *RegisterRequest) Send() RegisterResponse {
	return r.SendContext(context.Background())
}

func (r *RegisterRequest) SendContext(ctx context.Context) RegisterResponse {
	return r.session.register(ctx, r.procedure, r.handler, r.options)
}

func (r *RegisterRequest) Option(key string, value any) *RegisterRequest {
	if r.options == nil {
		r.options = make(map[string]any)
	}

	r.options[key] = value
	return r
}

func (r *RegisterRequest) Options(options map[string]any) *RegisterRequest {
	r.options = merge(r.options, options)
	return r
}

// Prefix registers for every procedure that starts with the URI.
func (r *RegisterRequest) Prefix() *RegisterRequest {
	return r.Option(protocol.OptionMatch, protocol.MatchPrefix)
}

// Wildcard registers for every procedure that matches the URI, in which an empty component matches any.
func (r *RegisterRequest) Wildcard() *RegisterRequest {
	return r.Option(protocol.OptionMatch, protocol.MatchWildcard)
}

// Invoke lets several sessions register the procedure and chooses which one gets each call. The value is one
// of the protocol.Invoke constants. Every session must use the same one. The default, InvokeSingle, allows one.
func (r *RegisterRequest) Invoke(value string) *RegisterRequest {
	if r.options == nil {
		r.options = make(map[string]any)
	}

	r.options["invoke"] = value
	return r
}

func (r *RegisterRequest) ToRegister(requestID uint64) *messages.Register {
	return messages.NewRegister(requestID, r.options, r.procedure)
}

const (
	callRequestReady uint32 = iota
	callRequestSent
	callRequestStreaming
)

type CallRequest struct {
	session *Session
	state   atomic.Uint32

	procedure string
	args      []any
	kwargs    map[string]any
	options   map[string]any
}

func (c *CallRequest) Send() *Result {
	return c.SendContext(context.Background())
}

func (c *CallRequest) SendContext(ctx context.Context) *Result {
	if !c.state.CompareAndSwap(callRequestReady, callRequestSent) && c.state.Load() == callRequestStreaming {
		return &Result{Err: fmt.Errorf("call request already started with Stream")}
	}

	session, err := c.selectSession(ctx)
	if err != nil {
		for _, arg := range c.args {
			if source := streamSource(arg); source != nil && source.reader != nil && source.used.CompareAndSwap(false, true) {
				_ = source.reader.Close()
			}
		}
		return &Result{Err: err}
	}

	result, err := session.callContext(ctx, c.procedure, c.args, c.kwargs, c.options)
	if err != nil {
		return &Result{Err: err}
	}
	return result
}

func (c *CallRequest) selectSession(ctx context.Context) (*Session, error) {
	if c.session == nil {
		return nil, fmt.Errorf("CallRequest is not attached to a session")
	}
	return c.session.callSession(ctx, c.procedure)
}

func (c *CallRequest) Option(key string, value any) *CallRequest {
	if c.options == nil {
		c.options = make(map[string]any)
	}

	c.options[key] = value
	return c
}

func (c *CallRequest) Options(options map[string]any) *CallRequest {
	c.options = merge(c.options, options)
	return c
}

// CallTimeout asks the router to end the call with wamp.error.timeout after the given time, rounded up
// to a millisecond. Zero or less sets no limit. It does not limit how long SendContext waits for a reply.
func (c *CallRequest) CallTimeout(timeout time.Duration) *CallRequest {
	milliseconds := timeout.Milliseconds()
	if timeout%time.Millisecond > 0 {
		milliseconds++
	}
	return c.Option("timeout", max(milliseconds, 0))
}

func (c *CallRequest) Arg(arg any) *CallRequest {
	if c.args == nil {
		c.args = make([]any, 0)
	}

	c.args = append(c.args, arg)
	return c
}

func (c *CallRequest) Args(args ...any) *CallRequest {
	c.args = appendArgs(c.args, args)
	return c
}

func (c *CallRequest) Kwarg(key string, value any) *CallRequest {
	if c.kwargs == nil {
		c.kwargs = make(map[string]any)
	}

	c.kwargs[key] = value
	return c
}

func (c *CallRequest) Kwargs(kwargs map[string]any) *CallRequest {
	c.kwargs = merge(c.kwargs, kwargs)
	return c
}

type SubscribeRequest struct {
	session *Session

	topic   string
	handler EventHandler
	options map[string]any
}

func (r *SubscribeRequest) Send() SubscribeResponse {
	return r.SendContext(context.Background())
}

func (r *SubscribeRequest) SendContext(ctx context.Context) SubscribeResponse {
	return r.session.subscribe(ctx, r.topic, r.handler, r.options)
}

func (r *SubscribeRequest) Option(key string, value any) *SubscribeRequest {
	if r.options == nil {
		r.options = make(map[string]any)
	}

	r.options[key] = value
	return r
}

func (r *SubscribeRequest) Options(options map[string]any) *SubscribeRequest {
	r.options = merge(r.options, options)
	return r
}

// Prefix subscribes to every topic that starts with the URI.
func (r *SubscribeRequest) Prefix() *SubscribeRequest {
	return r.Option(protocol.OptionMatch, protocol.MatchPrefix)
}

// Wildcard subscribes to every topic that matches the URI, in which an empty component matches any.
func (r *SubscribeRequest) Wildcard() *SubscribeRequest {
	return r.Option(protocol.OptionMatch, protocol.MatchWildcard)
}

func (r *SubscribeRequest) ToSubscribe(requestID uint64) *messages.Subscribe {
	return messages.NewSubscribe(requestID, r.options, r.topic)
}

type PublishRequest struct {
	session *Session

	topic   string
	args    []any
	kwargs  map[string]any
	options map[string]any
}

func (p *PublishRequest) Send() PublishResponse {
	return p.SendContext(context.Background())
}

func (p *PublishRequest) SendContext(ctx context.Context) PublishResponse {
	return p.session.publish(ctx, p.topic, p.args, p.kwargs, p.options)
}

func (p *PublishRequest) Option(key string, value any) *PublishRequest {
	if p.options == nil {
		p.options = make(map[string]any)
	}

	p.options[key] = value
	return p
}

func (p *PublishRequest) Options(options map[string]any) *PublishRequest {
	p.options = merge(p.options, options)
	return p
}

func (p *PublishRequest) Acknowledge(value bool) *PublishRequest {
	if p.options == nil {
		p.options = make(map[string]any)
	}

	p.options["acknowledge"] = value
	return p
}

func (p *PublishRequest) ExcludeMe(value bool) *PublishRequest {
	if p.options == nil {
		p.options = make(map[string]any)
	}

	p.options["exclude_me"] = value
	return p
}

// DiscloseMe asks the router to tell subscribers who published the event.
func (p *PublishRequest) DiscloseMe(value bool) *PublishRequest {
	return p.Option("disclose_me", value)
}

func (p *PublishRequest) Arg(arg any) *PublishRequest {
	if p.args == nil {
		p.args = make([]any, 0)
	}

	p.args = append(p.args, arg)
	return p
}

func (p *PublishRequest) Args(args ...any) *PublishRequest {
	p.args = appendArgs(p.args, args)
	return p
}

func (p *PublishRequest) Kwarg(key string, value any) *PublishRequest {
	if p.kwargs == nil {
		p.kwargs = make(map[string]any)
	}

	p.kwargs[key] = value
	return p
}

func (p *PublishRequest) Kwargs(kwArgs map[string]any) *PublishRequest {
	p.kwargs = merge(p.kwargs, kwArgs)
	return p
}

func (p *PublishRequest) ToPublish(requestID uint64) *messages.Publish {
	return messages.NewPublish(requestID, p.options, p.topic, p.args, p.kwargs)
}
