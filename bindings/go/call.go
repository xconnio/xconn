package xconn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// StreamResults selects whether a stream requests intermediate results.
type StreamResults uint8

const (
	ResultsDefault StreamResults = iota // Requests progressive results, preserving the default.
	ResultsFinalOnly
	ResultsProgressive
)

// StreamOptions configures an RPC stream. Zero BufferSize uses the default (32).
// ResultsDefault requests progressive results; ResultsFinalOnly requests only the final reply.
type StreamOptions struct {
	ProgressiveInput bool
	Results          StreamResults
	BufferSize       int
}

// Call owns one RPC. Write/End and Receive may run concurrently; only one Receive may be pending.
// Close unfinished calls to cancel remote work and release their native resources.
type Call struct {
	handle    uint64
	ctx       context.Context
	parent    context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	terminal  error
	stop      func() bool
	receiving atomic.Bool
	pending   <-chan callReply
}

type callReply struct {
	value any
	err   error
}

// Stream starts a call with a background lifetime context. Accepts zero or one options value.
func (r *CallRequest) Stream(options ...StreamOptions) (*Call, error) {
	return r.StreamContext(context.Background(), options...)
}

// StreamContext starts a call bound to ctx. Accepts zero or one options value.
func (r *CallRequest) StreamContext(ctx context.Context, options ...StreamOptions) (*Call, error) {
	if len(options) > 1 {
		return nil, fmt.Errorf("Stream accepts at most one StreamOptions value")
	}

	if r.session == nil {
		return nil, fmt.Errorf("CallRequest is not attached to a session")
	}

	config := StreamOptions{BufferSize: 32}
	if len(options) == 1 {
		config = options[0]

		if config.BufferSize == 0 {
			config.BufferSize = 32
		}
	}

	if config.Results > ResultsProgressive {
		return nil, fmt.Errorf("invalid stream results mode")
	}

	if config.BufferSize < 1 || config.BufferSize > 65536 {
		return nil, fmt.Errorf("result buffer size must be between 1 and 65536")
	}

	for _, arg := range r.args {
		if streamSource(arg) != nil {
			return nil, fmt.Errorf("transport stream arguments currently require SendContext")
		}
	}

	session, err := r.selectSession(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !r.state.CompareAndSwap(callRequestReady, callRequestStreaming) {
		return nil, fmt.Errorf("call request already started")
	}
	lifetime, cancel := context.WithCancel(ctx)
	value, err := session.request(lifetime, "stream_open", map[string]any{
		"uri": r.procedure, "args": r.args, "kwargs": r.kwargs, "options": r.options,
		"progressive_input": config.ProgressiveInput, "buffer_size": config.BufferSize,
		"progressive_results": config.Results != ResultsFinalOnly,
	})

	if err != nil {
		cancel()
		return nil, err
	}

	call := &Call{
		handle: nativeUint64(nativeFields(value)["handle"]),
		ctx:    lifetime,
		parent: ctx,
		cancel: cancel,
	}

	call.mu.Lock()
	call.stop = context.AfterFunc(lifetime, func() { call.terminate(lifetime.Err(), true) })
	call.mu.Unlock()
	return call, nil
}

// Receive returns progress updates, then the final Result, then io.EOF.
// Application errors are returned through error, retaining their WAMP URI and payload.
// Cancelling ctx stops this wait. A later Receive can still read the reply.
func (c *Call) Receive(ctx context.Context) (*Result, error) {
	if !c.receiving.CompareAndSwap(false, true) {
		return nil, fmt.Errorf("another Receive is already pending")
	}

	defer c.receiving.Store(false)
	c.mu.Lock()

	if c.closed {
		err := c.terminal
		c.terminal = io.EOF
		c.mu.Unlock()
		c.pending = nil
		return nil, err
	}

	c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, c.receiveWaitError(err)
	}

	if c.pending == nil {
		// Keep the native receive alive across interrupted waits so a reply
		// arriving at the deadline can still be read by the next waiter.
		pending := make(chan callReply, 1)
		c.pending = pending
		go func() {
			value, err := invoke(c.ctx, "stream_receive", map[string]any{"handle": c.handle})
			pending <- callReply{value: value, err: err}
		}()
	}

	var reply callReply
	select {
	case <-ctx.Done():
		return nil, c.receiveWaitError(ctx.Err())
	case reply = <-c.pending:
		c.pending = nil
	}

	if err := reply.err; err != nil {
		c.terminate(err, false)
		c.mu.Lock()

		if !errors.Is(c.terminal, io.EOF) {
			err = c.terminal
			c.terminal = io.EOF
		}

		c.mu.Unlock()
		return nil, err
	}

	if reply.value == nil {
		c.terminate(io.EOF, false)
		return nil, io.EOF
	}

	result := decodeResult(reply.value)
	if result.Details["progress"] != true {
		c.terminate(io.EOF, false)
	}

	return result, nil
}

func (c *Call) receiveWaitError(err error) error {
	// A cancelled parent closes its Done channel before it cancels the call's own context.
	cause := c.ctx.Err()
	if cause == nil {
		cause = c.parent.Err()
	}
	if cause != nil {
		c.terminate(cause, true)
		c.mu.Lock()
		err = c.terminal
		c.terminal = io.EOF
		c.mu.Unlock()
		c.pending = nil
	}
	return err
}

// Write sends an intermediate progressive input.
func (c *Call) Write(ctx context.Context, args []any, kwargs map[string]any) error {
	return c.input(ctx, args, kwargs, false)
}

// End sends the final input; results can continue afterward.
func (c *Call) End(ctx context.Context, args []any, kwargs map[string]any) error {
	return c.input(ctx, args, kwargs, true)
}

func (c *Call) input(ctx context.Context, args []any, kwargs map[string]any, finish bool) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()

	if closed {
		return fmt.Errorf("call is finished")
	}

	_, err := invoke(
		ctx,
		"stream_input",
		map[string]any{"handle": c.handle, "args": args, "kwargs": kwargs, "finish": finish},
	)

	if ctx.Err() != nil {
		c.terminate(ctx.Err(), true)
	}

	return err
}

// Cancel requests killnowait cancellation. It is idempotent.
func (c *Call) Cancel() error {
	c.terminate(context.Canceled, true)
	return nil
}

// Close releases the call, cancelling unfinished work. It is idempotent.
func (c *Call) Close() error { return c.Cancel() }

func (c *Call) terminate(cause error, report bool) {
	c.mu.Lock()

	if c.closed {
		c.mu.Unlock()
		return
	}

	c.closed = true
	c.terminal = io.EOF

	if report {
		c.terminal = cause
	}

	stop := c.stop
	c.mu.Unlock()

	if stop != nil {
		stop()
	}

	closeHandle(c.handle)
	c.cancel()
}
