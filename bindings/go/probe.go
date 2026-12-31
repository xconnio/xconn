package xconn

import (
	"context"
	"fmt"
)

// probeBuffer is how many updates of a watch can wait to be read. The call fails if there are more, so it
// is the largest size allowed.
const probeBuffer = 65536

// ProbeBuilder chooses what to probe a URI for.
type ProbeBuilder struct {
	session *Session
	uri     string
}

// ProbeRequest asks the router whether a procedure has a callee or a topic has another subscriber.
type ProbeRequest struct {
	session *Session
	uri     string
	kind    string
}

type ProbeResponse struct {
	Available bool
	Err       error
}

// ProbeWatcher is an open watch started by ProbeRequest.Watch.
type ProbeWatcher struct {
	cancel context.CancelFunc
}

// Probe prepares a check for callees or subscribers. It needs the probe permission on the URI.
func (s *Session) Probe(uri string) *ProbeBuilder {
	return &ProbeBuilder{session: s, uri: uri}
}

// Callees looks for a callee that a call to this procedure can reach, including this session.
func (b *ProbeBuilder) Callees() *ProbeRequest {
	return &ProbeRequest{session: b.session, uri: b.uri, kind: "callees"}
}

// Subscribers looks for another session subscribed to this topic, directly or by a pattern.
func (b *ProbeBuilder) Subscribers() *ProbeRequest {
	return &ProbeRequest{session: b.session, uri: b.uri, kind: "subscribers"}
}

// Send checks once. Sessions can come and go at any time, so treat the answer as a hint.
func (p *ProbeRequest) Send() ProbeResponse {
	return p.SendContext(context.Background())
}

func (p *ProbeRequest) SendContext(ctx context.Context) ProbeResponse {
	result := p.call().SendContext(ctx)
	if result.Err != nil {
		return ProbeResponse{Err: result.Err}
	}

	available, err := decodeProbe(result)
	return ProbeResponse{Available: available, Err: err}
}

// Wait returns once there is a callee or subscriber, immediately if there already is.
// It fails if ctx ends or the session disconnects first.
func (p *ProbeRequest) Wait(ctx context.Context) error {
	call, available, err := p.open(ctx)
	if err != nil {
		return err
	}
	defer call.Close()

	for !available {
		if available, err = receiveProbe(ctx, call); err != nil {
			return err
		}
	}

	return nil
}

// Watch calls handler with whether there is a callee or subscriber, then whenever the first one arrives or
// the last one leaves. Calls never overlap, and changes that are undone while the handler runs are skipped.
// The watch ends when ctx ends, the watcher is closed or the session disconnects.
func (p *ProbeRequest) Watch(ctx context.Context, handler func(available bool)) (*ProbeWatcher, error) {
	if handler == nil {
		return nil, fmt.Errorf("probe handler is required")
	}

	ctx, cancel := context.WithCancel(ctx)
	call, available, err := p.open(ctx)
	if err != nil {
		cancel()
		return nil, err
	}

	// Keep only the latest state while the handler runs.
	latest := make(chan bool, 1)
	latest <- available
	go func() {
		defer close(latest)
		for {
			available, err := receiveProbe(ctx, call)
			if err != nil {
				return
			}

			select {
			case <-latest:
			default:
			}
			latest <- available
		}
	}()
	go func() {
		defer cancel()
		deliverProbes(ctx, latest, handler)
	}()
	return &ProbeWatcher{cancel: cancel}, nil
}

// deliverProbes calls handler with each state that differs from the last one it received.
func deliverProbes(ctx context.Context, latest <-chan bool, handler func(available bool)) {
	delivered, last := false, false
	for available := range latest {
		if ctx.Err() != nil {
			return
		}

		if !delivered || available != last {
			delivered, last = true, available
			handler(available)
		}
	}
}

// Close ends the watch. It does not wait for a handler that is running, so a handler can call it.
func (w *ProbeWatcher) Close() error {
	w.cancel()
	return nil
}

func (p *ProbeRequest) call() *CallRequest {
	return p.session.Call("io.xconn.probe").Args(p.uri, p.kind)
}

// open starts a watch and waits for the current state.
func (p *ProbeRequest) open(ctx context.Context) (*Call, bool, error) {
	call, err := p.call().Kwarg("watch", true).StreamContext(ctx, StreamOptions{BufferSize: probeBuffer})
	if err != nil {
		return nil, false, err
	}

	available, err := receiveProbe(ctx, call)
	if err != nil {
		_ = call.Close()
		return nil, false, err
	}

	return call, available, nil
}

func receiveProbe(ctx context.Context, call *Call) (bool, error) {
	result, err := call.Receive(ctx)
	if err != nil {
		return false, err
	}

	if result.Details["progress"] != true {
		return false, fmt.Errorf("the router did not keep the watch open")
	}

	return decodeProbe(result)
}

func decodeProbe(result *Result) (bool, error) {
	if len(result.Args) == 1 {
		if available, ok := result.Args[0].(bool); ok {
			return available, nil
		}
	}

	return false, fmt.Errorf("invalid probe result")
}
