package xconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"sync"
)

// WebTransportListener serves WAMP sessions and RPC streams.
type WebTransportListener struct {
	handle      uint64
	callbacks   *foreignCallbacks
	Address     string
	Certificate []byte
	done        chan struct{}
	once        sync.Once
}

// Done is closed when the listener stops accepting connections, because it was closed or its
// socket failed.
func (l *WebTransportListener) Done() <-chan struct{} { return l.done }

// ListenWebTransport serves one HTTP/3 CONNECT path using the supplied certificate.
func (s *Server) ListenWebTransport(
	ctx context.Context,
	address, path string,
	certificate tls.Certificate,
) (*WebTransportListener, error) {

	key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		return nil, err
	}
	chain := make([]any, len(certificate.Certificate))
	for i, der := range certificate.Certificate {
		chain[i] = der
	}
	fields := map[string]any{
		"handle":       s.router.handle,
		"address":      address,
		"path":         path,
		"certificates": chain,
		"private_key":  key,
	}
	if err := serverConfiguration(fields, s.config); err != nil {
		return nil, err
	}

	var callbacks *foreignCallbacks
	if s.authenticator != nil {
		callbacks, err = newForeignCallbacks(ctx, s.authenticate)
		if err != nil {
			return nil, err
		}
		methods := s.authenticator.Methods()
		names := make([]string, len(methods))
		for i, method := range methods {
			names[i] = string(method)
		}
		fields["server_auth"] = map[string]any{"callback": callbacks.handle, "methods": names}
	}
	value, err := invoke(ctx, "webtransport_listen", fields)
	if err != nil {
		if callbacks != nil {
			callbacks.close()
		}
		return nil, err
	}
	fields = nativeFields(value)
	listener := &WebTransportListener{handle: nativeUint64(fields["handle"]), callbacks: callbacks,
		Address: stringField(fields, "address"), Certificate: fields["certificate"].([]byte),
		done: make(chan struct{})}
	go waitListener(context.WithoutCancel(ctx), listener.handle, listener.done)
	s.router.mu.Lock()
	if s.router.closed {
		s.router.mu.Unlock()
		_ = listener.Close()
		return nil, fmt.Errorf("router closed")
	}
	s.router.listeners = append(s.router.listeners, &Listener{closer: listener})
	s.router.mu.Unlock()
	s.mu.Lock()
	s.listeners = append(s.listeners, &Listener{closer: listener})
	s.mu.Unlock()
	return listener, nil
}

func (l *WebTransportListener) Close() error {
	l.once.Do(func() {
		closeHandle(l.handle)
		if l.callbacks != nil {
			l.callbacks.close()
		}
	})
	return nil
}
