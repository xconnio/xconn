package xconn

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"sync"
)

// QUICListener serves WAMP sessions and RPC streams.
// Listeners may use generated or application-supplied certificates.
type QUICListener struct {
	callbacks   *foreignCallbacks
	handle      uint64
	Address     string
	Certificate []byte
	done        chan struct{}
	once        sync.Once
}

// Done is closed when the listener stops accepting connections, because it was closed or its
// socket failed.
func (l *QUICListener) Done() <-chan struct{} { return l.done }

// ListenQUIC starts a QUIC listener with an ephemeral localhost certificate.
func (r *Router) ListenQUIC(ctx context.Context, address string) (*QUICListener, error) {
	return r.listenQUIC(ctx, map[string]any{"handle": r.handle, "address": address}, nil)
}

// ListenQUICWithCertificate serves a supplied certificate chain and private key.
// TLS verification is client-side; WAMP authenticates application identities.
func (r *Router) ListenQUICWithCertificate(
	ctx context.Context,
	address string,
	certificate tls.Certificate,
) (*QUICListener, error) {
	key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		return nil, err
	}
	chain := make([]any, len(certificate.Certificate))
	for i, der := range certificate.Certificate {
		chain[i] = der
	}
	return r.listenQUIC(
		ctx,
		map[string]any{"handle": r.handle, "address": address, "certificates": chain, "private_key": key},
		nil,
	)
}

func (r *Router) listenQUIC(
	ctx context.Context,
	fields map[string]any,
	callbacks *foreignCallbacks,
) (*QUICListener, error) {
	value, err := invoke(ctx, "quic_listen", fields)
	if err != nil {
		return nil, err
	}
	fields = nativeFields(value)
	listener := &QUICListener{
		callbacks:   callbacks,
		handle:      nativeUint64(fields["handle"]),
		Address:     stringField(fields, "address"),
		Certificate: fields["certificate"].([]byte),
		done:        make(chan struct{}),
	}
	go waitListener(context.WithoutCancel(ctx), listener.handle, listener.done)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = listener.Close()
		return nil, fmt.Errorf("router closed")
	}
	r.listeners = append(r.listeners, &Listener{closer: listener})
	r.mu.Unlock()
	return listener, nil
}

func (l *QUICListener) Close() error {
	l.once.Do(func() {
		closeHandle(l.handle)
		if l.callbacks != nil {
			l.callbacks.close()
		}
	})
	return nil
}

// ListenQUIC serves QUIC with this server's WAMP authentication policy.
// A nil certificate selects the generated localhost development certificate.
func (s *Server) ListenQUIC(ctx context.Context, address string, certificate *tls.Certificate) (*QUICListener, error) {

	fields := map[string]any{"handle": s.router.handle, "address": address}
	if err := serverConfiguration(fields, s.config); err != nil {
		return nil, err
	}

	if certificate != nil {
		key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
		if err != nil {
			return nil, err
		}
		chain := make([]any, len(certificate.Certificate))
		for i, der := range certificate.Certificate {
			chain[i] = der
		}
		fields["certificates"], fields["private_key"] = chain, key
	}
	var callbacks *foreignCallbacks
	if s.authenticator != nil {
		var err error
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
	listener, err := s.router.listenQUIC(ctx, fields, callbacks)
	if err != nil {
		if callbacks != nil {
			callbacks.close()
		}
		return nil, err
	}
	s.mu.Lock()
	s.listeners = append(s.listeners, &Listener{closer: listener})
	s.mu.Unlock()
	return listener, nil
}
