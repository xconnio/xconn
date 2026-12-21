package xconn_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xconn "github.com/xconnio/xconn/bindings/go"
)

func TestQUICListenerServesURLSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	t.Cleanup(router.Close)
	require.NoError(t, router.AddRealm("quic", &xconn.RealmConfig{Roles: []xconn.RealmRole{{
		Name: "anonymous",
		Permissions: []xconn.Permission{{
			URI: "test.", MatchPolicy: "prefix", AllowCall: true, AllowRegister: true,
		}},
	}}}))
	listener, err := router.ListenQUIC(ctx, "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	session, err := xconn.ConnectAnonymous(ctx, "quic://"+listener.Address, "quic")
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	require.Equal(t, "quic", session.Transport())

	require.NoError(
		t,
		session.Register("test.echo", func(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
			return xconn.NewResult(invocation.Args()...)
		}).SendContext(ctx).Err,
	)
	response := session.Call("test.echo").Arg("hello").SendContext(ctx)
	require.NoError(t, response.Err)
	require.Equal(t, "hello", response.ArgStringOr(0, ""))
	require.NoError(t, session.Close())
}

func TestQUICSuppliedCertificate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"edge.example"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	defer router.Close()
	require.NoError(t, router.AddRealm("realm", nil))
	listener, err := router.ListenQUICWithCertificate(ctx, "127.0.0.1:0", tls.Certificate{
		Certificate: [][]byte{der}, PrivateKey: key,
	})
	require.NoError(t, err)
	defer listener.Close()
	require.Equal(t, der, listener.Certificate)
	// Clients trust any certificate on a loopback address.
	session, err := xconn.ConnectAnonymous(ctx, "quic://"+listener.Address, "realm")
	require.NoError(t, err)
	require.NoError(t, session.Close())
	wrongKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	_, err = router.ListenQUICWithCertificate(ctx, "127.0.0.1:0", tls.Certificate{
		Certificate: [][]byte{der}, PrivateKey: wrongKey,
	})
	require.Error(t, err, "a mismatched certificate and private key must be rejected")
}

func TestQUICIdleSessionRemainsAlive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	defer router.Close()
	require.NoError(t, router.AddRealm("idle", nil))
	listener, err := router.ListenQUIC(ctx, "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	session, err := xconn.ConnectAnonymous(ctx, "quic://"+listener.Address, "idle")
	require.NoError(t, err)
	defer session.Close()
	// Exceed QUIC's default 30-second idle timeout without sending WAMP traffic.
	time.Sleep(35 * time.Second)
	require.True(t, session.Connected())
	// A WAMP error is a reply from the router, so the connection is open.
	require.ErrorContains(t, session.Call("idle.missing").SendContext(ctx).Err, "wamp.error.")
}
