package xconn_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xconn "github.com/xconnio/xconn/bindings/go"
)

func TestWebTransportListenerServesURLSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Minute),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	defer router.Close()
	require.NoError(
		t,
		router.AddRealm(
			"realm",
			&xconn.RealmConfig{
				Roles: []xconn.RealmRole{
					{
						Name: "anonymous",
						Permissions: []xconn.Permission{
							{URI: "", MatchPolicy: "prefix", AllowCall: true, AllowRegister: true},
						},
					},
				},
			},
		),
	)
	server := xconn.NewServer(router, nil, nil)
	defer server.Close()
	listener, err := server.ListenWebTransport(
		ctx,
		"127.0.0.1:0",
		"/wamp",
		tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
	)
	require.NoError(t, err)
	defer listener.Close()
	address := "https://" + listener.Address + "/wamp"
	// Clients trust any certificate on a loopback address.
	session, err := xconn.ConnectAnonymous(ctx, address, "realm")
	require.NoError(t, err)
	defer session.Close()
	second, err := (&xconn.Client{SerializerSpec: xconn.CBORSerializerSpec}).Connect(ctx, address, "realm")
	require.NoError(t, err)
	defer second.Close()
	require.NoError(
		t,
		second.Register("echo", func(_ context.Context, inv *xconn.Invocation) *xconn.Result {
			return xconn.NewResult(inv.Args()...)
		}).SendContext(ctx).Err,
	)
	require.Equal(
		t,
		"hello",
		session.Call("echo").Arg("hello").SendContext(ctx).ArgStringOr(0, ""),
	)
	require.NoError(t, session.Close())
	require.NoError(t, second.Call("echo").SendContext(ctx).Err)
	wrongPath, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	_, err = xconn.ConnectAnonymous(wrongPath, "https://"+listener.Address+"/other", "realm")
	require.Error(t, err)
}
