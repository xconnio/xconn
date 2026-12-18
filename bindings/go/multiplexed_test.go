package xconn_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xconn "github.com/xconnio/xconn/bindings/go"
)

func TestMultiplexedSessionReservesRawStreams(t *testing.T) {
	for _, transport := range []string{"quic", "webtransport"} {
		t.Run(transport, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			router, err := xconn.NewRouter(nil)
			require.NoError(t, err)
			defer router.Close()
			require.NoError(t, router.AddRealm("realm", nil))
			server := xconn.NewServer(router, nil, nil)
			defer server.Close()
			identity, err := xconn.GenerateSelfSignedTLSConfig()
			require.NoError(t, err)
			parsed, err := x509.ParseCertificate(identity.Certificates[0].Certificate[0])
			require.NoError(t, err)
			roots := x509.NewCertPool()
			roots.AddCert(parsed)
			trust := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}
			var session xconn.MultiplexedSession
			if transport == "quic" {
				listener, err := server.ListenQUIC(ctx, "127.0.0.1:0", &identity.Certificates[0])
				require.NoError(t, err)
				connected, err := xconn.ConnectQUIC(
					ctx,
					listener.Address,
					"realm",
					&xconn.QUICDialerConfig{TLSConfig: trust},
				)
				require.NoError(t, err)
				defer connected.Connection().Close()
				defer connected.Close()
				second, err := connected.OpenSession(ctx, "realm", nil)
				require.NoError(t, err)
				defer second.Close()
				require.NoError(t, second.Close())
				require.True(t, connected.Connected())
				session = connected
			} else {
				listener, err := server.ListenWebTransport(ctx, "127.0.0.1:0", "/wamp", identity.Certificates[0])
				require.NoError(t, err)
				connected, err := xconn.ConnectWebTransport(
					ctx, "https://"+listener.Address+"/wamp", "realm",
					&xconn.WebTransportDialerConfig{TLSClientConfig: trust},
				)
				require.NoError(t, err)
				defer connected.Connection().Close()
				defer connected.Close()
				session = connected
			}
			_, err = session.OpenStream()
			require.ErrorContains(t, err, "raw streams are reserved")
		})
	}
}
