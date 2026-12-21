package xconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xconn "github.com/xconnio/xconn/bindings/go"
)

func TestServerQUICAndWebTransportListenersServeURLSessions(t *testing.T) {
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
			var url string
			if transport == "quic" {
				listener, err := server.ListenQUIC(ctx, "127.0.0.1:0", &identity.Certificates[0])
				require.NoError(t, err)
				url = "quic://" + listener.Address
			} else {
				listener, err := server.ListenWebTransport(ctx, "127.0.0.1:0", "/wamp", identity.Certificates[0])
				require.NoError(t, err)
				url = "https://" + listener.Address + "/wamp"
			}
			// Clients trust any certificate on a loopback address.
			session, err := xconn.ConnectAnonymous(ctx, url, "realm")
			require.NoError(t, err)
			defer session.Close()
			require.True(t, session.Connected())
		})
	}
}
