package xconn_test

import (
	"net"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	xconn "github.com/xconnio/xconn/bindings/go"
)

func TestListenerDoneClosesOnlyAfterTheListenerStops(t *testing.T) {
	type listener interface {
		Close() error
		Done() <-chan struct{}
	}
	identity, err := xconn.GenerateSelfSignedTLSConfig()
	require.NoError(t, err)
	certificate := identity.Certificates[0]
	listen := map[string]func(*xconn.Router, *xconn.Server) (listener, error){
		"router": func(router *xconn.Router, _ *xconn.Server) (listener, error) {
			return router.Listen(t.Context(), "127.0.0.1:0", "rawsocket")
		},
		"tcp": func(_ *xconn.Router, server *xconn.Server) (listener, error) {
			return server.ListenAndServeYamux(xconn.NetworkTCP, "127.0.0.1:0")
		},
		"quic": func(_ *xconn.Router, server *xconn.Server) (listener, error) {
			return server.ListenQUIC(t.Context(), "127.0.0.1:0", &certificate)
		},
		"webtransport": func(_ *xconn.Router, server *xconn.Server) (listener, error) {
			return server.ListenWebTransport(t.Context(), "127.0.0.1:0", "/wamp", certificate)
		},
		"custom": func(*xconn.Router, *xconn.Server) (listener, error) {
			socket, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			return xconn.NewListener(socket, socket.Addr()), nil
		},
	}
	if runtime.GOOS != "windows" {
		listen["unix"] = func(_ *xconn.Router, server *xconn.Server) (listener, error) {
			return server.ListenAndServeRawSocket(xconn.NetworkUnix, filepath.Join(t.TempDir(), "app.sock"))
		}
	}
	for name, start := range listen {
		t.Run(name, func(t *testing.T) {
			router, err := xconn.NewRouter(nil)
			require.NoError(t, err)
			defer router.Close()
			server := xconn.NewServer(router, nil, nil)
			defer server.Close()
			listener, err := start(router, server)
			require.NoError(t, err)
			select {
			case <-listener.Done():
				t.Fatal("a listener that accepts connections must not be done")
			case <-time.After(50 * time.Millisecond):
			}
			require.NoError(t, listener.Close())
			select {
			case <-listener.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("a closed listener must be done")
			}
		})
	}
}
