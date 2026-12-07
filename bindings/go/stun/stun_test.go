//go:build cgo && (linux || darwin)

package stun_test

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go/stun"
)

const magic = 0x2112A442

// stunServer answers each Binding request with XOR-MAPPED-ADDRESS.
func stunServer(t *testing.T) string {
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	go func() {
		buffer := make([]byte, 1500)
		for {
			size, from, err := conn.ReadFrom(buffer)
			if err != nil {
				return
			}
			if size < 20 {
				continue
			}
			peer := from.(*net.UDPAddr)
			response := binary.BigEndian.AppendUint16(nil, 0x0101)
			response = binary.BigEndian.AppendUint16(response, 12)
			response = append(response, buffer[4:20]...)
			response = binary.BigEndian.AppendUint16(response, 0x0020)
			response = binary.BigEndian.AppendUint16(response, 8)
			response = append(response, 0, 1)
			response = binary.BigEndian.AppendUint16(response, uint16(peer.Port)^(magic>>16))
			response = binary.BigEndian.AppendUint32(response, binary.BigEndian.Uint32(peer.IP.To4())^magic)
			_, _ = conn.WriteTo(response, from)
		}
	}()
	return conn.LocalAddr().String()
}

func TestProbeComparesTwoServers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, second := stunServer(t), stunServer(t)
	report, err := stun.Probe(ctx, first, "stun:"+second)
	require.NoError(t, err)
	require.Equal(t, first, report.Server)
	require.Equal(t, second, report.Second)
	require.Equal(t, report.Local, report.Public)
	require.Equal(t, report.Local, report.SecondPublic)
	require.Equal(t, "none", report.NAT)
	require.Equal(t, "likely", report.Direct)
	require.False(t, report.UDPBlocked())
}

func TestProbeReportsBlockedUDPAndRejectsInvalidServers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	silent, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer silent.Close()
	report, err := stun.Probe(ctx, silent.LocalAddr().String())
	require.NoError(t, err)
	require.True(t, report.UDPBlocked())
	require.Equal(t, "unlikely", report.Direct)

	_, err = stun.Probe(ctx, "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3")
	require.ErrorContains(t, err, "at most two")
}
