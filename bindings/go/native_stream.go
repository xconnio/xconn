package xconn

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// nativeStream is a Rust-owned byte stream that supports concurrent reading and writing.
// CloseWrite sends EOF in one direction. Context methods allow blocked operations to be
// cancelled without closing sibling streams.
type nativeStream struct {
	handle uint64
	once   sync.Once
}

func (s *nativeStream) Read(data []byte) (int, error) {
	return s.ReadContext(context.Background(), data)
}

func (s *nativeStream) ReadContext(ctx context.Context, data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	size := min(len(data), 1024*1024)
	value, err := invoke(ctx, "quic_read", map[string]any{"handle": s.handle, "size": size})
	if err != nil {
		return 0, err
	}
	bytes := value.([]byte)
	if len(bytes) == 0 {
		return 0, io.EOF
	}
	return copy(data, bytes), nil
}

func (s *nativeStream) Write(data []byte) (int, error) {
	return s.WriteContext(context.Background(), data)
}

func (s *nativeStream) WriteContext(ctx context.Context, data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		size := min(len(data), 1024*1024)
		value, err := invoke(ctx, "quic_write", map[string]any{"handle": s.handle, "data": data[:size]})
		if err != nil {
			return written, err
		}
		nativeCount := nativeUint64(value)
		if nativeCount > 1024*1024 {
			return written, fmt.Errorf("invalid QUIC write count")
		}
		count := int(nativeCount)
		if count > size {
			return written, fmt.Errorf("invalid QUIC write count")
		}
		if count == 0 {
			return written, io.ErrNoProgress
		}
		written += count
		data = data[count:]
	}
	return written, nil
}

func (s *nativeStream) CloseWrite() error { return s.CloseWriteContext(context.Background()) }

func (s *nativeStream) CloseWriteContext(ctx context.Context) error {
	_, err := invoke(ctx, "quic_finish", map[string]any{"handle": s.handle})
	return err
}

func (s *nativeStream) Close() error {
	s.once.Do(func() { closeHandle(s.handle) })
	return nil
}

type nativeStreamConn struct {
	*nativeStream
	local  net.Addr
	remote net.Addr
}

func (s *nativeStreamConn) LocalAddr() net.Addr { return s.local }

func (s *nativeStreamConn) RemoteAddr() net.Addr { return s.remote }

func (s *nativeStreamConn) Read(data []byte) (int, error) {
	n, err := s.nativeStream.Read(data)
	return n, streamDeadlineError(err)
}

func (s *nativeStreamConn) Write(data []byte) (int, error) {
	n, err := s.nativeStream.Write(data)
	return n, streamDeadlineError(err)
}

func streamDeadlineError(err error) error {
	if err != nil && strings.Contains(err.Error(), "stream deadline exceeded") {
		return os.ErrDeadlineExceeded
	}

	return err
}

func (s *nativeStreamConn) SetDeadline(deadline time.Time) error {
	return s.deadlines(deadline, true, true)
}

func (s *nativeStreamConn) SetReadDeadline(deadline time.Time) error {
	return s.deadlines(deadline, true, false)
}

func (s *nativeStreamConn) SetWriteDeadline(deadline time.Time) error {
	return s.deadlines(deadline, false, true)
}

func (s *nativeStreamConn) deadlines(deadline time.Time, read, write bool) error {
	var value any
	if !deadline.IsZero() {
		value = deadline.UnixMilli()
	}

	fields := map[string]any{"handle": s.handle}
	if read {
		fields["read"] = value
	}

	if write {
		fields["write"] = value
	}

	_, err := invoke(context.Background(), "quic_deadlines", fields)
	return err
}
