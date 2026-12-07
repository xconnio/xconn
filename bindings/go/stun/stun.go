// Package stun checks whether this network allows direct (UDP hole-punched) connections.
package stun

import (
	"context"

	xconn "github.com/xconnio/xconn/bindings/go"
)

type Report = xconn.STUNReport

// Probe asks one or two STUN servers, Google's and Cloudflare's by default, and compares the answers.
func Probe(ctx context.Context, servers ...string) (*Report, error) {
	return xconn.ProbeSTUN(ctx, servers...)
}
