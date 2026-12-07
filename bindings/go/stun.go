package xconn

import (
	"context"
	"time"
)

// STUNReport says whether this network allows direct (UDP hole-punched) connections.
type STUNReport struct {
	Server string
	Local  string
	// Public is empty when the server never answered, usually because UDP is blocked.
	Public string
	// RTT is zero when UDP is blocked.
	RTT          time.Duration
	Second       string
	SecondPublic string
	// NAT is none, endpoint-independent, endpoint-dependent or unknown.
	NAT string
	// Direct is likely, unlikely or unknown.
	Direct string
}

func (r *STUNReport) UDPBlocked() bool { return r.Public == "" }

// ProbeSTUN asks one or two STUN servers, Google's and Cloudflare's by default, and compares the answers.
func ProbeSTUN(ctx context.Context, servers ...string) (*STUNReport, error) {
	if servers == nil {
		servers = []string{}
	}
	value, err := invoke(ctx, "stun_probe", map[string]any{"servers": servers})
	if err != nil {
		return nil, err
	}
	fields := nativeFields(value)
	return &STUNReport{
		Server:       stringField(fields, "server"),
		Local:        stringField(fields, "local"),
		Public:       stringField(fields, "public"),
		RTT:          time.Duration(optionalNativeUint(fields["rtt_ms"])) * time.Millisecond,
		Second:       stringField(fields, "second"),
		SecondPublic: stringField(fields, "second_public"),
		NAT:          stringField(fields, "nat"),
		Direct:       stringField(fields, "direct"),
	}, nil
}
