package xconn

import "context"

// RealmPolicyDone exposes bridge lifetime solely to the external regression suite.
func RealmPolicyDone(r *Router, name string) <-chan struct{} {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()
	return r.policies[name].callbacks.done
}

// DecodeHistory reads the events of an event history result.
func DecodeHistory(result *Result) ([]HistoricalEvent, error) { return decodeHistory(result) }

// DecodeProbe reads the answer of a probe result.
func DecodeProbe(result *Result) (bool, error) { return decodeProbe(result) }

// DeliverProbes calls handler with the states of a watch.
func DeliverProbes(ctx context.Context, latest <-chan bool, handler func(bool)) {
	deliverProbes(ctx, latest, handler)
}

// DecodeGuardRequest reads the subscription that a guard is asked about.
func DecodeGuardRequest(invocation *Invocation) (SubscriptionGuardRequest, error) {
	return decodeGuardRequest(invocation)
}

// Handlers counts the handlers a session keeps.
func Handlers(s *Session) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.callbacks)
}

// CachedPeerSessions observes adapter allocation without opening a direct view.
func CachedPeerSessions(s *Session) int {
	if s.peer == nil {
		return 0
	}
	s.peer.mu.Lock()
	defer s.peer.mu.Unlock()
	return len(s.peer.sessions)
}

// CallArgs exposes a call's arguments, which are nil if omitted.
func CallArgs(c *CallRequest) []any { return c.args }
