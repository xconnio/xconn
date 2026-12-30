package xconn

// RealmPolicyDone exposes bridge lifetime solely to the external regression suite.
func RealmPolicyDone(r *Router, name string) <-chan struct{} {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()
	return r.policies[name].callbacks.done
}

// DecodeHistory reads the events of an event history result.
func DecodeHistory(result *Result) ([]HistoricalEvent, error) { return decodeHistory(result) }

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
