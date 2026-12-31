package xconn

import (
	"context"
	"errors"
	"time"
)

// HistoricalEvent is an event kept by the router. Its publisher is set only if the publisher was disclosed.
type HistoricalEvent struct {
	*Event

	Publication int64
	// Timestamp is when the router received the publication, in UTC with millisecond precision.
	Timestamp time.Time
}

type HistoryResponse struct {
	Events []HistoricalEvent
	Err    error
}

// HistoryRequest reads the events the router kept for a topic. An event must match every filter set.
type HistoryRequest struct {
	session *Session

	topic   string
	filters map[string]any
}

// History prepares a read of a topic's event history. It needs no subscription.
func (s *Session) History(topic string) *HistoryRequest {
	return &HistoryRequest{session: s, topic: topic, filters: map[string]any{}}
}

func (h *HistoryRequest) Send() HistoryResponse {
	return h.SendContext(context.Background())
}

func (h *HistoryRequest) SendContext(ctx context.Context) HistoryResponse {
	// Publications stay on the hub, so its router has the history even while a direct path is active.
	value, err := h.session.request(ctx, "history", map[string]any{"uri": h.topic, "kwargs": h.filters})
	if err != nil {
		return HistoryResponse{Err: err}
	}

	if fields, ok := value.(map[string]any); ok {
		return HistoryResponse{Err: errors.New(fields["protocol_error"].(string))}
	}

	values := value.([]any)
	events := make([]HistoricalEvent, len(values))
	for i, value := range values {
		if events[i], err = decodeHistoricalEvent(nativeFields(value)); err != nil {
			return HistoryResponse{Err: err}
		}
	}

	return HistoryResponse{Events: events}
}

func (h *HistoryRequest) filter(key string, value any) *HistoryRequest {
	h.filters[key] = value
	return h
}

func (h *HistoryRequest) timeFilter(key string, value time.Time) *HistoryRequest {
	return h.filter(key, value.UTC().Format(time.RFC3339Nano))
}

// Limit returns at most this many events.
func (h *HistoryRequest) Limit(limit int) *HistoryRequest {
	return h.filter("limit", limit)
}

// Reverse returns the newest events first.
func (h *HistoryRequest) Reverse(reverse bool) *HistoryRequest {
	return h.filter("reverse", reverse)
}

// FromTime returns events published at or after the time.
func (h *HistoryRequest) FromTime(value time.Time) *HistoryRequest {
	return h.timeFilter("from_time", value)
}

// AfterTime returns events published after the time.
func (h *HistoryRequest) AfterTime(value time.Time) *HistoryRequest {
	return h.timeFilter("after_time", value)
}

// BeforeTime returns events published before the time.
func (h *HistoryRequest) BeforeTime(value time.Time) *HistoryRequest {
	return h.timeFilter("before_time", value)
}

// UntilTime returns events published at or before the time.
func (h *HistoryRequest) UntilTime(value time.Time) *HistoryRequest {
	return h.timeFilter("until_time", value)
}

// FromPublication returns the event with this publication ID and later ones.
func (h *HistoryRequest) FromPublication(id int64) *HistoryRequest {
	return h.filter("from_publication", id)
}

// AfterPublication returns events later than this publication ID.
func (h *HistoryRequest) AfterPublication(id int64) *HistoryRequest {
	return h.filter("after_publication", id)
}

// BeforePublication returns events earlier than this publication ID.
func (h *HistoryRequest) BeforePublication(id int64) *HistoryRequest {
	return h.filter("before_publication", id)
}

// UntilPublication returns the event with this publication ID and earlier ones.
func (h *HistoryRequest) UntilPublication(id int64) *HistoryRequest {
	return h.filter("until_publication", id)
}

func decodeHistoricalEvent(fields map[string]any) (HistoricalEvent, error) {
	timestamp, err := time.Parse(time.RFC3339, fields["timestamp"].(string))
	if err != nil {
		return HistoricalEvent{}, err
	}

	publication, err := NewValue(fields["publication"]).Int64()
	if err != nil {
		return HistoricalEvent{}, err
	}

	args, kwargs := fields["args"].([]any), nativeFields(fields["kwargs"])
	delete(fields, "args")
	delete(fields, "kwargs")
	return HistoricalEvent{
		Event:       NewEvent(args, kwargs, fields),
		Publication: publication,
		Timestamp:   timestamp,
	}, nil
}
