package xconn

import (
	"context"
	"fmt"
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
	result, err := h.session.callContext(ctx, "io.xconn.history", []any{h.topic}, h.filters, nil)
	if err != nil {
		return HistoryResponse{Err: err}
	}

	events, err := decodeHistory(result)
	return HistoryResponse{Events: events, Err: err}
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

func decodeHistory(result *Result) ([]HistoricalEvent, error) {
	if len(result.Args) != 1 {
		return nil, fmt.Errorf("invalid event history result: expected 1 argument, got %d", len(result.Args))
	}

	values, err := result.ArgList(0)
	if err != nil {
		return nil, fmt.Errorf("invalid event history result: %w", err)
	}

	events := make([]HistoricalEvent, len(values))
	for i, value := range values {
		if events[i], err = decodeHistoricalEvent(value); err != nil {
			return nil, fmt.Errorf("invalid event history result: %w", err)
		}
	}

	return events, nil
}

func decodeHistoricalEvent(value Value) (HistoricalEvent, error) {
	fields, err := value.Dict()
	if err != nil {
		return HistoricalEvent{}, err
	}

	publication, err := fields.Int64("publication")
	if err != nil {
		return HistoricalEvent{}, err
	}

	text, err := fields.String("timestamp")
	if err != nil {
		return HistoricalEvent{}, err
	}

	timestamp, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return HistoricalEvent{}, err
	}

	if _, err = fields.String("topic"); err != nil {
		return HistoricalEvent{}, err
	}

	args, kwargs := fields.ListOr("args", nil), fields.DictOr("kwargs", nil)
	delete(fields, "args")
	delete(fields, "kwargs")
	return HistoricalEvent{
		Event:       &Event{args: args, kwargs: kwargs, details: fields},
		Publication: publication,
		Timestamp:   timestamp,
	}, nil
}
