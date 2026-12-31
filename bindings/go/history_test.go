package xconn_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/xconnio/xconn/bindings/go"
)

const historyTopic = "app.lamp"

const historyConfig = `
version: '1'
listen:
  websocket: 127.0.0.1:0
  rawsocket: 127.0.0.1:0
realms:
  realm:
    anonymous_role: user
    roles:
      user:
        - uri: app.
          match: prefix
          allow: [publish, history]
        - uri: secret
          allow: [publish]
        - uri: io.xconn.peer.
          match: prefix
          allow: [call, register, publish, subscribe]
    event_history:
      rules:
        - uri: app.
          match: prefix
          max_samples: 10
  plain:
    anonymous_role: user
    roles:
      user:
        - uri: app.
          match: prefix
          allow: [history]
`

// cliRouter runs the xconn CLI, because embedded routers in Go cannot keep event history or require guards.
// It returns the WebSocket and RawSocket addresses.
func cliRouter(t *testing.T, config string) (string, string) {
	t.Helper()
	binary := os.Getenv("XCONN_BIN")
	if binary == "" {
		t.Skip("Set XCONN_BIN to the xconn CLI to test this feature")
	}

	path := filepath.Join(t.TempDir(), "router.yaml")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	command := exec.CommandContext(t.Context(), binary, "serve", "-c", path)
	stderr, err := command.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	t.Cleanup(func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	})

	var output strings.Builder
	for lines := bufio.NewScanner(stderr); lines.Scan(); {
		output.WriteString(lines.Text() + "\n")
		if strings.Contains(lines.Text(), "Router ready") {
			websocket := regexp.MustCompile(`ws://[\d.:]+`).FindString(output.String())
			rawsocket := regexp.MustCompile(`rs://[\d.:]+`).FindString(output.String())
			return websocket, rawsocket
		}
	}
	require.Fail(t, "router did not start", output.String())
	return "", ""
}

func historySession(t *testing.T, client *xconn.Client, address, realm string) *xconn.Session {
	t.Helper()
	session, err := client.Connect(t.Context(), address, realm)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func TestHistoryFilters(t *testing.T) {
	address, _ := cliRouter(t, historyConfig)
	session := historySession(t, &xconn.Client{}, address, "realm")
	for i := range 5 {
		require.NoError(t, session.Publish(historyTopic).Arg(i).Kwarg("unit", "C").Acknowledge(true).
			DiscloseMe(i == 4).Send().Err)
		// Give each event its own timestamp, which has millisecond precision.
		time.Sleep(3 * time.Millisecond)
	}

	history := func() *xconn.HistoryRequest { return session.History(historyTopic) }
	response := history().Send()
	require.NoError(t, response.Err)
	events := response.Events
	require.Len(t, events, 5)
	middle, last := events[2], events[4]
	require.Equal(t, historyTopic, middle.Topic())
	require.Equal(t, map[string]any{"unit": "C"}, middle.Kwargs())
	require.WithinDuration(t, time.Now(), middle.Timestamp, time.Minute)
	require.Zero(t, middle.Publisher())
	require.Empty(t, middle.PublisherAuthID())
	require.Equal(t, session.ID(), last.Publisher())
	require.Equal(t, session.Details().AuthID(), last.PublisherAuthID())
	require.Equal(t, "user", last.PublisherAuthRole())

	id, at := middle.Publication, middle.Timestamp
	for name, test := range map[string]struct {
		request  *xconn.HistoryRequest
		expected []int64
	}{
		"all":                {history(), []int64{0, 1, 2, 3, 4}},
		"limit":              {history().Limit(2), []int64{0, 1}},
		"reverse":            {history().Reverse(true), []int64{4, 3, 2, 1, 0}},
		"newest":             {history().Reverse(true).Limit(2), []int64{4, 3}},
		"not reversed":       {history().Reverse(true).Reverse(false).Limit(1), []int64{0}},
		"from publication":   {history().FromPublication(id), []int64{2, 3, 4}},
		"after publication":  {history().AfterPublication(id), []int64{3, 4}},
		"before publication": {history().BeforePublication(id), []int64{0, 1}},
		"until publication":  {history().UntilPublication(id), []int64{0, 1, 2}},
		"from time":          {history().FromTime(at), []int64{2, 3, 4}},
		"after time":         {history().AfterTime(at), []int64{3, 4}},
		"before time":        {history().BeforeTime(at), []int64{0, 1}},
		"until time":         {history().UntilTime(at), []int64{0, 1, 2}},
		"other time zone":    {history().FromTime(at.In(time.FixedZone("", 5*3600))), []int64{2, 3, 4}},
		"within millisecond": {history().FromTime(at.Add(time.Nanosecond)), []int64{3, 4}},
		"combined":           {history().AfterTime(at).UntilPublication(events[3].Publication), []int64{3}},
		"no match":           {history().AfterPublication(last.Publication), []int64{}},
		"no events":          {session.History("app.unused"), []int64{}},
	} {
		t.Run(name, func(t *testing.T) {
			response := test.request.Send()
			require.NoError(t, response.Err)
			actual := make([]int64, len(response.Events))
			for i, event := range response.Events {
				actual[i] = event.ArgInt64Or(0, -1)
			}
			require.Equal(t, test.expected, actual)
		})
	}
}

func TestHistoryErrors(t *testing.T) {
	websocket, rawsocket := cliRouter(t, historyConfig)
	session := historySession(t, &xconn.Client{}, websocket, "realm")
	requireURI := func(response xconn.HistoryResponse, uri string) {
		t.Helper()
		var failure *xconn.Error
		require.ErrorAs(t, response.Err, &failure)
		require.Equal(t, uri, failure.URI)
		require.Nil(t, response.Events)
	}
	requireURI(session.History("secret").Send(), "wamp.error.not_authorized")
	requireURI(session.History(historyTopic).Limit(0).Send(), "wamp.error.invalid_argument")
	requireURI(session.History(historyTopic).FromPublication(-1).Send(), "wamp.error.invalid_argument")
	plain := historySession(t, &xconn.Client{}, websocket, "plain")
	requireURI(plain.History(historyTopic).Send(), "wamp.error.no_such_procedure")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, session.History(historyTopic).SendContext(ctx).Err, context.Canceled)

	// Together, these events exceed the 1 MiB that a RawSocket client accepts in one message.
	raw := historySession(t, &xconn.Client{}, rawsocket, "realm")
	for range 2 {
		require.NoError(t, raw.Publish("app.large").Arg(strings.Repeat("x", 600<<10)).Acknowledge(true).Send().Err)
	}
	requireURI(raw.History("app.large").Send(), "io.xconn.error.history_too_large")
	response := raw.History("app.large").Limit(1).Send()
	require.NoError(t, response.Err)
	require.Len(t, response.Events, 1)
}

// answeringBase answers every call with the same arguments, and the goodbye.
type answeringBase struct {
	xconn.BaseSession
	args    any
	replies chan []byte
}

func (b *answeringBase) Read() ([]byte, error) {
	if reply, ok := <-b.replies; ok {
		return reply, nil
	}
	return nil, io.EOF
}

func (b *answeringBase) Write(data []byte) error {
	var message []any
	if err := json.Unmarshal(data, &message); err != nil {
		return err
	}
	answer := []any{6, map[string]any{}, "wamp.close.goodbye_and_out"}
	if message[0] == 48.0 {
		answer = []any{50, message[1], map[string]any{}, b.args}
	}
	reply, err := json.Marshal(answer)
	b.replies <- reply
	return err
}

func TestHistoryReplies(t *testing.T) {
	router, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	t.Cleanup(router.Close)
	require.NoError(t, router.AddRealm("realm", nil))
	read := func(t *testing.T, args any) xconn.HistoryResponse {
		t.Helper()
		serializer := xconn.JSONSerializerSpec.Serializer()
		base, err := xconn.ConnectInMemoryBase(router, "realm", "alice", "trusted", serializer, 0)
		require.NoError(t, err)
		answering := &answeringBase{BaseSession: base, args: args, replies: make(chan []byte, 2)}
		session, err := xconn.NewSession(answering, serializer)
		require.NoError(t, err)
		defer session.Close()
		return session.History(historyTopic).Send()
	}
	event := func(key string, value any) []any {
		fields := map[string]any{"publication": 1, "topic": historyTopic, "timestamp": "2026-12-31T03:30:00+05:30"}
		if key != "" {
			fields[key] = value
		}
		return []any{[]any{fields}}
	}

	response := read(t, event("", nil))
	require.NoError(t, response.Err)
	require.Len(t, response.Events, 1)
	omitted := response.Events[0]
	require.Equal(t, int64(1), omitted.Publication)
	require.Equal(t, historyTopic, omitted.Topic())
	require.Equal(t, time.Date(2026, 12, 30, 22, 0, 0, 0, time.UTC), omitted.Timestamp)
	require.Empty(t, omitted.Args())
	require.Empty(t, omitted.Kwargs())
	require.Zero(t, omitted.Publisher())
	require.Empty(t, omitted.PublisherAuthID())
	require.Empty(t, omitted.PublisherAuthRole())
	response = read(t, []any{[]any{}})
	require.NoError(t, response.Err)
	require.Empty(t, response.Events)

	for name, args := range map[string]any{
		"no arguments":       []any{},
		"extra argument":     []any{[]any{}, 1},
		"not a list":         []any{1},
		"not an event":       []any{[]any{1}},
		"publication":        event("publication", "1"),
		"topic":              event("topic", 1),
		"timestamp":          event("timestamp", "2026-02-30T00:00:00Z"),
		"args":               event("args", "text"),
		"kwargs":             event("kwargs", []any{}),
		"publisher":          event("publisher", true),
		"publisher authid":   event("publisher_authid", nil),
		"publisher authrole": event("publisher_authrole", 1),
	} {
		t.Run(name, func(t *testing.T) {
			response := read(t, args)
			require.EqualError(t, response.Err, "invalid event history result")
			require.Nil(t, response.Events)
		})
	}
}

func TestHistoryIsReadFromTheHub(t *testing.T) {
	address, _ := cliRouter(t, historyConfig)
	signaling := historySession(t, &xconn.Client{}, address, "realm")
	edge, err := xconn.NewRouter(nil)
	require.NoError(t, err)
	t.Cleanup(edge.Close)
	require.NoError(t, edge.AddRealm("realm", anonymousRealmConfig()))
	endpoint, err := signaling.Expose(t.Context(), edge, &xconn.ExposeConfig{ICEServers: []xconn.WebRTCICEServer{}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = endpoint.Close() })

	direct := &xconn.DirectConfig{ICEServers: []xconn.WebRTCICEServer{}, RetryInterval: 10 * time.Millisecond}
	session := historySession(t, &xconn.Client{Direct: direct}, address, "realm")
	require.Eventually(t, func() bool { return session.Path() == xconn.PathDirect }, 10*time.Second, time.Millisecond)
	require.NoError(t, session.Publish(historyTopic).Arg("on").Acknowledge(true).Send().Err)
	response := session.History(historyTopic).Send()
	require.NoError(t, response.Err)
	require.Len(t, response.Events, 1)
}
