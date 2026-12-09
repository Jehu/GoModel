package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/enterpilot/gomodel/internal/plugins"
	"github.com/enterpilot/gomodel/internal/plugins/jsonargs"
	"github.com/enterpilot/gomodel/internal/streaming"
	"github.com/enterpilot/gomodel/pluginapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A rejected completion must never replay any text or tool argument. Only the
// known argument-shape failure is safe for a client to request correction of;
// analyzer failures and other internal errors must stay terminal and opaque.
func TestBufferedPluginFinisherClassifiesDuplicateArgumentsWithoutReplaying(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code string
	}{
		{"duplicate key", &plugins.PluginError{Instance: "pii-out", Phase: pluginapi.KindResponse, Err: fmt.Errorf("presidio: %w", jsonargs.ErrRepeatedKey)}, "duplicate_tool_argument_key"},
		{"analyzer failure", errors.New("analyzer failed: secret internal detail"), "plugin_failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := 0
			run := func(*pluginapi.Completion) (plugins.Outcome, error) {
				called++
				return plugins.Outcome{}, tc.err
			}
			raw := `data: {"id":"probe","object":"chat.completion.chunk","model":"mock","choices":[{"index":0,"delta":{"content":"DISCARDED_TEXT","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"save","arguments":"{\"q\":\"FIRST_VALUE\",\"q\":\"SECOND_VALUE\"}"}}]},"finish_reason":"tool_calls"}]}` + "\n\ndata: [DONE]\n\n"
			dialect := chatStreamDialect(false)
			stream := streaming.NewBufferedSSEStream(context.Background(), io.NopCloser(strings.NewReader(raw)), dialect.codec(), bufferedPluginFinisher(dialect, run), streaming.BufferOptions{KeepAliveInterval: -1})
			defer stream.Close()
			body, err := io.ReadAll(stream)
			require.NoError(t, err)
			assert.Equal(t, 1, called)
			assert.Contains(t, string(body), `"code":"`+tc.code+`"`)
			assert.NotContains(t, string(body), "DISCARDED_TEXT")
			assert.NotContains(t, string(body), "FIRST_VALUE")
			assert.NotContains(t, string(body), "SECOND_VALUE")
			assert.NotContains(t, string(body), "secret internal detail")
			assert.Contains(t, string(body), "[DONE]")
		})
	}
}
