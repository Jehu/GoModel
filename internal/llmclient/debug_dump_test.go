package llmclient_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/enterpilot/gomodel/internal/core"
	"github.com/enterpilot/gomodel/internal/debugdump"
	"github.com/enterpilot/gomodel/internal/httpclient"
	"github.com/enterpilot/gomodel/internal/llmclient"
	"github.com/enterpilot/gomodel/internal/providers/providertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dumpContext(t *testing.T) (context.Context, *debugdump.Recorder, string) {
	t.Helper()
	root := t.TempDir()
	r := debugdump.New(root, "request-id", "/v1/chat/completions")
	require.NotNil(t, r)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	r.WrapClientRequest(nil)
	return debugdump.WithRecorder(context.Background(), r), r, filepath.Join(root, entries[0].Name())
}
func dumpMetadata(t *testing.T, dir string) debugdump.Metadata {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	require.NoError(t, err)
	var m debugdump.Metadata
	require.NoError(t, json.Unmarshal(p, &m))
	return m
}
func dumpBody(t *testing.T, dir, name string) string {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	return string(p)
}
func dumpTestClient(serverURL string) *llmclient.Client {
	cfg := llmclient.DefaultConfig("provider", serverURL)
	cfg.Retry.MaxRetries = 0
	cfg.CircuitBreaker.Enabled = false
	return llmclient.New(cfg, nil)
}

func TestDebugDumpRawSSEAndSerializedRequest(t *testing.T) {
	raw := "event: unknown\r\ndata: {\"unknown\":true,\"choices\":[{\"delta\":{\"reasoning_content\":\"private reasoning\",\"tool_calls\":[{\"function\":{\"arguments\":\"{\\\"secret\\\":true}\"}}]}}]}\r\n\r\ndata: [DONE]\n\n"
	server, capture := providertest.SSEServer(t, raw)
	ctx, r, dir := dumpContext(t)
	client := dumpTestClient(server.URL)
	request := llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions?token=hidden", Model: "model", RawBody: []byte("{ \"model\" : \"model\", \"stream\":true }\n")}
	resp, err := client.DoStreamResponse(ctx, request)
	require.NoError(t, err)
	got, err := io.ReadAll(resp.Stream)
	require.NoError(t, err)
	require.NoError(t, resp.Stream.Close())
	assert.Equal(t, raw, string(got))
	r.Finish(200, "text/event-stream")
	assert.Equal(t, string(capture.Last(t).Body), dumpBody(t, dir, "upstream-01-request.body"))
	assert.Equal(t, string(request.RawBody), dumpBody(t, dir, "upstream-01-request.body"))
	assert.Equal(t, raw, dumpBody(t, dir, "upstream-01-response.body"))
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	a := m.Upstream[0]
	assert.Equal(t, "provider", a.Provider)
	assert.Equal(t, "model", a.Model)
	assert.Equal(t, "/chat/completions", a.Endpoint)
	assert.True(t, m.Complete)
	assert.NotContains(t, dumpBody(t, dir, "meta.json"), "hidden")
}

func TestDebugDumpRetriesAndFailover(t *testing.T) {
	var calls atomic.Int32
	server, capture := providertest.Server(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			w.WriteHeader(503)
			_, _ = io.WriteString(w, `{"error":{"message":"retry"}}`)
			return
		}
		_, _ = io.WriteString(w, `{"result":"ok"}`)
	})
	ctx, r, dir := dumpContext(t)
	cfg := llmclient.DefaultConfig("first", server.URL)
	cfg.Retry.MaxRetries = 1
	cfg.Retry.InitialBackoff = time.Millisecond
	cfg.Retry.MaxBackoff = time.Millisecond
	cfg.CircuitBreaker.Enabled = false
	client := llmclient.New(cfg, nil)
	req := llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", Body: &core.ChatRequest{Model: "model"}}
	_, err := client.DoRaw(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, 2, capture.Count())
	other, _ := providertest.JSONServer(t, 200, `{"result":"fallback"}`)
	second := dumpTestClient(other.URL)
	_, err = second.DoRaw(ctx, req)
	require.NoError(t, err)
	r.Finish(200, "application/json")
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 3)
	assert.Equal(t, 503, m.Upstream[0].Status)
	assert.Equal(t, 200, m.Upstream[1].Status)
	assert.Equal(t, "provider", m.Upstream[2].Provider)
	for i := 1; i <= 3; i++ {
		assert.NotEmpty(t, dumpBody(t, dir, fmt.Sprintf("upstream-%02d-request.body", i)))
		assert.NotEmpty(t, dumpBody(t, dir, fmt.Sprintf("upstream-%02d-response.body", i)))
	}
	assert.True(t, m.Complete)
}
func TestDebugDumpRedirects(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		reject bool
		want   string
		count  int
	}{
		{"replay", 307, false, `{ "raw": true }`, 2}, {"drop body", 302, false, "", 2}, {"rejected", 307, true, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, capture := providertest.RouteServer(t, map[string]http.HandlerFunc{
				"/chat/completions": func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Location", "/target?secret=hidden")
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, "redirect body")
				},
				"/target": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "final body") },
			})
			ctx, r, dir := dumpContext(t)
			client := dumpTestClient(server.URL)
			if tc.reject {
				base := server.Client()
				base.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
				client = llmclient.NewWithHTTPClient(base, llmclient.DefaultConfig("provider", server.URL), nil)
			}
			req := llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", RawBody: []byte(`{ "raw": true }`)}
			resp, err := client.DoRaw(ctx, req)
			if tc.reject {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, "final body", string(resp.Body))
				assert.Equal(t, tc.want, dumpBody(t, dir, "upstream-02-request.body"))
			}
			r.Finish(200, "")
			m := dumpMetadata(t, dir)
			assert.Len(t, m.Upstream, tc.count)
			assert.Equal(t, tc.count, capture.Count())
			assert.Equal(t, "redirect body", dumpBody(t, dir, "upstream-01-response.body"))
		})
	}
}

func TestDebugDumpInternalOriginExcluded(t *testing.T) {
	server, capture := providertest.JSONServer(t, 200, `{}`)
	ctx, r, dir := dumpContext(t)
	client := dumpTestClient(server.URL)
	_, err := client.DoRaw(core.WithRequestOrigin(ctx, core.RequestOriginPlugin), llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", Body: &core.ChatRequest{Model: "guardrail"}})
	require.NoError(t, err)
	assert.Equal(t, 1, capture.Count())
	r.Finish(200, "")
	assert.Empty(t, dumpMetadata(t, dir).Upstream)
}
func TestDebugDumpTruncatedErrorDoesNotDrain(t *testing.T) {
	raw := strings.Repeat("upstream-raw-error", 64*1024)
	server, _ := providertest.JSONServer(t, 400, raw)
	ctx, r, dir := dumpContext(t)
	client := dumpTestClient(server.URL)
	_, err := client.DoRaw(ctx, llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", Body: &core.ChatRequest{Model: "model"}})
	require.Error(t, err)
	r.Finish(400, "application/json")
	assert.Equal(t, raw[:64*1024], dumpBody(t, dir, "upstream-01-response.body"))
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	assert.False(t, m.Complete)
	assert.Equal(t, "closed", m.Upstream[0].Response.State)
}
func TestDebugDumpTransportFailureAndNonReplayable(t *testing.T) {
	ctx, r, dir := dumpContext(t)
	base := &http.Client{Transport: dumpRoundTrip(func(req *http.Request) (*http.Response, error) {
		p, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		assert.Equal(t, "original", string(p))
		_ = req.Body.Close()
		return nil, errors.New("private-transport-secret")
	})}
	client := llmclient.NewWithHTTPClient(base, llmclient.DefaultConfig("provider", "http://unused"), nil)
	_, err := client.DoRaw(ctx, llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions?token=hidden", RawBodyReader: io.NopCloser(strings.NewReader("original"))})
	require.Error(t, err)
	r.Finish(502, "")
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	assert.True(t, m.Upstream[0].TransportError)
	assert.Equal(t, "unavailable", m.Upstream[0].Request.State)
	assert.False(t, m.Complete)
	p := dumpBody(t, dir, "meta.json")
	assert.NotContains(t, p, "private-transport-secret")
	assert.NotContains(t, p, "hidden")
}
func TestDebugDumpKeepsAttemptTimeouts(t *testing.T) {
	server, _ := providertest.Server(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, `{}`)
	})
	ctx, r, dir := dumpContext(t)
	cfg := httpclient.DefaultConfig()
	cfg.Timeout = 30 * time.Millisecond
	client := llmclient.NewWithHTTPClient(httpclient.NewHTTPClient(&cfg), llmclient.DefaultConfig("provider", server.URL), nil)
	ctx = httpclient.WithAttemptTimeouts(ctx, httpclient.AttemptTimeouts{Timeout: 2 * time.Second})
	_, err := client.DoRaw(ctx, llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", Body: &core.ChatRequest{Model: "model"}})
	require.NoError(t, err)
	r.Finish(200, "")
	assert.True(t, dumpMetadata(t, dir).Complete)
}

func TestDebugDumpLargeSuccessfulJSONAndExcludedHeaders(t *testing.T) {
	raw := "{ \"unknown\" : \"" + strings.Repeat("plaintext-sensitive", 10000) + "\" }\n"
	server, capture := providertest.Server(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; secret=not-metadata")
		w.Header().Set("Set-Cookie", "response-cookie-secret")
		_, _ = io.WriteString(w, raw)
	})
	ctx, r, dir := dumpContext(t)
	client := dumpTestClient(server.URL)
	resp, err := client.DoRaw(ctx, llmclient.Request{
		Method: http.MethodPost, Endpoint: "/chat/completions", Model: "model",
		Body:    &core.ChatRequest{Model: "model"},
		Headers: http.Header{"Authorization": {"Bearer credential-secret"}, "Cookie": {"request-cookie-secret"}},
	})
	require.NoError(t, err)
	assert.Equal(t, raw, string(resp.Body))
	r.Finish(200, "application/json")
	assert.Equal(t, raw, dumpBody(t, dir, "upstream-01-response.body"))
	assert.Equal(t, string(capture.Last(t).Body), dumpBody(t, dir, "upstream-01-request.body"))
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	assert.True(t, m.Complete)
	assert.Equal(t, "application/json", m.Upstream[0].ContentType)
	for _, value := range []string{"credential-secret", "cookie-secret", "not-metadata", "plaintext-sensitive"} {
		assert.NotContains(t, dumpBody(t, dir, "meta.json"), value)
	}
}

func TestDebugDumpRejectedRedirectErrorCreatesNoPhantomAttempt(t *testing.T) {
	server, capture := providertest.Server(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/blocked")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "unread redirect")
	})
	ctx, r, dir := dumpContext(t)
	base := server.Client()
	base.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("redirect blocked") }
	cfg := llmclient.DefaultConfig("provider", server.URL)
	cfg.Retry.MaxRetries = 0
	client := llmclient.NewWithHTTPClient(base, cfg, nil)
	_, err := client.DoRaw(ctx, llmclient.Request{Method: http.MethodPost, Endpoint: "/chat/completions", RawBody: []byte("serialized")})
	require.Error(t, err)
	r.Finish(502, "application/json")
	assert.Equal(t, 1, capture.Count())
	m := dumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	// net/http drains this small redirect response before returning the policy
	// error. Those real reads are retained, but its prepared GetBody replay
	// never becomes a second transport attempt.
	assert.True(t, m.Complete)
	assert.Equal(t, "eof", m.Upstream[0].Response.State)
	assert.Equal(t, "unread redirect", dumpBody(t, dir, "upstream-01-response.body"))
}

type dumpRoundTrip func(*http.Request) (*http.Response, error)

func (f dumpRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
