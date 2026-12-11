package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/enterpilot/gomodel/ext"
	"github.com/enterpilot/gomodel/internal/apiaccess"
	"github.com/enterpilot/gomodel/internal/core"
	"github.com/enterpilot/gomodel/internal/debugdump"
	"github.com/enterpilot/gomodel/internal/echotest"
	"github.com/enterpilot/gomodel/internal/llmclient"
	"github.com/enterpilot/gomodel/internal/providers"
	"github.com/enterpilot/gomodel/internal/providers/anthropic"
	"github.com/enterpilot/gomodel/internal/providers/providertest"
	"github.com/enterpilot/gomodel/internal/requestlog"
)

const dumpChatBody = `{"model":"openai/gpt-4o","messages":[{"role":"user","content":"original prompt"}]}`
const dumpChatResponse = `{"id":"synthetic-chat","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`

func dumpPost(t *testing.T, srv *Server, body any) *httptest.ResponseRecorder {
	t.Helper()
	c, rec := echotest.Post(t, "/v1/chat/completions", body, echotest.WithHeader("Authorization", "Bearer synthetic-master-key"))
	srv.ServeHTTP(rec, c.Request())
	return rec
}

// Run through real serialization, transport, parsing, rewriting and deferred cost
// finalization. Each saved boundary is compared to bytes from that same run.
func TestDebugDumpSuccessfulBoundaries(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			payload := strings.Repeat("x", requestlog.MaxBodyCapture+17)
			body := strings.Replace(dumpChatBody, "original prompt", "original prompt "+payload, 1)
			raw := strings.Replace(dumpChatResponse, "hello", payload, 1)
			upstream, capture := providertest.JSONServer(t, http.StatusOK, raw)
			if stream {
				body = strings.Replace(body, `"messages":`, `"stream":true,"messages":`, 1)
				raw = "event: vendor.private\r\ndata: {\"unknown\":\"keep exact\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + payload + "\",\"reasoning_content\":\"private reasoning\",\"tool_calls\":[{\"index\":0,\"id\":\"tool-1\",\"type\":\"function\",\"function\":{\"name\":\"lookup\",\"arguments\":\"{\\\"secret\\\":true}\"}}]},\"finish_reason\":null}]}\r\n\r\n" + chatCostStream
				upstream, capture = providertest.SSEServer(t, raw)
			}
			var baseline []byte
			for _, enabled := range []bool{false, true} {
				dir := t.TempDir()
				rewriter := replaceBodyRewriter("synthetic-rewrite", "original prompt", "rewritten prompt")
				srv, _ := costGateway(t, dumpRouter(upstream.URL), returnCosts, func(cfg *Config) {
					cfg.MasterKey = "synthetic-master-key"
					cfg.RequestRewriters = []ext.RequestRewriter{rewriter}
					cfg.BodySizeLimit = "4M"
					if enabled {
						cfg.DebugDumpDir = dir
					}
				})
				// The ingress file is decompressed JSON, not the gzip wire body.
				var compressed bytes.Buffer
				gz := gzip.NewWriter(&compressed)
				_, err := gz.Write([]byte(body))
				require.NoError(t, err)
				require.NoError(t, gz.Close())
				c, rec := echotest.Post(t, "/v1/chat/completions", compressed.Bytes(),
					echotest.WithHeader("Authorization", "Bearer synthetic-master-key"), echotest.WithHeader("Content-Encoding", "gzip"))
				srv.ServeHTTP(rec, c.Request())
				require.Equal(t, http.StatusOK, rec.Code)
				require.Equal(t, 1, rewriter.calls)
				assert.Contains(t, rec.Body.String(), `"cost":`+responseCostAmount)
				if !enabled {
					assert.Same(t, srv.echo, srv.httpHandler, "off must preserve the exact handler")
					baseline = append([]byte(nil), rec.Body.Bytes()...)
					continue
				}
				assert.Equal(t, baseline, rec.Body.Bytes(), "recording must not change inference")
				path, meta := onlyDump(t, dir)
				assert.Equal(t, []byte(body), readDumpBody(t, path, "client-request.body"))
				assert.Equal(t, capture.Last(t).Body, readDumpBody(t, path, "upstream-01-request.body"))
				assert.Contains(t, string(capture.Last(t).Body), "rewritten prompt")
				assert.NotContains(t, string(capture.Last(t).Body), "original prompt")
				assert.Equal(t, []byte(raw), readDumpBody(t, path, "upstream-01-response.body"))
				assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
				assert.Greater(t, meta.ClientRequest.Bytes, int64(requestlog.MaxBodyCapture))
				assert.Greater(t, meta.ClientResponse.Bytes, int64(requestlog.MaxBodyCapture))
				assert.True(t, meta.Finished)
				assert.True(t, meta.Complete)
				assert.Equal(t, rec.Code, meta.Status)
				require.Len(t, meta.Upstream, 1)
				assert.Equal(t, "openai", meta.Upstream[0].Provider)
				assert.Equal(t, "gpt-4o", meta.Upstream[0].Model)
			}
		})
	}
}

func TestDebugDumpSSEErrorEventPreserved(t *testing.T) {
	raw := "event: error\r\ndata: {\"error\":{\"message\":\"synthetic failure\",\"type\":\"server_error\"},\"unknown\":true}\r\n\r\ndata: [DONE]\n\n"
	upstream, _ := providertest.SSEServer(t, raw)
	dir := t.TempDir()
	srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
	rec := dumpPost(t, srv, strings.Replace(dumpChatBody, `"messages":`, `"stream":true,"messages":`, 1))
	path, meta := onlyDump(t, dir)
	assert.Equal(t, []byte(raw), readDumpBody(t, path, "upstream-01-response.body"))
	assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
	assert.True(t, meta.Finished)
}

func TestDebugDumpGatewayFailoverSeparatesProviders(t *testing.T) {
	const rejected = `{"error":{"message":"synthetic primary unavailable","type":"server_error"}}`
	primary, primaryCapture := providertest.JSONServer(t, http.StatusServiceUnavailable, rejected)
	fallback, fallbackCapture := providertest.JSONServer(t, http.StatusOK, anthropicCostMessage)
	router := dumpRouter(primary.URL)
	opts := providertest.Options(llmclient.Hooks{})
	opts.Resilience.Retry.MaxRetries = 0
	router.adapters["anthropic"] = anthropic.New(providers.ProviderConfig{APIKey: "synthetic-provider-key", BaseURL: fallback.URL}, opts)
	dir := t.TempDir()
	srv := New(router, &Config{
		MasterKey: "synthetic-master-key", DebugDumpDir: dir,
		FailoverResolver: failoverResolverStub{selectors: []core.ModelSelector{{Provider: "anthropic", Model: "claude-fable-5"}}},
	})
	rec := dumpPost(t, srv, dumpChatBody)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, 1, primaryCapture.Count())
	assert.Equal(t, 1, fallbackCapture.Count())
	path, meta := onlyDump(t, dir)
	require.Len(t, meta.Upstream, 2)
	assert.Equal(t, "openai", meta.Upstream[0].Provider)
	assert.Equal(t, http.StatusServiceUnavailable, meta.Upstream[0].Status)
	assert.Equal(t, "anthropic", meta.Upstream[1].Provider)
	assert.Equal(t, "claude-fable-5", meta.Upstream[1].Model)
	assert.Equal(t, primaryCapture.Last(t).Body, readDumpBody(t, path, "upstream-01-request.body"))
	assert.Equal(t, []byte(rejected), readDumpBody(t, path, "upstream-01-response.body"))
	assert.Equal(t, fallbackCapture.Last(t).Body, readDumpBody(t, path, "upstream-02-request.body"))
	assert.Equal(t, []byte(anthropicCostMessage), readDumpBody(t, path, "upstream-02-response.body"))
	assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
	assert.True(t, meta.Finished)
}

func TestDebugDumpBodyLimitStillEnforced(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(fmt.Sprintf("gzip=%t", compressed), func(t *testing.T) {
			upstream, capture := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
			dir := t.TempDir()
			srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir, BodySizeLimit: "1K"})
			body := []byte(strings.Replace(dumpChatBody, "original prompt", strings.Repeat("x", 2048), 1))
			opts := []echotest.Option{echotest.WithHeader("Authorization", "Bearer synthetic-master-key")}
			if compressed {
				var b bytes.Buffer
				gz := gzip.NewWriter(&b)
				_, err := gz.Write(body)
				require.NoError(t, err)
				require.NoError(t, gz.Close())
				body = b.Bytes()
				opts = append(opts, echotest.WithHeader("Content-Encoding", "gzip"))
			}
			c, rec := echotest.Post(t, "/v1/chat/completions", body, opts...)
			srv.ServeHTTP(rec, c.Request())
			assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
			assert.Zero(t, capture.Count())
		})
	}
}

func TestDebugDumpAuthAndOriginScope(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configure  func(*Config)
		token      string
		origin     core.RequestOrigin
		path       string
		wantStatus int
		wantDump   bool
	}{
		{name: "no auth", wantStatus: 200},
		{name: "missing auth", configure: func(c *Config) { c.MasterKey = "synthetic-master-key" }, wantStatus: 401},
		{name: "failed auth", configure: func(c *Config) { c.MasterKey = "synthetic-master-key" }, token: "wrong", wantStatus: 401},
		{name: "skip auth", configure: func(c *Config) {
			c.MasterKey = "synthetic-master-key"
			c.ExtraAuthSkipPaths = []string{"/v1/chat/completions"}
		}, token: "synthetic-master-key", wantStatus: 200},
		{name: "other endpoint", configure: func(c *Config) { c.MasterKey = "synthetic-master-key" }, token: "synthetic-master-key", path: "/v1/responses", wantStatus: 200},
		{name: "plugin inherited recorder", configure: func(c *Config) { c.MasterKey = "synthetic-master-key" }, token: "synthetic-master-key", origin: core.RequestOriginPlugin, wantStatus: 200},
		{name: "guardrail inherited recorder", configure: func(c *Config) { c.MasterKey = "synthetic-master-key" }, token: "synthetic-master-key", origin: core.RequestOriginGuardrail, wantStatus: 200},
		{name: "managed key", configure: func(c *Config) { c.Authenticator = accessKeys(map[string][]string{"managed": {apiaccess.Standard}}) }, token: "managed", wantStatus: 200, wantDump: true},
		{name: "extension", configure: func(c *Config) {
			c.RequestAuthenticators = []ext.RequestAuthenticator{&mockRequestAuthenticator{result: &ext.Authentication{PrincipalID: "synthetic-user"}}}
		}, wantStatus: 200, wantDump: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream, _ := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
			dir := t.TempDir()
			cfg := &Config{DebugDumpDir: dir}
			if tc.configure != nil {
				tc.configure(cfg)
			}
			srv := New(dumpRouter(upstream.URL), cfg)
			path := tc.path
			if path == "" {
				path = "/v1/chat/completions"
			}
			body := dumpChatBody
			if tc.path != "" {
				// Isolate endpoint selection from a provider's Responses support.
				srv.echo.POST(path, func(c *echo.Context) error { return c.String(200, "other endpoint") })
			}
			c, rec := echotest.Post(t, path, body)
			if tc.token != "" {
				c.Request().Header.Set("Authorization", "Bearer "+tc.token)
			}
			var inherited *debugdump.Recorder
			var inheritedDir string
			if tc.origin != "" {
				inheritedDir = t.TempDir()
				inherited = debugdump.New(inheritedDir, "outer", "/v1/chat/completions")
				require.NotNil(t, inherited)
				defer inherited.Finish(200, "")
				ctx := debugdump.WithRecorder(core.WithRequestOrigin(c.Request().Context(), tc.origin), inherited)
				c.SetRequest(c.Request().WithContext(ctx))
			}
			srv.ServeHTTP(rec, c.Request())
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			if tc.wantDump {
				path, meta := onlyDump(t, dir)
				assert.True(t, meta.Finished)
				assert.Equal(t, []byte(body), readDumpBody(t, path, "client-request.body"))
				require.Len(t, meta.Upstream, 1)
			} else {
				assert.Empty(t, entries)
			}
			if inherited != nil {
				inherited.Finish(200, "")
				path, meta := onlyDump(t, inheritedDir)
				assert.Empty(t, meta.Upstream)
				assert.Empty(t, readDumpBody(t, path, "client-request.body"))
				assert.Empty(t, readDumpBody(t, path, "client-response.body"))
			}
		})
	}
	t.Run("managed auth disabled after construction", func(t *testing.T) {
		auth := &mockAuthenticator{enabled: true}
		dir := t.TempDir()
		srv := New(costChatProvider(), &Config{Authenticator: auth, DebugDumpDir: dir})
		auth.enabled = false
		c, rec := echotest.Post(t, "/v1/chat/completions", bufferedCostRequests[0].body)
		srv.ServeHTTP(rec, c.Request())
		require.Equal(t, 200, rec.Code)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		assert.Empty(t, entries)
	})
}

func TestDebugDumpErrorsAndRecovery(t *testing.T) {
	for _, panicHandler := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%t", panicHandler), func(t *testing.T) {
			dir := t.TempDir()
			srv := New(costChatProvider(), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir, ResponseCostEnabled: true})
			srv.echo.POST("/v1/chat/completions", func(c *echo.Context) error {
				if panicHandler {
					panic("synthetic panic")
				}
				return echo.NewHTTPError(http.StatusTeapot, "synthetic error")
			})
			rec := dumpPost(t, srv, bufferedCostRequests[0].body)
			if panicHandler {
				assert.Equal(t, 500, rec.Code)
			} else {
				assert.Equal(t, 418, rec.Code)
			}
			path, meta := onlyDump(t, dir)
			assert.NotEmpty(t, rec.Body.Bytes())
			assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
			assert.True(t, meta.Finished)
			assert.Equal(t, rec.Code, meta.Status)
		})
	}
}

// The response writer accepts a prefix, exactly as a broken client connection
// can do. A nil-error short write is also incomplete; flushing can fail later.
type dumpFailingWriter struct {
	*httptest.ResponseRecorder
	remaining int
	writeErr  error
	flushErr  error
}

func (w *dumpFailingWriter) Write(p []byte) (int, error) {
	n := min(len(p), w.remaining)
	w.remaining -= n
	_, _ = w.ResponseRecorder.Write(p[:n])
	return n, w.writeErr
}
func (w *dumpFailingWriter) FlushError() error { return w.flushErr }

func TestDebugDumpOutputFailuresAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		writeErr  error
		flushErr  error
		cancel    bool
		remaining int
	}{
		{name: "mid-write error", writeErr: errors.New("synthetic write failure"), remaining: 7},
		{name: "short write", remaining: 7},
		{name: "flush error", flushErr: errors.New("synthetic flush failure"), remaining: 100},
		{name: "request canceled", cancel: true, remaining: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			srv := New(dumpRouter("http://unused"), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var reached bool
			srv.echo.POST("/v1/chat/completions", func(c *echo.Context) error {
				reached = true
				_, _ = c.Response().Write([]byte("first output"))
				_, _ = c.Response().Write([]byte(" second output"))
				_ = http.NewResponseController(c.Response()).Flush()
				if tc.cancel {
					cancel()
				}
				return nil
			})
			c, rec := echotest.Post(t, "/v1/chat/completions", dumpChatBody, echotest.WithHeader("Authorization", "Bearer synthetic-master-key"))
			writer := &dumpFailingWriter{ResponseRecorder: rec, remaining: tc.remaining, writeErr: tc.writeErr, flushErr: tc.flushErr}
			srv.ServeHTTP(writer, c.Request().WithContext(ctx))
			require.True(t, reached, "must exercise output failure, not an earlier middleware rejection")
			const attempted = "first output second output"
			assert.Equal(t, attempted[:min(tc.remaining, len(attempted))], rec.Body.String())
			path, meta := onlyDump(t, dir)
			assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
			assert.Equal(t, int64(rec.Body.Len()), meta.ClientResponse.Bytes)
			assert.True(t, meta.Finished)
			assert.False(t, meta.Complete)
			assert.False(t, meta.ClientResponse.Complete)
			assert.Equal(t, "write_error", meta.ClientResponse.State)
			assert.NotContains(t, string(readDumpBody(t, path, "meta.json")), "synthetic")
		})
	}
}

func TestDebugDumpParallelDuplicateClientIDs(t *testing.T) {
	upstream, _ := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
	dir := t.TempDir()
	srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
	const count = 8
	var wg sync.WaitGroup
	for i := range count {
		c, rec := echotest.Post(t, "/v1/chat/completions", strings.Replace(dumpChatBody, "original prompt", fmt.Sprintf("request-%d", i), 1),
			echotest.WithHeader("Authorization", "Bearer synthetic-master-key"), echotest.WithHeader(core.RequestIDHeader, "../../same/client-id"))
		wg.Go(func() {
			srv.ServeHTTP(rec, c.Request())
			assert.Equal(t, http.StatusOK, rec.Code)
		})
	}
	wg.Wait()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, count)
	seen := map[string]bool{}
	for _, entry := range entries {
		assert.True(t, strings.HasPrefix(entry.Name(), "request-"))
		path := filepath.Join(dir, entry.Name())
		var meta debugdump.Metadata
		require.NoError(t, json.Unmarshal(readDumpBody(t, path, "meta.json"), &meta))
		assert.Equal(t, "../../same/client-id", meta.RequestID)
		assert.True(t, meta.Finished)
		body := string(readDumpBody(t, path, "client-request.body"))
		assert.False(t, seen[body], "each request needs its own body")
		seen[body] = true
		var client, upstream core.ChatRequest
		require.NoError(t, json.Unmarshal([]byte(body), &client))
		require.NoError(t, json.Unmarshal(readDumpBody(t, path, "upstream-01-request.body"), &upstream))
		assert.Equal(t, client.Messages, upstream.Messages, "request boundaries must not cross between concurrent calls")
		assert.Equal(t, "hello", dumpChatContent(t, readDumpBody(t, path, "client-response.body")))
	}
}

func dumpChatContent(t *testing.T, body []byte) any {
	t.Helper()
	var response core.ChatResponse
	require.NoError(t, json.Unmarshal(body, &response))
	require.NotEmpty(t, response.Choices)
	return response.Choices[0].Message.Content
}

func TestDebugDumpCreationFailureIsFailOpen(t *testing.T) {
	upstream, _ := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blocked, []byte("synthetic"), 0600))
	var baseline *httptest.ResponseRecorder
	for _, dir := range []string{"", blocked} {
		srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
		rec := dumpPost(t, srv, dumpChatBody)
		require.Equal(t, http.StatusOK, rec.Code)
		if baseline == nil {
			baseline = rec
			continue
		}
		assert.Equal(t, baseline.Code, rec.Code)
		assert.Equal(t, baseline.Body.Bytes(), rec.Body.Bytes())
	}
}

func TestDebugDumpCacheHitHasNoUpstream(t *testing.T) {
	upstream, capture := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
	dir := t.TempDir()
	srv, _ := costGateway(t, dumpRouter(upstream.URL), returnCosts, cachedResponses(t), func(c *Config) {
		c.MasterKey = "synthetic-master-key"
		c.DebugDumpDir = dir
	})
	t.Cleanup(func() { assert.NoError(t, srv.Shutdown(context.Background())) })
	miss := dumpPost(t, srv, dumpChatBody)
	require.Equal(t, http.StatusOK, miss.Code)
	var hit *httptest.ResponseRecorder
	require.Eventually(t, func() bool {
		hit = dumpPost(t, srv, dumpChatBody)
		return hit.Header().Get("X-Cache") != ""
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, http.StatusOK, hit.Code)
	assert.Equal(t, 1, capture.Count())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var hits int
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		var meta debugdump.Metadata
		require.NoError(t, json.Unmarshal(readDumpBody(t, path, "meta.json"), &meta))
		if len(meta.Upstream) != 0 {
			continue
		}
		hits++
		files, err := os.ReadDir(path)
		require.NoError(t, err)
		require.Len(t, files, 3, "cache hit has only client bodies and metadata")
		assert.Equal(t, []byte(dumpChatBody), readDumpBody(t, path, "client-request.body"))
		assert.Equal(t, hit.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
		assert.True(t, meta.Complete)
	}
	assert.Positive(t, hits)
}

func TestDebugDumpBodyReplacementAndLateRead(t *testing.T) {
	dir := t.TempDir()
	srv := New(dumpRouter("http://unused"), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
	var original io.ReadCloser
	srv.echo.POST("/v1/chat/completions", func(c *echo.Context) error {
		original = c.Request().Body
		// The normal body-capture middleware has already replaced the reader.
		// Replace it once more without closing the previous application reader.
		c.Request().Body = io.NopCloser(strings.NewReader("replacement"))
		return c.String(200, "ok")
	})
	rec := dumpPost(t, srv, dumpChatBody)
	require.Equal(t, 200, rec.Code)
	path, meta := onlyDump(t, dir)
	before := readDumpBody(t, path, "meta.json")
	assert.True(t, meta.Finished)
	assert.Equal(t, []byte(dumpChatBody), readDumpBody(t, path, "client-request.body"))
	require.NotNil(t, original)
	_, err := io.ReadAll(original)
	require.NoError(t, err)
	require.NoError(t, original.Close())
	assert.Equal(t, before, readDumpBody(t, path, "meta.json"))
	assert.Equal(t, []byte(dumpChatBody), readDumpBody(t, path, "client-request.body"))
}

func TestDebugDumpBeforeServePreservesTimeouts(t *testing.T) {
	dir := t.TempDir()
	srv := New(nil, &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
	sc := newGatewayStartConfig("127.0.0.1:0")
	httpServer := &http.Server{Handler: srv.echo}
	require.NoError(t, srv.beforeServe(sc.BeforeServeFunc)(httpServer))
	assert.Equal(t, inboundServerReadTimeout, httpServer.ReadTimeout)
	assert.Equal(t, inboundServerReadHeaderTimeout, httpServer.ReadHeaderTimeout)
	assert.Equal(t, inboundServerWriteTimeout, httpServer.WriteTimeout)
	assert.Equal(t, inboundServerIdleTimeout, httpServer.IdleTimeout)
	// Verify the installed handler actually records, rather than comparing
	// function-backed http.Handler values (which have no pointer identity).
	c, rec := echotest.Post(t, "/v1/chat/completions", `{}`, echotest.WithHeader("Authorization", "Bearer synthetic-master-key"))
	httpServer.Handler.ServeHTTP(rec, c.Request())
	_, meta := onlyDump(t, dir)
	assert.True(t, meta.Finished)

	wantErr := errors.New("synthetic configure failure")
	assert.ErrorIs(t, srv.beforeServe(func(*http.Server) error { return wantErr })(httpServer), wantErr)
}

func TestDebugDumpWriterPreservesResponseController(t *testing.T) {
	base := &deadlineTrackingWriter{ResponseRecorder: httptest.NewRecorder()}
	writer := &debugDumpWriter{ResponseWriter: base, state: &debugDumpState{}}
	assert.Same(t, base, writer.Unwrap())
	deadline := time.Now().Add(time.Second)
	require.NoError(t, http.NewResponseController(writer).SetWriteDeadline(deadline))
	require.Equal(t, []time.Time{deadline}, base.deadlines)
	require.NoError(t, http.NewResponseController(writer).Flush())
	assert.True(t, base.Flushed)
}

func TestDebugDumpStartPathsUseOuterHandler(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprintf("prebound=%t", prebound), func(t *testing.T) {
			upstream, _ := providertest.JSONServer(t, http.StatusOK, dumpChatResponse)
			dir := t.TempDir()
			srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir, BasePath: "/gateway"})
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			addr := listener.Addr().String()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			if prebound {
				go func() { done <- srv.StartWithListener(ctx, listener) }()
			} else {
				// Start owns its listening socket. Reserve an unused loopback
				// address first, then release it for that production entry point.
				require.NoError(t, listener.Close())
				go func() { done <- srv.Start(ctx, addr) }()
			}
			t.Cleanup(func() {
				cancel()
				defer listener.Close()
				select {
				case err := <-done:
					assert.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Error("server did not stop")
				}
			})
			client := &http.Client{Timeout: 5 * time.Second}
			defer client.CloseIdleConnections()
			var resp *http.Response
			require.Eventually(t, func() bool {
				req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/gateway/v1/chat/completions", strings.NewReader(dumpChatBody))
				if !assert.NoError(t, err) {
					return false
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer synthetic-master-key")
				resp, err = client.Do(req)
				return err == nil
			}, 5*time.Second, 5*time.Millisecond)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
			// Socket delivery can precede the outer handler's deferred metadata rename.
			require.Eventually(t, func() bool {
				entries, err := os.ReadDir(dir)
				if err != nil || len(entries) != 1 {
					return false
				}
				p, err := os.ReadFile(filepath.Join(dir, entries[0].Name(), "meta.json"))
				var meta debugdump.Metadata
				return err == nil && json.Unmarshal(p, &meta) == nil && meta.Finished
			}, time.Second, time.Millisecond)
			path, meta := onlyDump(t, dir)
			assert.Equal(t, []byte(dumpChatBody), readDumpBody(t, path, "client-request.body"))
			assert.Equal(t, body, readDumpBody(t, path, "client-response.body"))
			assert.True(t, meta.Complete)
		})
	}
}
