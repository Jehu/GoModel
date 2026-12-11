package llmclient

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func internalDumpContext(t *testing.T) (context.Context, *debugdump.Recorder, string) {
	t.Helper()
	root := t.TempDir()
	r := debugdump.New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	r.WrapClientRequest(nil)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	return debugdump.WithRecorder(context.Background(), r), r, filepath.Join(root, entries[0].Name())
}
func internalDumpMetadata(t *testing.T, dir string) debugdump.Metadata {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	require.NoError(t, err)
	var m debugdump.Metadata
	require.NoError(t, json.Unmarshal(p, &m))
	return m
}
func internalDumpBody(t *testing.T, dir, name string) string {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	return string(p)
}
func TestDebugDumpGetBodyAndClientIdentity(t *testing.T) {
	ctx, r, dir := internalDumpContext(t)
	base := &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := New(DefaultConfig("provider", "http://unused"), nil)
	client.httpClient = base
	req := Request{Method: http.MethodPost, Endpoint: "/chat/completions", RawBody: []byte("raw exact")}
	assert.Same(t, base, client.debugDumpHTTPClient(context.Background(), req))
	assert.Same(t, base, client.debugDumpHTTPClient(core.WithRequestOrigin(ctx, core.RequestOriginPlugin), req))
	httpReq, err := client.buildRequest(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, httpReq.GetBody)
	for range 3 {
		body, err := httpReq.GetBody()
		require.NoError(t, err)
		p, err := io.ReadAll(body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
		assert.Equal(t, "raw exact", string(p))
	}
	assert.Empty(t, internalDumpMetadata(t, dir).Upstream)
	var delegated atomic.Int32
	transport := dumpRoundTrip(func(got *http.Request) (*http.Response, error) {
		delegated.Add(1)
		assert.Same(t, httpReq, got)
		for range 2 {
			b, err := got.GetBody()
			require.NoError(t, err)
			p, err := io.ReadAll(b)
			require.NoError(t, err)
			assert.Equal(t, "raw exact", string(p))
			_ = b.Close()
		}
		p, err := io.ReadAll(got.Body)
		require.NoError(t, err)
		assert.Equal(t, "raw exact", string(p))
		_ = got.Body.Close()
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	base.Transport = &transport
	wrapped := client.debugDumpHTTPClient(ctx, req)
	assert.NotSame(t, base, wrapped)
	assert.Same(t, base.Transport, wrapped.Transport.(*debugDumpTransport).next)
	assert.Equal(t, base.Timeout, wrapped.Timeout)
	assert.NotNil(t, wrapped.CheckRedirect)
	resp, err := wrapped.Transport.RoundTrip(httpReq)
	require.NoError(t, err)
	_, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, int32(1), delegated.Load())
	r.Finish(200, "")
	assert.Len(t, internalDumpMetadata(t, dir).Upstream, 1)
	assert.Equal(t, "raw exact", internalDumpBody(t, dir, "upstream-01-request.body"))
}

func TestDebugDumpReplayFailureLeavesOriginalRequestUntouched(t *testing.T) {
	ctx, r, dir := internalDumpContext(t)
	client := New(DefaultConfig("provider", "http://unused"), nil)
	request := Request{Method: http.MethodPost, Endpoint: "/chat/completions", RawBody: []byte("original payload")}
	httpReq, err := client.buildRequest(ctx, request)
	require.NoError(t, err)
	var replayCalls int
	httpReq.GetBody = func() (io.ReadCloser, error) {
		replayCalls++
		return nil, errors.New("private replay error")
	}
	client.httpClient.Transport = dumpRoundTrip(func(req *http.Request) (*http.Response, error) {
		assert.Same(t, httpReq, req)
		p, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		assert.Equal(t, "original payload", string(p))
		require.NoError(t, req.Body.Close())
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("response"))}, nil
	})
	resp, err := client.debugDumpHTTPClient(ctx, request).Transport.RoundTrip(httpReq)
	require.NoError(t, err)
	p, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "response", string(p))
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, 1, replayCalls)
	r.Finish(200, "application/json")
	m := internalDumpMetadata(t, dir)
	require.Len(t, m.Upstream, 1)
	assert.Equal(t, "unavailable", m.Upstream[0].Request.State)
	assert.False(t, m.Complete)
	assert.NotContains(t, internalDumpBody(t, dir, "meta.json"), "private replay error")
}

type dumpRoundTrip func(*http.Request) (*http.Response, error)

func (f dumpRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
