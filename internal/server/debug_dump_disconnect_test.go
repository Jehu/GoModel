package server

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/enterpilot/gomodel/internal/providers/providertest"
)

type disconnectWriteSpy struct {
	http.ResponseWriter
	body bytes.Buffer
}

func (w *disconnectWriteSpy) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	_, _ = w.body.Write(p[:n])
	return n, err
}

func (w *disconnectWriteSpy) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *disconnectWriteSpy) FlushError() error {
	return http.NewResponseController(w.ResponseWriter).Flush()
}
func (w *disconnectWriteSpy) Flush() { _ = w.FlushError() }

// A real client socket closes while the provider still holds its stream open.
// The recorder must finalize the prefix without draining or calling it complete.
func TestDebugDumpLiveStreamDisconnect(t *testing.T) {
	const first = "data: {\"id\":\"disconnect\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first\"},\"finish_reason\":null}]}\n\n"
	upstreamCanceled := make(chan struct{})
	release := make(chan struct{})
	upstream, _ := providertest.Server(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, first)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
			close(upstreamCanceled)
		case <-release:
		}
	})
	// Unblock the mock even when an assertion fails before cancellation.
	defer close(release)
	dir := t.TempDir()
	srv := New(dumpRouter(upstream.URL), &Config{MasterKey: "synthetic-master-key", DebugDumpDir: dir})
	written := make(chan []byte, 1)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		spy := &disconnectWriteSpy{ResponseWriter: w}
		srv.ServeHTTP(spy, r)
		written <- spy.body.Bytes()
	}))
	t.Cleanup(gateway.Close)
	conn, err := net.DialTimeout("tcp", gateway.Listener.Addr().String(), 3*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	body := strings.Replace(dumpChatBody, `"messages":`, `"stream":true,"messages":`, 1)
	req, err := http.NewRequest(http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer synthetic-master-key")
	req.Header.Set("Content-Type", "application/json")
	require.NoError(t, req.Write(conn))
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	received := make([]byte, len(first))
	_, err = io.ReadFull(resp.Body, received)
	require.NoError(t, err)
	require.Equal(t, first, string(received))
	require.NoError(t, conn.Close())
	select {
	case <-upstreamCanceled:
	case <-time.After(5 * time.Second):
		t.Fatal("client disconnect did not cancel the provider request")
	}
	var accepted []byte
	select {
	case accepted = <-written:
	case <-time.After(5 * time.Second):
		t.Fatal("client disconnect did not finalize the gateway response")
	}
	path, meta := onlyDump(t, dir)
	assert.False(t, meta.Complete)
	assert.False(t, meta.ClientResponse.Complete)
	require.Len(t, meta.Upstream, 1)
	assert.False(t, meta.Upstream[0].Response.Complete)
	assert.Equal(t, []byte(first), readDumpBody(t, path, "upstream-01-response.body"))
	// Successful Write means accepted by net/http, not acknowledged by the
	// remote client. The normal stream-error frame can still be accepted after
	// the disconnect. Compare against actual successful writes, not just reads.
	assert.True(t, bytes.HasPrefix(accepted, received))
	assert.Equal(t, accepted, readDumpBody(t, path, "client-response.body"))
	assert.Equal(t, int64(len(accepted)), meta.ClientResponse.Bytes)
}
