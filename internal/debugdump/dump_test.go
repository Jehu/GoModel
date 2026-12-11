package debugdump

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readMeta(t *testing.T, dir string) Metadata {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	require.NoError(t, err)
	var m Metadata
	require.NoError(t, json.Unmarshal(p, &m))
	return m
}
func onlyDir(t *testing.T, root string) string {
	t.Helper()
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	return filepath.Join(root, entries[0].Name())
}
func TestRecorderRawBodiesAndPermissions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "nested", "dumps")
	r := New(root, "../../untrusted-id", "/v1/chat/completions?secret=hidden")
	require.NotNil(t, r)
	dir := onlyDir(t, root)
	m := readMeta(t, dir)
	assert.False(t, m.Complete)
	assert.False(t, m.Finished)
	request := "{\n \"prompt\":\"plaintext-secret\" }\n"
	b := r.WrapClientRequest(io.NopCloser(strings.NewReader(request)))
	got, err := io.ReadAll(b)
	require.NoError(t, err)
	assert.Equal(t, request, string(got))
	response := []byte("data: {\"unknown\":true,\"reasoning\":\"secret\",\"tool\":{}}\r\n\r\n")
	r.WriteClientResponse(response)
	r.Finish(200, "text/event-stream; charset=utf-8")
	r.Finish(500, "ignored")
	m = readMeta(t, dir)
	assert.True(t, m.Complete)
	assert.True(t, m.Finished)
	assert.Equal(t, "../../untrusted-id", m.RequestID)
	assert.Equal(t, "/v1/chat/completions", m.Endpoint)
	assert.Equal(t, 200, m.Status)
	assert.Equal(t, "text/event-stream", m.ContentType)
	assert.Equal(t, int64(len(request)), m.ClientRequest.Bytes)
	for name, want := range map[string]string{"client-request.body": request, "client-response.body": string(response)} {
		p, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		assert.Equal(t, want, string(p))
	}
	for _, path := range []string{root, filepath.Dir(root), dir} {
		st, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0700), st.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		st, err := entry.Info()
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0600), st.Mode().Perm())
	}
	// Finish owns files even when the caller replaces its body and never closes it.
	require.NoError(t, b.Close())
	r2 := New(root, "../../untrusted-id", "/v1/chat/completions")
	require.NotNil(t, r2)
	r2.Finish(200, "")
	entries, err = os.ReadDir(root)
	require.NoError(t, err)
	assert.Len(t, entries, 2)
}
func TestRecorderBodyStates(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  io.ReadCloser
		read  bool
		close bool
		state string
	}{
		{"EOF", io.NopCloser(strings.NewReader("x")), true, true, "eof"},
		{"early close", io.NopCloser(strings.NewReader("x")), false, true, "closed"},
		{"read error", io.NopCloser(&errorReader{}), true, true, "read_error"},
		{"never read", io.NopCloser(strings.NewReader("x")), false, false, "incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			r := New(root, "id", "/v1/chat/completions")
			require.NotNil(t, r)
			b := r.WrapClientRequest(tc.body)
			if tc.read {
				_, _ = io.ReadAll(b)
			}
			if tc.close {
				_ = b.Close()
			}
			r.Finish(200, "application/json")
			m := readMeta(t, onlyDir(t, root))
			assert.Equal(t, tc.state, m.ClientRequest.State)
			assert.Equal(t, tc.state == "eof", m.Complete)
		})
	}
}

type errorReader struct{}

func (*errorReader) Read(p []byte) (int, error) {
	copy(p, "x")
	return 1, errors.New("raw-secret-error")
}

type blockedReader struct {
	entered chan struct{}
	release chan struct{}
}

func (b *blockedReader) Read(p []byte) (int, error) {
	close(b.entered)
	<-b.release
	copy(p, "late")
	return 4, io.EOF
}
func (*blockedReader) Close() error { return nil }
func TestFinishAgainstActiveAndLateRead(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	raw := &blockedReader{make(chan struct{}), make(chan struct{})}
	b := r.WrapClientRequest(raw)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p := make([]byte, 8)
		n, err := b.Read(p)
		assert.Equal(t, 4, n)
		assert.ErrorIs(t, err, io.EOF)
	}()
	<-raw.entered
	r.Finish(200, "application/json")
	before, err := os.ReadFile(filepath.Join(onlyDir(t, root), "meta.json"))
	require.NoError(t, err)
	close(raw.release)
	<-done
	after, err := os.ReadFile(filepath.Join(onlyDir(t, root), "meta.json"))
	require.NoError(t, err)
	assert.Equal(t, before, after)
	m := readMeta(t, onlyDir(t, root))
	assert.False(t, m.Complete)
	assert.Equal(t, "incomplete", m.ClientRequest.State)
	assert.Zero(t, m.ClientRequest.Bytes)
}
func TestConcurrentLifecycle(t *testing.T) {
	for range 20 {
		root := t.TempDir()
		r := New(root, "id", "/v1/chat/completions")
		require.NotNil(t, r)
		b := r.WrapClientRequest(io.NopCloser(strings.NewReader(strings.Repeat("x", 4096))))
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); _, _ = io.ReadAll(b); _ = b.Close() }()
		go func() { defer wg.Done(); r.WriteClientResponse([]byte("result")); r.ClientWriteError() }()
		go func() { defer wg.Done(); r.Finish(200, "application/json") }()
		wg.Wait()
		r.Finish(500, "")
		assert.True(t, readMeta(t, onlyDir(t, root)).Finished)
	}
}
func TestFailuresAreFailOpenAndDoNotLogSecrets(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	assert.Nil(t, New("", "id", "/chat"))
	root := t.TempDir()
	bad := filepath.Join(root, "private-secret-path")
	require.NoError(t, os.WriteFile(bad, []byte("x"), 0600))
	assert.Nil(t, New(bad, "secret-id", "/chat"))
	r := New(filepath.Join(root, "ok"), "id", "/chat")
	require.NotNil(t, r)
	// A closed owned file deterministically simulates a disk failure without relying on UID/permissions.
	require.NoError(t, r.clientRequest.file.Close())
	b := r.WrapClientRequest(io.NopCloser(strings.NewReader("plaintext-secret")))
	p, err := io.ReadAll(b)
	require.NoError(t, err)
	assert.Equal(t, "plaintext-secret", string(p))
	r.Finish(200, "application/json")
	m := readMeta(t, onlyDir(t, filepath.Join(root, "ok")))
	assert.False(t, m.Complete)
	assert.Equal(t, "file_error", m.ClientRequest.State)
	assert.Contains(t, logs.String(), "debug dump")
	for _, secret := range []string{"private-secret-path", "plaintext-secret", "secret-id", "file already closed"} {
		assert.NotContains(t, logs.String(), secret)
	}
}
func TestNilRecorderPreservesReaders(t *testing.T) {
	var r *Recorder
	b := &blockedReader{make(chan struct{}), make(chan struct{})}
	assert.Same(t, b, r.WrapClientRequest(b))
	r.WriteClientResponse([]byte("x"))
	r.ClientWriteError()
	r.Finish(200, "")
}

func TestMetadataFailureRemainsIncompleteAfterRecovery(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	dir := onlyDir(t, root)
	path := filepath.Join(dir, "meta.json")
	// Prevent replacing the metadata without depending on process privileges.
	require.NoError(t, os.Rename(path, path+".saved"))
	require.NoError(t, os.Mkdir(path, 0700))
	assert.False(t, r.saveMeta())
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Rename(path+".saved", path))
	r.WrapClientRequest(nil)
	r.Finish(200, "application/json")
	assert.False(t, readMeta(t, dir).Complete)
}

func TestFinishClosesAllOwnedFilesWithoutClosingBodies(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	b := &closeTrackingBody{Reader: strings.NewReader("original")}
	r.WrapClientRequest(b)
	a := r.BeginAttempt("provider", "model", "/chat/completions")
	require.NotNil(t, a)
	a.CaptureRequest(io.NopCloser(strings.NewReader("serialized")))
	upstream := &closeTrackingBody{Reader: strings.NewReader("unread")}
	a.WrapResponse(upstream, 200, "application/json")
	r.Finish(200, "application/json")
	for _, file := range r.bodies {
		assert.Nil(t, file.file)
	}
	assert.False(t, b.closed)
	assert.False(t, upstream.closed)
	assert.Nil(t, r.BeginAttempt("late", "late", "/late"))
	a.TransportError()
	a.RequestUnavailable()
	r.WriteClientResponse([]byte("late"))
	r.ClientWriteError()
	m := readMeta(t, onlyDir(t, root))
	assert.False(t, m.Complete)
	assert.False(t, m.Upstream[0].TransportError)
	assert.Zero(t, m.ClientResponse.Bytes)
}

type closeTrackingBody struct {
	*strings.Reader
	closed bool
}

func (b *closeTrackingBody) Close() error { b.closed = true; return nil }

func TestAttemptResponseFileFailureDoesNotChangeReads(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	r.WrapClientRequest(nil)
	a := r.BeginAttempt("provider", "model", "https://user:secret@example.invalid/chat?token=hidden")
	require.NotNil(t, a)
	a.CaptureRequest(io.NopCloser(strings.NewReader("serialized")))
	require.NoError(t, a.response.file.Close())
	body := a.WrapResponse(io.NopCloser(strings.NewReader("raw upstream")), 200, "application/json")
	p, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.Equal(t, "raw upstream", string(p))
	require.NoError(t, body.Close())
	r.Finish(200, "application/json")
	m := readMeta(t, onlyDir(t, root))
	require.Len(t, m.Upstream, 1)
	assert.Equal(t, "file_error", m.Upstream[0].Response.State)
	assert.Empty(t, m.Upstream[0].Endpoint)
	assert.False(t, m.Complete)
}

func TestConcurrentAttemptFinalization(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	r.WrapClientRequest(nil)
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a := r.BeginAttempt("provider", "model", "/chat/completions")
			a.CaptureRequest(io.NopCloser(strings.NewReader("serialized")))
			body := a.WrapResponse(io.NopCloser(strings.NewReader("raw")), 200, "application/json")
			_, err := io.ReadAll(body)
			assert.NoError(t, err)
			assert.NoError(t, body.Close())
		}()
	}
	r.Finish(200, "application/json")
	wg.Wait()
	before, err := os.ReadFile(filepath.Join(onlyDir(t, root), "meta.json"))
	require.NoError(t, err)
	r.Finish(500, "ignored")
	after, err := os.ReadFile(filepath.Join(onlyDir(t, root), "meta.json"))
	require.NoError(t, err)
	assert.Equal(t, before, after)
}

func TestClientWriteFailureKeepsOnlyReportedBytes(t *testing.T) {
	root := t.TempDir()
	r := New(root, "id", "/v1/chat/completions")
	require.NotNil(t, r)
	r.WrapClientRequest(nil)
	r.WriteClientResponse([]byte("written prefix"))
	r.ClientWriteError()
	r.Finish(200, "text/event-stream")
	dir := onlyDir(t, root)
	m := readMeta(t, dir)
	assert.Equal(t, "write_error", m.ClientResponse.State)
	assert.Equal(t, int64(len("written prefix")), m.ClientResponse.Bytes)
	assert.False(t, m.Complete)
	p, err := os.ReadFile(filepath.Join(dir, "client-response.body"))
	require.NoError(t, err)
	assert.Equal(t, "written prefix", string(p))
}
