// Package debugdump records plaintext application bodies when explicitly enabled.
// Recording failures never become inference errors. The recorder owns its files,
// but never owns (or drains) the application's request and response readers.
package debugdump

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// BodyMetadata describes only the bytes successfully saved and their lifecycle.
// Only eof (read bodies) and complete (client writes) represent full captures.
type BodyMetadata struct {
	Bytes    int64  `json:"bytes"`
	State    string `json:"state"`
	Complete bool   `json:"complete"`
}

// AttemptMetadata corresponds to one visible transport RoundTrip, not retries
// performed internally by a delegated transport.
type AttemptMetadata struct {
	Provider       string       `json:"provider"`
	Model          string       `json:"model"`
	Endpoint       string       `json:"endpoint"`
	Status         int          `json:"status"`
	ContentType    string       `json:"content_type"`
	TransportError bool         `json:"transport_error"`
	Request        BodyMetadata `json:"request"`
	Response       BodyMetadata `json:"response"`
}

// Metadata is deliberately allowlisted: no URLs, arbitrary headers or errors.
type Metadata struct {
	RequestID      string             `json:"request_id"`
	Endpoint       string             `json:"endpoint"`
	Status         int                `json:"status"`
	ContentType    string             `json:"content_type"`
	Finished       bool               `json:"finished"`
	Complete       bool               `json:"complete"`
	ClientRequest  BodyMetadata       `json:"client_request"`
	ClientResponse BodyMetadata       `json:"client_response"`
	Upstream       []*AttemptMetadata `json:"upstream"`
}

type bodyFile struct {
	file *os.File
	meta *BodyMetadata
}

// Recorder serializes all file writes and finalization. Underlying body reads
// happen outside the mutex: Finish must not wait on a stalled provider/client.
type Recorder struct {
	mu             sync.Mutex
	dir            string
	meta           Metadata
	clientRequest  *bodyFile
	clientResponse *bodyFile
	bodies         []*bodyFile
	metadataFailed bool
}

type contextKey struct{}

func WithRecorder(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, contextKey{}, r)
}
func FromContext(ctx context.Context) *Recorder {
	r, _ := ctx.Value(contextKey{}).(*Recorder)
	return r
}

// New creates a server-named directory and initial, explicitly incomplete meta.
// An empty directory disables recording. On failure it returns nil and logs only
// a static operation label, never the path, payload, request ID or OS error.
func New(dir, requestID, endpoint string) *Recorder {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		dumpError("create_directory")
		return nil
	}
	if err := os.Chmod(dir, 0700); err != nil {
		dumpError("directory_permissions")
		return nil
	}
	path, err := os.MkdirTemp(dir, "request-")
	if err != nil {
		dumpError("create_request_directory")
		return nil
	}
	if err := os.Chmod(path, 0700); err != nil {
		dumpError("directory_permissions")
		return nil
	}
	r := &Recorder{dir: path, meta: Metadata{RequestID: requestID, Endpoint: logicalEndpoint(endpoint), Upstream: []*AttemptMetadata{}}}
	r.clientRequest = r.openBody("client-request.body", &r.meta.ClientRequest)
	r.clientResponse = r.openBody("client-response.body", &r.meta.ClientResponse)
	if !r.saveMeta() || r.clientRequest.meta.State == "file_error" || r.clientResponse.meta.State == "file_error" {
		for _, b := range r.bodies {
			r.closeFile(b)
		}
		return nil
	}
	return r
}

func dumpError(operation string) { slog.Warn("debug dump recording failed", "operation", operation) }

// Only logical paths are recorded. An accidentally supplied absolute URL is
// omitted rather than exposing its host, userinfo, query or deployment details.
func logicalEndpoint(endpoint string) string {
	endpoint, _, _ = strings.Cut(endpoint, "?")
	endpoint, _, _ = strings.Cut(endpoint, "#")
	if !strings.HasPrefix(endpoint, "/") || strings.HasPrefix(endpoint, "//") {
		return ""
	}
	return endpoint
}
func mediaType(value string) string {
	v, _, err := mime.ParseMediaType(value)
	if err != nil {
		return ""
	}
	return v
}

// Caller holds mu after construction.
func (r *Recorder) openBody(name string, meta *BodyMetadata) *bodyFile {
	meta.State = "pending"
	b := &bodyFile{meta: meta}
	r.bodies = append(r.bodies, b)
	f, err := os.OpenFile(filepath.Join(r.dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		err = f.Chmod(0600)
	}
	if err != nil {
		if f != nil {
			_ = f.Close()
		}
		meta.State = "file_error"
		dumpError("create_body")
		return b
	}
	b.file = f
	return b
}
func (r *Recorder) saveMeta() bool {
	p, err := json.MarshalIndent(r.meta, "", "  ")
	if err != nil {
		return r.metadataError()
	}
	// Publish only after a successful write AND close. A final metadata failure
	// must leave the previous incomplete record, never a plausible complete one.
	f, err := os.CreateTemp(r.dir, ".meta-")
	if err != nil {
		return r.metadataError()
	}
	defer func() { _ = os.Remove(f.Name()) }()
	chmodErr := f.Chmod(0600)
	_, writeErr := f.Write(p)
	closeErr := f.Close()
	if chmodErr != nil || writeErr != nil || closeErr != nil {
		return r.metadataError()
	}
	if err := os.Rename(f.Name(), filepath.Join(r.dir, "meta.json")); err != nil {
		return r.metadataError()
	}
	return true
}
func (r *Recorder) metadataError() bool {
	r.metadataFailed = true
	r.meta.Complete = false
	dumpError("write_metadata")
	return false
}
func (r *Recorder) write(b *bodyFile, p []byte) {
	if r.meta.Finished || b.file == nil || b.meta.State == "file_error" {
		return
	}
	n, err := b.file.Write(p)
	b.meta.Bytes += int64(n)
	if err != nil || n != len(p) {
		b.meta.State = "file_error"
		b.meta.Complete = false
		dumpError("write_body")
		r.closeFile(b)
	}
}
func (r *Recorder) closeFile(b *bodyFile) {
	if b.file == nil {
		return
	}
	if err := b.file.Close(); err != nil {
		b.meta.State = "file_error"
		b.meta.Complete = false
		dumpError("close_body")
	}
	b.file = nil
}
func (r *Recorder) wrap(body io.ReadCloser, b *bodyFile) io.ReadCloser {
	if r.meta.Finished {
		return body
	}
	if body == nil {
		if b.meta.State == "pending" {
			b.meta.State = "eof"
			b.meta.Complete = true
		}
		return nil
	}
	return &bodyReader{body: body, recorder: r, target: b}
}

// WrapClientRequest copies only bytes the normal ingress path reads. It neither
// eagerly consumes nor drains the body. A nil recorder preserves pointer identity.
func (r *Recorder) WrapClientRequest(body io.ReadCloser) io.ReadCloser {
	if r == nil {
		return body
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wrap(body, r.clientRequest)
}

// WriteClientResponse must receive only bytes successfully written to the real
// client (p[:n] after Write), not bytes merely attempted or buffered internally.
func (r *Recorder) WriteClientResponse(p []byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.write(r.clientResponse, p)
}

// ClientWriteError marks a failed/short output write without storing its error.
func (r *Recorder) ClientWriteError() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.meta.Finished && r.clientResponse.meta.State != "file_error" {
		r.clientResponse.meta.State = "write_error"
	}
}

// Finish is idempotent and closes owned files even if body wrappers were replaced
// or never closed. Late reads/writes pass through but cannot change the capture.
func (r *Recorder) Finish(status int, contentType string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.meta.Finished {
		return
	}
	r.meta.Finished = true
	r.meta.Status = status
	r.meta.ContentType = mediaType(contentType)
	if r.clientResponse.meta.State == "pending" {
		r.clientResponse.meta.State = "complete"
		r.clientResponse.meta.Complete = true
	}
	r.meta.Complete = !r.metadataFailed
	for _, b := range r.bodies {
		if b.meta.State == "pending" {
			b.meta.State = "incomplete"
		}
		r.closeFile(b)
		r.meta.Complete = r.meta.Complete && b.meta.Complete
	}
	for _, a := range r.meta.Upstream {
		if a.TransportError {
			r.meta.Complete = false
		}
	}
	r.saveMeta()
}

type bodyReader struct {
	body     io.ReadCloser
	recorder *Recorder
	target   *bodyFile
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	r := b.recorder
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.meta.Finished {
		return n, err
	}
	r.write(b.target, p[:n])
	if b.target.meta.State == "pending" {
		switch err {
		case nil:
		case io.EOF:
			b.target.meta.State = "eof"
			b.target.meta.Complete = true
		default:
			b.target.meta.State = "read_error"
		}
	}
	return n, err
}
func (b *bodyReader) Close() error {
	err := b.body.Close()
	r := b.recorder
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.meta.Finished {
		if b.target.meta.State == "pending" {
			b.target.meta.State = "closed"
		}
		if err != nil && b.target.meta.State != "file_error" {
			b.target.meta.State = "close_error"
			b.target.meta.Complete = false
		}
		r.closeFile(b.target)
	}
	return err
}
