package debugdump

import (
	"fmt"
	"io"
)

// Attempt owns the two capture files for a visible RoundTrip. Start attempts
// only at the transport boundary; creating a replay reader is not an attempt.
type Attempt struct {
	recorder *Recorder
	meta     *AttemptMetadata
	request  *bodyFile
	response *bodyFile
}

// BeginAttempt records logical routing labels, never an upstream URL. It is
// safe after Finish, in which case it returns nil and opens no more files.
func (r *Recorder) BeginAttempt(provider, model, endpoint string) *Attempt {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.meta.Finished {
		return nil
	}
	meta := &AttemptMetadata{Provider: provider, Model: model, Endpoint: logicalEndpoint(endpoint)}
	r.meta.Upstream = append(r.meta.Upstream, meta)
	prefix := fmt.Sprintf("upstream-%02d-", len(r.meta.Upstream))
	a := &Attempt{recorder: r, meta: meta}
	a.request = r.openBody(prefix+"request.body", &meta.Request)
	a.response = r.openBody(prefix+"response.body", &meta.Response)
	r.saveMeta()
	return a
}

// CaptureRequest consumes and closes ONLY an independent replay reader of the
// already serialized payload. Never pass the live outbound request body here.
// A nil reader means unavailable, not an empty body; use http.NoBody for empty.
func (a *Attempt) CaptureRequest(replay io.ReadCloser) {
	if a == nil {
		if replay != nil {
			_ = replay.Close()
		}
		return
	}
	if replay == nil {
		a.RequestUnavailable()
		return
	}
	r := a.recorder
	r.mu.Lock()
	if r.meta.Finished {
		r.mu.Unlock()
		_ = replay.Close()
		return
	}
	body := r.wrap(replay, a.request)
	r.mu.Unlock()
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}

// RequestUnavailable marks a non-replayable body without consuming it.
func (a *Attempt) RequestUnavailable() {
	if a == nil {
		return
	}
	r := a.recorder
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.meta.Finished && a.request.meta.State == "pending" {
		a.request.meta.State = "unavailable"
		dumpError("request_unavailable")
	}
}

// WrapResponse observes bytes before downstream parsing and obeys the existing
// consumer's read limits and Close calls. No extra reads or draining occur.
func (a *Attempt) WrapResponse(body io.ReadCloser, status int, contentType string) io.ReadCloser {
	if a == nil {
		return body
	}
	r := a.recorder
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.meta.Finished {
		return body
	}
	a.meta.Status = status
	a.meta.ContentType = mediaType(contentType)
	return r.wrap(body, a.response)
}

// TransportError records only a fixed state; it deliberately accepts no error.
func (a *Attempt) TransportError() {
	if a == nil {
		return
	}
	r := a.recorder
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.meta.Finished {
		a.meta.TransportError = true
		if a.response.meta.State == "pending" {
			a.response.meta.State = "transport_error"
		}
	}
}
