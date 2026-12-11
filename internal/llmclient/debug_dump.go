package llmclient

import (
	"context"
	"net/http"

	"github.com/enterpilot/gomodel/internal/core"
	"github.com/enterpilot/gomodel/internal/debugdump"
)

// debugDumpHTTPClient preserves the original pointer on the disabled/internal
// path. Otherwise only the client value is copied: the delegated transport keeps
// its existing pools, TLS/proxy configuration and per-attempt timeout handling.
func (c *Client) debugDumpHTTPClient(ctx context.Context, req Request) *http.Client {
	recorder := debugdump.FromContext(ctx)
	if recorder == nil || core.GetRequestOrigin(ctx) != core.RequestOriginExternal {
		return c.httpClient
	}
	client := *c.httpClient
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	model := req.Model
	if model == "" {
		model = extractModel(req.Body)
	}
	client.Transport = &debugDumpTransport{next: transport, recorder: recorder, provider: c.config.ProviderName, model: model, endpoint: req.Endpoint}
	return &client
}

type debugDumpTransport struct {
	next                      http.RoundTripper
	recorder                  *debugdump.Recorder
	provider, model, endpoint string
}

func (t *debugDumpTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if core.GetRequestOrigin(req.Context()) != core.RequestOriginExternal {
		return t.next.RoundTrip(req)
	}
	attempt := t.recorder.BeginAttempt(t.provider, t.model, t.endpoint)
	// GetBody is the independent reader installed by net/http for the existing
	// serialized bytes. Do not wrap/replace GetBody, read req.Body, reserialize a
	// model object, or create attempts from redirect replay preparation.
	if attempt != nil {
		switch {
		case req.Body == nil || req.Body == http.NoBody:
			attempt.CaptureRequest(http.NoBody)
		case req.GetBody != nil:
			replay, err := req.GetBody()
			if err != nil {
				if replay != nil {
					_ = replay.Close()
				}
				attempt.RequestUnavailable()
			} else {
				attempt.CaptureRequest(replay)
			}
		default:
			attempt.RequestUnavailable()
		}
	}
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		attempt.TransportError()
	}
	if resp != nil {
		resp.Body = attempt.WrapResponse(resp.Body, resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	return resp, err
}

// Preserve http.Client.CloseIdleConnections delegation without owning a pool.
func (t *debugDumpTransport) CloseIdleConnections() {
	if closer, ok := t.next.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
