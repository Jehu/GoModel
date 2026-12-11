package server

import (
	"context"
	"net/http"

	"github.com/labstack/echo/v5"

	"github.com/enterpilot/gomodel/config"
	"github.com/enterpilot/gomodel/internal/core"
	"github.com/enterpilot/gomodel/internal/debugdump"
)

type debugDumpKey struct{}

// The outer HTTP handler owns this state until Echo has completed recovery,
// the central error handler and deferred cost writes. Authentication merely
// marks its existing success branches; no credential is checked a second time.
type debugDumpState struct {
	authenticated bool
	recorder      *debugdump.Recorder
}

func markDebugDumpAuthenticated(c *echo.Context) {
	if state, _ := c.Request().Context().Value(debugDumpKey{}).(*debugDumpState); state != nil {
		state.authenticated = true
	}
}

// This middleware runs after decompression, before any body capture/rewriter.
// Installing a reader does not consume any bytes beyond existing ingress reads.
func debugDumpIngress(dir string) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			state, _ := req.Context().Value(debugDumpKey{}).(*debugDumpState)
			if state == nil || !state.authenticated || req.Method != http.MethodPost ||
				c.Path() != "/v1/chat/completions" || core.GetRequestOrigin(req.Context()) != core.RequestOriginExternal {
				return next(c)
			}
			state.recorder = debugdump.New(dir, core.GetRequestID(req.Context()), "/v1/chat/completions")
			if state.recorder != nil {
				req.Body = state.recorder.WrapClientRequest(req.Body)
				c.SetRequest(req.WithContext(debugdump.WithRecorder(req.Context(), state.recorder)))
			}
			return next(c)
		}
	}
}

func debugDumpHTTPHandler(next http.Handler, basePath string) http.Handler {
	endpoint := config.JoinBasePath(basePath, "/v1/chat/completions")
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost || req.URL.Path != endpoint {
			next.ServeHTTP(w, req)
			return
		}
		state := &debugDumpState{}
		out := &debugDumpWriter{ResponseWriter: w, state: state}
		defer func() {
			if req.Context().Err() != nil {
				state.recorder.ClientWriteError()
			}
			status := out.status
			if status == 0 {
				status = http.StatusOK
			}
			state.recorder.Finish(status, w.Header().Get("Content-Type"))
		}()
		next.ServeHTTP(out, req.WithContext(context.WithValue(req.Context(), debugDumpKey{}, state)))
	})
}

// Unwrap lets ResponseController reach the original connection's deadlines and
// flush implementation. Copy only successful writes, below all Echo buffers.
type debugDumpWriter struct {
	http.ResponseWriter
	state  *debugDumpState
	status int
}

func (w *debugDumpWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *debugDumpWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	if w.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		w.status = status
	}
}

func (w *debugDumpWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.state.recorder.WriteClientResponse(p[:n])
	if err != nil || n != len(p) {
		w.state.recorder.ClientWriteError()
	}
	return n, err
}

func (w *debugDumpWriter) FlushError() error {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil {
		w.state.recorder.ClientWriteError()
	}
	return err
}

func (w *debugDumpWriter) Flush() { _ = w.FlushError() }

// Preserve StartConfig's existing HTTP/timeouts hook. The listener path adds
// quiescing afterwards, as before; Echo still owns its logger and error handler.
func (s *Server) beforeServe(configure func(*http.Server) error) func(*http.Server) error {
	return func(server *http.Server) error {
		if err := configure(server); err != nil {
			return err
		}
		server.Handler = s.httpHandler
		return nil
	}
}
