package server

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/enterpilot/gomodel/internal/core"
	"github.com/enterpilot/gomodel/internal/debugdump"
	"github.com/enterpilot/gomodel/internal/echotest"
	"github.com/enterpilot/gomodel/internal/guardrails"
	"github.com/enterpilot/gomodel/internal/llmclient"
	"github.com/enterpilot/gomodel/internal/providers"
	"github.com/enterpilot/gomodel/internal/providers/openai"
	"github.com/enterpilot/gomodel/internal/providers/providertest"
	"github.com/enterpilot/gomodel/pluginapi"
)

func dumpRouter(upstreamURL string) *upstreamRouter {
	opts := providertest.Options(llmclient.Hooks{})
	opts.Resilience.Retry.MaxRetries = 0
	return &upstreamRouter{adapters: map[string]core.Provider{
		"openai": openai.New(providers.ProviderConfig{APIKey: "synthetic-provider-key", BaseURL: upstreamURL}, opts),
	}}
}

func readDumpBody(t *testing.T, dir, name string) []byte {
	t.Helper()
	p, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	return p
}

func onlyDump(t *testing.T, dir string) (string, debugdump.Metadata) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	path := filepath.Join(dir, entries[0].Name())
	var meta debugdump.Metadata
	require.NoError(t, json.Unmarshal(readDumpBody(t, path, "meta.json"), &meta))
	return path, meta
}

// The full HTTP chain must preserve the evidence a real Presidio response
// guardrail rejects, without weakening its response to the client.
func TestDebugDumpPreservesPIIBlock(t *testing.T) {
	analyzer := personAnalyzer(t, "Ann Lee")
	cfg, err := json.Marshal(map[string]any{"analyzer_url": analyzer, "action": "block", "block_status": 451})
	require.NoError(t, err)
	chains := newGuardrailChains(t, nil, []guardrails.StepReference{{Ref: "pii", Phase: pluginapi.KindResponse, Step: 1}}, nil,
		guardrails.Definition{Name: "pii", Type: "presidio", Config: cfg})
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "json", true: "sse"}[stream], func(t *testing.T) {
			raw := `{"id":"c1","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"Ann Lee"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
			upstream, capture := providertest.JSONServer(t, http.StatusOK, raw)
			if stream {
				raw = "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Ann Lee\",\"reasoning_content\":\"synthetic reasoning\"},\"finish_reason\":\"stop\"}],\"unknown\":\"preserve me\"}\n\ndata: [DONE]\n\n"
				upstream, capture = providertest.SSEServer(t, raw)
			}
			body := `{"model":"openai/gpt-4o","messages":[{"role":"user","content":"hello"}]}`
			if stream {
				body = `{"model":"openai/gpt-4o","stream":true,"messages":[{"role":"user","content":"hello"}]}`
			}
			resolver := staticChainsResolver{chains: chains}
			var baseline []byte
			for _, enabled := range []bool{false, true} {
				dir := t.TempDir()
				serverCfg := &Config{MasterKey: "synthetic-master-key", PluginChainsResolver: resolver,
					TranslatedRequestPatcher: guardrails.NewWorkflowRequestPatcher(resolver)}
				if enabled {
					serverCfg.DebugDumpDir = dir
				}
				srv := New(dumpRouter(upstream.URL), serverCfg)
				c, rec := echotest.Post(t, "/v1/chat/completions", body, echotest.WithHeader("Authorization", "Bearer synthetic-master-key"))
				srv.ServeHTTP(rec, c.Request())
				assert.NotContains(t, rec.Body.String(), "Ann Lee")
				assert.Contains(t, rec.Body.String(), "presidio")
				if !stream {
					assert.Equal(t, 451, rec.Code)
				}
				if !enabled {
					baseline = append([]byte(nil), rec.Body.Bytes()...)
					continue
				}
				// The guardrail generates a wall-clock 'created' value for its
				// terminal chunk. Compare separate runs without that timestamp.
				created := regexp.MustCompile(`"created":\d+`)
				assert.Equal(t, created.ReplaceAll(baseline, nil), created.ReplaceAll(rec.Body.Bytes(), nil), "recording must not change the rejection")
				path, meta := onlyDump(t, dir)
				assert.Equal(t, []byte(body), readDumpBody(t, path, "client-request.body"))
				assert.Equal(t, capture.Last(t).Body, readDumpBody(t, path, "upstream-01-request.body"))
				assert.Equal(t, []byte(raw), readDumpBody(t, path, "upstream-01-response.body"))
				assert.Equal(t, rec.Body.Bytes(), readDumpBody(t, path, "client-response.body"))
				assert.True(t, meta.Finished)
				assert.Equal(t, rec.Code, meta.Status)
				require.Len(t, meta.Upstream, 1)
				assert.Equal(t, "openai", meta.Upstream[0].Provider)
			}
		})
	}
}
