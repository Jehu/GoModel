package presidio

import (
	"encoding/json"
	"sort"

	"github.com/enterpilot/gomodel/internal/plugins/jsonargs"
)

// argStrings decodes tool-call arguments into their string values; see
// [jsonargs.Strings].
func argStrings(args json.RawMessage) (any, []string, bool) {
	return jsonargs.Strings(args)
}

// withArgStrings puts the string values back; see [jsonargs.WithStrings].
func withArgStrings(v any, values []string) (json.RawMessage, error) {
	return jsonargs.WithStrings(v, values)
}

// reserveArgs reserves the placeholder-shaped text of tool-call arguments:
// every decoded string, object keys included, or the raw text when the
// arguments are not JSON. It covers what analysis does not read: keys,
// scalar arguments, and the arguments of roles left out of analysis.
// Decoding matters because JSON may escape "<" as "\u003c".
func reserveArgs(m *mapping, args json.RawMessage) {
	var v any
	if json.Unmarshal(args, &v) != nil {
		m.reserve(string(args))
		return
	}
	reserveTree(m, v)
}

func reserveTree(m *mapping, v any) {
	switch t := v.(type) {
	case string:
		m.reserve(t)
	case []any:
		for _, item := range t {
			reserveTree(m, item)
		}
	case map[string]any:
		for key, item := range t {
			m.reserve(key)
			reserveTree(m, item)
		}
	}
}

// argKeys returns the object keys of decoded tool-call arguments in
// document order. Keys are neither analyzed nor rewritten; they are only
// read, to count a placeholder in one for unmapped.
func argKeys(args json.RawMessage) []string {
	v, _, ok := argStrings(args)
	if !ok {
		return nil
	}
	return collectKeys(v, nil)
}

func collectKeys(v any, out []string) []string {
	switch t := v.(type) {
	case []any:
		for _, item := range t {
			out = collectKeys(item, out)
		}
	case map[string]any:
		keys := make([]string, 0, len(t))
		for key := range t {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			out = append(out, key)
			out = collectKeys(t[key], out)
		}
	}
	return out
}
