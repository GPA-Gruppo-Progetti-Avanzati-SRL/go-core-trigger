package trigger

import (
	"encoding/json"
	"net/http"
	"testing"

	coreapi "github.com/GPA-Gruppo-Progetti-Avanzati-SRL/go-core-api"
	"github.com/danielgtaylor/huma/v2/humatest"
	"github.com/danielgtaylor/huma/v2/mcp"
)

// mcpCall esegue un metodo JSON-RPC su /mcp e ritorna il result.
func mcpCall(t *testing.T, api humatest.TestAPI, method string, params any, args ...any) map[string]any {
	t.Helper()
	body := map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
	resp := api.Post("/mcp", append(args, body)...)
	if resp.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", method, resp.Code, resp.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(resp.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out["result"].(map[string]any)
}

func mcpTools(t *testing.T, tools bool) humatest.TestAPI {
	_, api := humatest.New(t)
	wrapped, _ := mcp.Attach(api, mcp.Options{})
	tr := newTestTrigger(&storeFake{}, &feederFake{}, nil)
	tr.tools = tools
	Register(&coreapi.Router{Api: wrapped}, tr)
	return api
}

// Senza WithTools le rotte non sono tool, anche con MCP acceso.
func TestMCP_SenzaWithToolsNessunTool(t *testing.T) {
	api := mcpTools(t, false)
	if tools := mcpCall(t, api, "tools/list", map[string]any{})["tools"].([]any); len(tools) != 0 {
		t.Fatalf("attesi zero tool, ottenuti %v", tools)
	}
}

// Con WithTools le quattro rotte sono tool, e il token arriva dall'Authorization della richiesta MCP.
func TestMCP_WithToolsEsponeLeRotteColToken(t *testing.T) {
	api := mcpTools(t, true)

	var names []string
	for _, tl := range mcpCall(t, api, "tools/list", map[string]any{})["tools"].([]any) {
		names = append(names, tl.(map[string]any)["name"].(string))
	}
	want := map[string]bool{"TriggerStart": true, "TriggerStartObject": true, "TriggerGetRun": true, "TriggerList": true}
	if len(names) != len(want) {
		t.Fatalf("tool: %v", names)
	}
	for _, n := range names {
		if !want[n] {
			t.Fatalf("tool inatteso %q in %v", n, names)
		}
	}

	call := map[string]any{"name": "TriggerList", "arguments": map[string]any{}}
	if res := mcpCall(t, api, "tools/call", call); res["isError"] != true {
		t.Fatalf("senza token: atteso isError, ottenuto %v", res)
	}
	if res := mcpCall(t, api, "tools/call", call, "Authorization: "+bearer); res["isError"] == true {
		t.Fatalf("col token: %v", res)
	}
}
