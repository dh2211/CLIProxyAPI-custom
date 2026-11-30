package openai

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// httpUpstreamQuotaFailoverFixture runs a downstream Responses websocket in
// front of two Codex credentials whose upstream transport is HTTP/SSE (no
// "websockets" attribute), mirroring a deployment where the client speaks
// websocket to the proxy and the proxy speaks HTTP to the upstream.
type httpUpstreamQuotaFailoverFixture struct {
	t         *testing.T
	modelName string
	authAID   string
	authBID   string
	manager   *coreauth.Manager
	conn      *websocket.Conn

	authAExhausted           atomic.Bool
	authAExhaustsAfterOutput atomic.Bool
	authBRejects             atomic.Bool
	authAFailsWithServerErr  atomic.Bool
	authAQuotaEvent          atomic.Bool
	authBEndsWithoutResponse atomic.Bool
	authBFailsAfterOutput    atomic.Bool
	authACalls               atomic.Int32
	authBCalls               atomic.Int32

	mu         sync.Mutex
	authBodies map[string][][]byte
	nextOutput func(key string, turn int32) string
}

const (
	httpUpstreamUsageLimitBody  = `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"team","resets_in_seconds":2168}}`
	httpUpstreamUsageLimitEvent = `{"type":"response.failed","response":{"id":"resp-a-partial","status":"failed","error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"team","resets_in_seconds":2168}}}`
	httpUpstreamRefusalBody     = `{"error":{"type":"invalid_request_error","message":"The encrypted content could not be verified."}}`
	httpUpstreamServerErrorBody = `{"error":{"type":"server_error","message":"upstream broke"}}`
	// httpUpstreamUsageLimitErrorEvent is a usage limit reported as an in-stream
	// error event of a 200 response instead of an HTTP 429.
	httpUpstreamUsageLimitErrorEvent = `{"type":"error","status":429,"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"team","resets_in_seconds":2168}}`
	httpUpstreamServerErrorEvent     = `{"type":"response.failed","response":{"id":"resp-b-partial","status":"failed","error":{"type":"server_error","message":"upstream broke after output"}}}`
)

// httpUpstreamQuotaFailoverOptions adjusts the fixture for one test.
type httpUpstreamQuotaFailoverOptions struct {
	pinnedQuotaFailover bool
	disableCooling      bool
	singleCredential    bool
	// compatModel registers the model as a compat model, which makes the proxy run
	// compaction_trigger turns locally.
	compatModel bool
	// requestRetry overrides the default request-retry of 1 when positive.
	requestRetry int
	wrapSelector func(coreauth.Selector) coreauth.Selector
}

func newHTTPUpstreamQuotaFailoverFixture(t *testing.T, pinnedQuotaFailover bool) *httpUpstreamQuotaFailoverFixture {
	t.Helper()
	return newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{pinnedQuotaFailover: pinnedQuotaFailover})
}

func newHTTPUpstreamQuotaFailoverFixtureWithOptions(t *testing.T, options httpUpstreamQuotaFailoverOptions) *httpUpstreamQuotaFailoverFixture {
	t.Helper()
	pinnedQuotaFailover := options.pinnedQuotaFailover
	gin.SetMode(gin.TestMode)

	f := &httpUpstreamQuotaFailoverFixture{t: t, authBodies: make(map[string][][]byte)}
	f.nextOutput = func(key string, turn int32) string {
		return fmt.Sprintf(`[{"id":"msg-%s-%d","type":"message","role":"assistant","content":[{"type":"output_text","text":"from-%s"}]}]`, key, turn, key)
	}

	writeJSON := func(w http.ResponseWriter, status int, body string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
	writeEvents := func(w http.ResponseWriter, events ...string) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, event := range events {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
		}
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(strings.TrimSpace(r.Header.Get("Authorization")), "Bearer key-")
		if key != "a" && key != "b" {
			t.Errorf("unexpected Authorization header: %q", r.Header.Get("Authorization"))
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.authBodies[key] = append(f.authBodies[key], body)
		f.mu.Unlock()

		var turn int32
		if key == "a" {
			turn = f.authACalls.Add(1)
			if f.authAExhaustsAfterOutput.Load() {
				writeEvents(w,
					`{"type":"response.created","response":{"id":"resp-a-partial","status":"in_progress","output":[]}}`,
					`{"type":"response.output_item.added","output_index":0,"item":{"id":"msg-a-partial","type":"message","status":"in_progress","role":"assistant","content":[]}}`,
					`{"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"msg-a-partial","delta":"partial-from-a"}`,
					httpUpstreamUsageLimitEvent,
				)
				return
			}
			if f.authAQuotaEvent.Load() {
				writeEvents(w, httpUpstreamUsageLimitErrorEvent)
				return
			}
			if f.authAExhausted.Load() {
				writeJSON(w, http.StatusTooManyRequests, httpUpstreamUsageLimitBody)
				return
			}
			if f.authAFailsWithServerErr.Load() {
				writeJSON(w, http.StatusInternalServerError, httpUpstreamServerErrorBody)
				return
			}
		} else {
			turn = f.authBCalls.Add(1)
			if f.authBRejects.Load() {
				writeJSON(w, http.StatusBadRequest, httpUpstreamRefusalBody)
				return
			}
			if f.authBEndsWithoutResponse.Load() {
				writeEvents(w)
				return
			}
			if f.authBFailsAfterOutput.Load() {
				writeEvents(w,
					`{"type":"response.created","response":{"id":"resp-b-partial","status":"in_progress","output":[]}}`,
					`{"type":"response.output_item.added","output_index":0,"item":{"id":"msg-b-partial","type":"message","status":"in_progress","role":"assistant","content":[]}}`,
					`{"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"msg-b-partial","delta":"partial-from-b"}`,
					httpUpstreamServerErrorEvent,
				)
				return
			}
		}
		respID := fmt.Sprintf("resp-%s-%d", key, turn)
		writeEvents(w,
			fmt.Sprintf(`{"type":"response.created","response":{"id":%q,"status":"in_progress","output":[]}}`, respID),
			fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"status":"completed","output":%s,"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`, respID, f.nextOutput(key, turn)),
		)
	}))
	t.Cleanup(upstream.Close)

	// Retry, cooldown and bootstrap settings match the deployment under study.
	cfg := &config.Config{
		DisableCooling:      options.disableCooling,
		RequestRetry:        max(options.requestRetry, 1),
		MaxRetryCredentials: 0,
		Codex:               config.CodexConfig{StreamBootstrapBuffering: true, PinnedQuotaFailover: pinnedQuotaFailover},
	}
	cfg.SDKConfig.CodexPinnedQuotaFailover = pinnedQuotaFailover
	var selector coreauth.Selector = coreauth.NewSessionAffinitySelector(&coreauth.RoundRobinSelector{})
	if options.wrapSelector != nil {
		selector = options.wrapSelector(selector)
	}
	manager := coreauth.NewManager(nil, selector, nil)
	manager.SetConfig(cfg)
	manager.SetRetryConfig(cfg.RequestRetry, 0, cfg.MaxRetryCredentials)
	manager.RegisterExecutor(runtimeexecutor.NewCodexAutoExecutor(cfg))
	f.manager = manager

	f.modelName = "codex-http-upstream-quota-" + strings.NewReplacer("/", "-", "=", "-").Replace(t.Name())
	f.authAID = "auth-a-" + f.modelName
	f.authBID = "auth-b-" + f.modelName
	if options.compatModel {
		for _, key := range []string{"key-a", "key-b"} {
			cfg.CodexKey = append(cfg.CodexKey, config.CodexKey{APIKey: key, BaseURL: upstream.URL, Models: []config.CodexModel{{Name: f.modelName, IsCompat: true}}})
		}
	}
	specs := []struct{ id, key, priority string }{
		{id: f.authAID, key: "key-a", priority: "2"},
		{id: f.authBID, key: "key-b", priority: "1"},
	}
	if options.singleCredential {
		specs = specs[:1]
	}
	for _, spec := range specs {
		if _, errRegister := manager.Register(context.Background(), &coreauth.Auth{
			ID:       spec.id,
			Provider: "codex",
			Status:   coreauth.StatusActive,
			Attributes: map[string]string{
				"api_key":  spec.key,
				"base_url": upstream.URL,
				"priority": spec.priority,
			},
		}); errRegister != nil {
			t.Fatal(errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(spec.id, "codex", []*registry.ModelInfo{{ID: f.modelName, IsCompat: options.compatModel}})
		id := spec.id
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	base := handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses", h.ResponsesWebsocket)
	downstream := httptest.NewServer(router)
	t.Cleanup(downstream.Close)

	headers := http.Header{}
	headers.Set("Session_id", "session-"+f.modelName)
	conn, resp, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(downstream.URL, "http")+"/v1/responses", headers)
	if resp != nil && resp.Body != nil {
		t.Cleanup(func() { _ = resp.Body.Close() })
	}
	if errDial != nil {
		t.Fatalf("dial downstream websocket: %v", errDial)
	}
	t.Cleanup(func() { _ = conn.Close() })
	f.conn = conn
	return f
}

func (f *httpUpstreamQuotaFailoverFixture) createRequest(messageID, previousResponseID string) string {
	previous := ""
	if previousResponseID != "" {
		previous = fmt.Sprintf(`"previous_response_id":%q,`, previousResponseID)
	}
	return fmt.Sprintf(`{"type":"response.create","model":%q,"prompt_cache_key":"cache-1",%s"input":[{"type":"message","id":"msg-%s","role":"user","content":%q}]}`, f.modelName, previous, messageID, messageID)
}

// turn sends one client frame and returns the terminal frame of that turn:
// response.completed, an error frame, or nil with the read error when the
// socket closed first.
func (f *httpUpstreamQuotaFailoverFixture) turn(request string) ([]byte, error) {
	f.t.Helper()
	if errWrite := f.conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
		f.t.Fatalf("write turn: %v", errWrite)
	}
	for {
		_ = f.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, frame, errRead := f.conn.ReadMessage()
		if errRead != nil {
			return nil, errRead
		}
		switch ojson.GetBytesNoCopy(frame, "type").String() {
		case "response.completed", "error":
			return frame, nil
		}
	}
}

func (f *httpUpstreamQuotaFailoverFixture) mustComplete(request string, wantResponseID string) {
	f.t.Helper()
	frame, errRead := f.turn(request)
	if errRead != nil {
		f.t.Fatalf("turn ended with a closed socket instead of %s: %v (authACalls=%d authBCalls=%d)", wantResponseID, errRead, f.authACalls.Load(), f.authBCalls.Load())
	}
	if ojson.GetBytesNoCopy(frame, "type").String() == "error" {
		f.t.Fatalf("turn surfaced an error frame instead of %s: %s (authACalls=%d authBCalls=%d)", wantResponseID, frame, f.authACalls.Load(), f.authBCalls.Load())
	}
	if got := ojson.GetBytesNoCopy(frame, "response.id").String(); got != wantResponseID {
		f.t.Fatalf("response.id = %q, want %q", got, wantResponseID)
	}
}

func (f *httpUpstreamQuotaFailoverFixture) mustSurfaceUsageLimit(request string) {
	f.t.Helper()
	frame, errRead := f.turn(request)
	if errRead != nil {
		f.t.Fatalf("turn ended with a closed socket instead of the usage limit error: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(frame, "type").String(); got != "error" {
		f.t.Fatalf("frame type = %q, want error: %s", got, frame)
	}
	if got := ojson.GetBytesNoCopy(frame, "status").Int(); got != http.StatusTooManyRequests {
		f.t.Fatalf("error status = %d, want 429: %s", got, frame)
	}
	if got := ojson.GetBytesNoCopy(frame, "error.type").String(); got != "usage_limit_reached" {
		f.t.Fatalf("error type = %q, want usage_limit_reached: %s", got, frame)
	}
	if got := ojson.GetBytesNoCopy(frame, "headers.Retry-After").String(); got != "2168" {
		f.t.Fatalf("Retry-After = %q, want 2168: %s", got, frame)
	}
}

// compactOnAuthA drives two turns on the first credential, the second of which
// completes with a compaction item, and returns the request for a third turn.
func (f *httpUpstreamQuotaFailoverFixture) compactOnAuthA() string {
	f.t.Helper()
	defaultOutput := f.nextOutput
	f.nextOutput = func(key string, turn int32) string {
		if key == "a" && turn == 2 {
			return `[{"id":"cmp-a-2","type":"compaction","encrypted_content":"opaque-a"}]`
		}
		return defaultOutput(key, turn)
	}
	f.mustComplete(f.createRequest("turn-1", ""), "resp-a-1")
	f.mustComplete(f.createRequest("turn-2", "resp-a-1"), "resp-a-2")
	return f.createRequest("turn-3", "resp-a-2")
}

func (f *httpUpstreamQuotaFailoverFixture) lastBody(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	bodies := f.authBodies[key]
	if len(bodies) == 0 {
		return ""
	}
	return string(bodies[len(bodies)-1])
}

// A young session whose bound credential hits its usage limit before any output
// continues on the other credential within the same turn, with or without the
// pinned failover option.
func TestResponsesWebsocketHTTPUpstreamQuotaFailsOverOnContinuationTurn(t *testing.T) {
	for _, pinnedQuotaFailover := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned-quota-failover=%t", pinnedQuotaFailover), func(t *testing.T) {
			f := newHTTPUpstreamQuotaFailoverFixture(t, pinnedQuotaFailover)
			f.mustComplete(f.createRequest("turn-1", ""), "resp-a-1")

			f.authAExhausted.Store(true)
			f.mustComplete(f.createRequest("turn-2", "resp-a-1"), "resp-b-1")

			body := f.lastBody("b")
			for _, want := range []string{"turn-1", "from-a", "turn-2"} {
				if !strings.Contains(body, want) {
					t.Fatalf("request replayed on the second credential is missing %q: %s", want, body)
				}
			}
			if strings.Contains(body, "previous_response_id") {
				t.Fatalf("request replayed on the second credential still references the first credential's response: %s", body)
			}
		})
	}
}

// Without the option, a session that observed a compaction stays pinned to its
// credential and surfaces that credential's usage limit.
func TestResponsesWebsocketHTTPUpstreamQuotaAfterCompactionSurfacesErrorByDefault(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, false)
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.mustSurfaceUsageLimit(turn3)
	if got := f.authBCalls.Load(); got != 0 {
		t.Fatalf("second credential calls = %d, want 0", got)
	}
}

// With the option, a session that observed a compaction leaves its credential
// when that credential runs out before any output, and stays on the new one.
func TestResponsesWebsocketHTTPUpstreamQuotaFailsOverAfterCompaction(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.mustComplete(turn3, "resp-b-1")
	if got := f.authACalls.Load(); got != 3 {
		t.Fatalf("first credential calls = %d, want 3", got)
	}
	body := f.lastBody("b")
	for _, want := range []string{"cmp-a-2", "turn-3"} {
		if !strings.Contains(body, want) {
			t.Fatalf("request replayed on the second credential is missing %q: %s", want, body)
		}
	}

	f.mustComplete(f.createRequest("turn-4", "resp-b-1"), "resp-b-2")
	if got := f.authACalls.Load(); got != 3 {
		t.Fatalf("first credential was called again after the failover: calls = %d, want 3", got)
	}
}

// When the other credential refuses the replayed turn, the client receives the
// pinned credential's usage limit, not the refusal.
func TestResponsesWebsocketHTTPUpstreamQuotaSurfacesOriginalErrorWhenFailoverIsRefused(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.authBRejects.Store(true)
	f.mustSurfaceUsageLimit(turn3)
	if got := f.authBCalls.Load(); got != 1 {
		t.Fatalf("second credential calls = %d, want exactly 1", got)
	}
}

// Once output from the pinned credential reached the client, the turn is never
// replayed on another credential.
func TestResponsesWebsocketHTTPUpstreamQuotaDoesNotFailOverAfterOutput(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAExhaustsAfterOutput.Store(true)
	if errWrite := f.conn.WriteMessage(websocket.TextMessage, []byte(turn3)); errWrite != nil {
		t.Fatalf("write turn: %v", errWrite)
	}
	sawPartialOutput := false
	for {
		_ = f.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, frame, errRead := f.conn.ReadMessage()
		if errRead != nil {
			break
		}
		if strings.Contains(string(frame), "partial-from-a") {
			sawPartialOutput = true
		}
		if strings.Contains(string(frame), "from-b") {
			t.Fatalf("turn was replayed on the second credential after output was delivered: %s", frame)
		}
	}
	if !sawPartialOutput {
		t.Fatal("the pinned credential's partial output never reached the client")
	}
	if got := f.authBCalls.Load(); got != 0 {
		t.Fatalf("second credential calls = %d, want 0", got)
	}
}
