package openai

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// pinnedCooldownSelector rejects a pick restricted to one credential while
// armed, by default with a model cooldown. It stands in for a credential that
// another session put into cooldown after the turn checked it and before the
// conductor selected it, so the attempt fails before any credential is reported
// as selected.
type pinnedCooldownSelector struct {
	inner     coreauth.Selector
	authID    string
	rejectErr error
	armed     atomic.Bool
	rejects   atomic.Int32
}

func (s *pinnedCooldownSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*coreauth.Auth) (*coreauth.Auth, error) {
	if s.armed.Load() && len(auths) == 1 && auths[0] != nil && auths[0].ID == s.authID {
		s.rejects.Add(1)
		if s.rejectErr != nil {
			return nil, s.rejectErr
		}
		return nil, &coreauth.Error{Code: "model_cooldown", Message: "All credentials for model are cooling down", HTTPStatus: http.StatusTooManyRequests}
	}
	return s.inner.Pick(ctx, provider, model, opts, auths)
}

// A pinned credential that enters a cooldown after the turn checked it fails the
// attempt before the conductor selects any credential. The turn still continues
// on the other credential.
func TestResponsesWebsocketHTTPUpstreamQuotaFailsOverWhenPinnedCredentialCoolsBeforeSelection(t *testing.T) {
	selector := &pinnedCooldownSelector{}
	f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{
		pinnedQuotaFailover: true,
		wrapSelector: func(inner coreauth.Selector) coreauth.Selector {
			selector.inner = inner
			return selector
		},
	})
	selector.authID = f.authAID
	turn3 := f.compactOnAuthA()

	selector.armed.Store(true)
	f.mustComplete(turn3, "resp-b-1")
	if selector.rejects.Load() == 0 {
		t.Fatal("the pinned pick was never rejected, so the test did not exercise a failure before selection")
	}
	if got := f.authACalls.Load(); got != 2 {
		t.Fatalf("first credential calls = %d, want 2", got)
	}
}

// With a single credential there is nothing to fail over to, so the client
// receives the usage limit as it would without the option.
func TestResponsesWebsocketHTTPUpstreamQuotaSurfacesErrorWithoutAlternativeCredential(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{pinnedQuotaFailover: true, singleCredential: true})
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.mustSurfaceUsageLimit(turn3)
}

// An error from the pinned credential that is not a quota error is not a reason
// to leave that credential.
func TestResponsesWebsocketHTTPUpstreamQuotaDoesNotFailOverOnOtherErrors(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAFailsWithServerErr.Store(true)
	frame, _ := f.turn(turn3)
	if frame != nil && ojson.GetBytesNoCopy(frame, "type").String() != "error" {
		t.Fatalf("turn completed although the pinned credential failed: %s", frame)
	}
	if got := f.authBCalls.Load(); got != 0 {
		t.Fatalf("second credential calls = %d, want 0", got)
	}
}

// With cooldowns disabled the exhausted credential stays selectable, so only the
// failover's own exclusion keeps the replay from trying it again. The pinned
// attempt itself tries it twice because request-retry is 1.
func TestResponsesWebsocketHTTPUpstreamQuotaFailoverExcludesPinnedCredential(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{pinnedQuotaFailover: true, disableCooling: true})
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	callsBefore := f.authACalls.Load()
	f.mustComplete(turn3, "resp-b-1")
	if got := f.authACalls.Load() - callsBefore; got != 2 {
		t.Fatalf("first credential calls during the turn = %d, want 2 (the pinned attempt and its retry)", got)
	}
}

// When the replay's stream ends without a response, the client receives the
// pinned credential's usage limit rather than a bare disconnect.
func TestResponsesWebsocketHTTPUpstreamQuotaSurfacesOriginalErrorWhenReplayEndsWithoutResponse(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.authBEndsWithoutResponse.Store(true)
	f.mustSurfaceUsageLimit(turn3)
	if got := f.authBCalls.Load(); got == 0 {
		t.Fatal("the turn was never replayed on the second credential")
	}
}

// A usage limit reported as an in-stream error event reaches the client as that
// event when the replay is refused.
func TestResponsesWebsocketHTTPUpstreamQuotaSurfacesOriginalErrorEvent(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAQuotaEvent.Store(true)
	f.authBRejects.Store(true)
	frame, errRead := f.turn(turn3)
	if errRead != nil {
		t.Fatalf("turn ended with a closed socket instead of the usage limit event: %v", errRead)
	}
	if got := f.authBCalls.Load(); got != 1 {
		t.Fatalf("second credential calls = %d, want exactly 1", got)
	}
	if got := ojson.GetBytesNoCopy(frame, "error.type").String(); got != "usage_limit_reached" {
		t.Fatalf("error type = %q, want usage_limit_reached: %s", got, frame)
	}
	if got := ojson.GetBytesNoCopy(frame, "error.resets_in_seconds").Int(); got != 2168 {
		t.Fatalf("error.resets_in_seconds = %d, want 2168: %s", got, frame)
	}
}

// Once the replay delivered output, its own failure reaches the client; the
// pinned credential's usage limit no longer describes the turn.
func TestResponsesWebsocketHTTPUpstreamQuotaSurfacesReplayErrorAfterReplayOutput(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	turn3 := f.compactOnAuthA()

	f.authAExhausted.Store(true)
	f.authBFailsAfterOutput.Store(true)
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
		if strings.Contains(string(frame), "partial-from-b") {
			sawPartialOutput = true
		}
		if strings.Contains(string(frame), "usage_limit_reached") {
			t.Fatalf("the pinned credential's usage limit was sent after the replay delivered output: %s", frame)
		}
	}
	if !sawPartialOutput {
		t.Fatal("the replay's partial output never reached the client")
	}
}

// A turn that answers a pending tool call is replayed with the same input it
// sent to the pinned credential, so the second tool-call repair pass is a no-op.
func TestResponsesWebsocketHTTPUpstreamQuotaReplaysToolCallTurnUnchanged(t *testing.T) {
	f := newHTTPUpstreamQuotaFailoverFixture(t, true)
	defaultOutput := f.nextOutput
	f.nextOutput = func(key string, turn int32) string {
		if key == "a" && turn == 2 {
			return `[{"id":"cmp-a-2","type":"compaction","encrypted_content":"opaque-a"},{"id":"fc-a-2","type":"function_call","call_id":"call-1","name":"shell","arguments":"{}"}]`
		}
		return defaultOutput(key, turn)
	}
	f.mustComplete(f.createRequest("turn-1", ""), "resp-a-1")
	f.mustComplete(f.createRequest("turn-2", "resp-a-1"), "resp-a-2")

	f.authAExhausted.Store(true)
	turn3 := fmt.Sprintf(`{"type":"response.create","model":%q,"prompt_cache_key":"cache-1","previous_response_id":"resp-a-2","input":[{"type":"function_call_output","call_id":"call-1","output":"ok"}]}`, f.modelName)
	f.mustComplete(turn3, "resp-b-1")

	bodyA := f.lastBody("a")
	bodyB := f.lastBody("b")
	if got, want := ojson.GetBytesNoCopy([]byte(bodyB), "input").Raw, ojson.GetBytesNoCopy([]byte(bodyA), "input").Raw; got != want {
		t.Fatalf("replayed input differs from the input sent to the pinned credential:\nA: %s\nB: %s", want, got)
	}
	if got := strings.Count(bodyB, `"call_id":"call-1"`); got != 2 {
		t.Fatalf("replayed body holds %d items for call-1, want the call and its output: %s", got, bodyB)
	}
}

// A 429 that is not a quota or cooldown error, such as a concurrency limit,
// says nothing about the pinned credential's quota, so the turn keeps its pin.
func TestResponsesWebsocketHTTPUpstreamQuotaKeepsPinOnConcurrencyLimit(t *testing.T) {
	selector := &pinnedCooldownSelector{rejectErr: &coreauth.Error{
		Code:       "credential_concurrency_exceeded",
		Message:    "too many concurrent requests for this credential",
		Retryable:  true,
		HTTPStatus: http.StatusTooManyRequests,
	}}
	f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{
		pinnedQuotaFailover: true,
		wrapSelector: func(inner coreauth.Selector) coreauth.Selector {
			selector.inner = inner
			return selector
		},
	})
	selector.authID = f.authAID
	turn3 := f.compactOnAuthA()

	selector.armed.Store(true)
	frame, _ := f.turn(turn3)
	if frame != nil && ojson.GetBytesNoCopy(frame, "type").String() != "error" {
		t.Fatalf("turn completed although the pinned credential was busy: %s", frame)
	}
	if got := f.authBCalls.Load(); got != 0 {
		t.Fatalf("second credential calls = %d, want 0", got)
	}
}

// With Codex scheduler continuity the scheduler decides whether a pre-output
// quota error may be retried. A scheduler that disables the retry ends the turn
// with the pinned credential's usage limit.
func TestResponsesWebsocketHTTPUpstreamQuotaRespectsContinuityScheduler(t *testing.T) {
	for _, tc := range []struct {
		decision     pluginapi.SchedulerContinuityDecision
		requestRetry int
		wantFailover bool
	}{
		{decision: pluginapi.SchedulerContinuityDisabled, requestRetry: 3, wantFailover: false},
		{decision: pluginapi.SchedulerContinuityReady, requestRetry: 3, wantFailover: true},
	} {
		t.Run(string(tc.decision), func(t *testing.T) {
			f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{pinnedQuotaFailover: true, requestRetry: tc.requestRetry})
			turn3 := f.compactOnAuthA()
			var polls atomic.Int32
			f.manager.SetPluginScheduler(&sseContinuityScheduler{
				continuityFn: func(context.Context, pluginapi.SchedulerContinuityRequest) (pluginapi.SchedulerContinuityResponse, bool, error) {
					polls.Add(1)
					return pluginapi.SchedulerContinuityResponse{Decision: tc.decision}, true, nil
				},
			})

			f.authAExhausted.Store(true)
			if tc.wantFailover {
				f.mustComplete(turn3, "resp-b-1")
			} else {
				f.mustSurfaceUsageLimit(turn3)
				if got := f.authBCalls.Load(); got != 0 {
					t.Fatalf("second credential calls = %d, want 0", got)
				}
			}
			if polls.Load() == 0 {
				t.Fatal("the continuity scheduler was never consulted")
			}
		})
	}
}

// A turn pinned by a preceding local compaction turn fails over the same way as
// a turn pinned by an upstream compaction item.
func TestResponsesWebsocketHTTPUpstreamQuotaFailsOverAfterLocalCompaction(t *testing.T) {
	for _, pinnedQuotaFailover := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned-quota-failover=%t", pinnedQuotaFailover), func(t *testing.T) {
			testHTTPUpstreamQuotaAfterLocalCompaction(t, pinnedQuotaFailover)
		})
	}
}

func testHTTPUpstreamQuotaAfterLocalCompaction(t *testing.T, pinnedQuotaFailover bool) {
	f := newHTTPUpstreamQuotaFailoverFixtureWithOptions(t, httpUpstreamQuotaFailoverOptions{pinnedQuotaFailover: pinnedQuotaFailover, compatModel: true})
	compact := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"before compaction"}]},{"type":"compaction_trigger"}]}`, f.modelName)
	frame, errRead := f.turn(compact)
	if errRead != nil || ojson.GetBytesNoCopy(frame, "type").String() != "response.completed" {
		t.Fatalf("local compaction turn did not complete: frame=%s err=%v", frame, errRead)
	}
	compactedID := ojson.GetBytesNoCopy(frame, "response.id").String()
	if !strings.HasPrefix(compactedID, "resp_ag_compact_") {
		t.Fatalf("compaction turn was not handled locally: %s", frame)
	}
	if f.authACalls.Load() == 0 || f.authBCalls.Load() != 0 {
		t.Fatalf("local compaction ran on the wrong credential: authACalls=%d authBCalls=%d", f.authACalls.Load(), f.authBCalls.Load())
	}

	f.authAExhausted.Store(true)
	next := f.createRequest("after-compaction", compactedID)
	if !pinnedQuotaFailover {
		f.mustSurfaceUsageLimit(next)
		return
	}
	f.mustComplete(next, "resp-b-1")
}
