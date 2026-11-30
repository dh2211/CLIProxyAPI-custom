package openai

import (
	"context"
	"errors"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	log "github.com/sirupsen/logrus"
)

// responsesWebsocketPinnedQuotaFailover tracks, for one downstream turn, the
// single attempt to leave the credential the turn was pinned to.
//
// A turn that is not a native upstream websocket passthrough already carries its
// full transcript, so another credential can serve it. Such a turn is still pinned
// to one credential after a compaction, which leaves the conductor no candidate to
// fail over to when that credential reports a quota error. This state lets the
// handler release the pin once, before any output reached the client.
type responsesWebsocketPinnedQuotaFailover struct {
	// original is the quota error of the pinned credential. Non-nil means the
	// failover attempt has been spent for this turn.
	original *interfaces.ErrorMessage
	// surfaceOriginal reports that the failover attempt also failed before any
	// output, so the client must receive the pinned credential's quota error.
	surfaceOriginal bool
	sessionID       string
	pinnedAuthID    string
}

// responsesWebsocketPinnedQuotaAttempt describes the attempt whose error the
// handler is about to forward.
type responsesWebsocketPinnedQuotaAttempt struct {
	sessionID   string
	modelName   string
	requestJSON []byte
	// pinnedAuthID is the credential the turn was pinned to, empty when unpinned.
	pinnedAuthID string
	// attemptedAuthID is the credential the conductor reported as selected.
	attemptedAuthID string
	// selectedAuthObserved is false when the attempt failed before the conductor
	// selected any credential, for example because the pinned credential entered
	// a cooldown after the turn checked it.
	selectedAuthObserved bool
	downstreamCommitted  bool
}

// withholdReplayError reports whether an error of the replay on another
// credential must be withheld so the handler can answer with the pinned
// credential's quota error instead. It must run before any other error handling,
// because the replay can fail in ways that never reach decide.
func (s *responsesWebsocketPinnedQuotaFailover) withholdReplayError(errMsg *interfaces.ErrorMessage, downstreamCommitted bool) bool {
	if s == nil || s.original == nil || errMsg == nil || downstreamCommitted {
		return false
	}
	s.surfaceOriginal = true
	// The replay's error text is already in the request log; keep this line short.
	log.Infof(
		"responses websocket: pinned quota failover replay failed id=%s status=%d; returning the quota error of auth=%s",
		s.sessionID,
		responsesWebsocketErrorStatus(errMsg),
		s.pinnedAuthID,
	)
	return true
}

// decide reports whether errMsg must be withheld from the client and whether the
// turn must be replayed on another credential. The first quota error of the
// pinned credential starts the replay when an alternative credential exists.
func (s *responsesWebsocketPinnedQuotaFailover) decide(
	ctx context.Context,
	h *OpenAIResponsesAPIHandler,
	errMsg *interfaces.ErrorMessage,
	attempt responsesWebsocketPinnedQuotaAttempt,
) (suppress bool, failover bool) {
	if s == nil || s.original != nil || errMsg == nil || errMsg.Error == nil || attempt.downstreamCommitted {
		return false, false
	}
	if h == nil || h.AuthManager == nil {
		return false, false
	}
	if cfg := h.CurrentConfig(); cfg == nil || !cfg.CodexPinnedQuotaFailover {
		return false, false
	}
	pinnedAuthID := strings.TrimSpace(attempt.pinnedAuthID)
	attemptedAuthID := strings.TrimSpace(attempt.attemptedAuthID)
	if !attempt.selectedAuthObserved {
		// The conductor was restricted to the pinned credential, so a failure before
		// any selection can only come from that credential.
		attemptedAuthID = pinnedAuthID
	}
	if pinnedAuthID == "" || attemptedAuthID != pinnedAuthID {
		return false, false
	}
	// Only a quota or cooldown error says the pinned credential cannot serve the
	// turn now. Other 429s, such as a concurrency limit, pass and keep the pin.
	if !isResponsesWebsocketQuotaOrCooldownError(errMsg.Error) {
		return false, false
	}
	status := responsesWebsocketErrorStatus(errMsg)
	proceed, gateErr := h.AuthManager.EvaluatePreOutputStreamFailoverQuotaGate(ctx, attempt.modelName, pinnedAuthID, errMsg.Error)
	if !proceed {
		if gateErr != nil {
			errMsg.Error = gateErr
		}
		return false, false
	}
	if !h.responsesWebsocketHasAlternativeReplayTarget(ctx, attempt.modelName, attempt.requestJSON, pinnedAuthID) {
		return false, false
	}
	original := *errMsg
	s.original = &original
	s.sessionID = attempt.sessionID
	s.pinnedAuthID = pinnedAuthID
	log.Infof("responses websocket: pinned quota failover id=%s auth=%s status=%d; replaying the turn on another credential", attempt.sessionID, pinnedAuthID, status)
	return true, true
}

// failedAuthID returns the pinned credential the replay must exclude.
func (s *responsesWebsocketPinnedQuotaFailover) failedAuthID() string {
	if s == nil || s.original == nil {
		return ""
	}
	return s.pinnedAuthID
}

// writeOriginal answers the turn with the pinned credential's quota error after
// the replay on another credential failed before any output. That error carries
// the reset time the client needs; the replay's own error does not. An error
// that arrived as an upstream event is forwarded as that event.
func (s *responsesWebsocketPinnedQuotaFailover) writeOriginal(
	c *gin.Context,
	writer *responsesWebsocketWriter,
	wsTimelineLog websocketTimelineAppender,
) error {
	markAPIResponseTimestamp(c)
	var upstreamPayload []byte
	var payloadErr *responsesWebsocketPayloadError
	if errors.As(s.original.Error, &payloadErr) && payloadErr != nil {
		upstreamPayload = payloadErr.payload
	}
	errorPayload, wrote, errTerminate := writeResponsesWebsocketTerminalError(writer, wsTimelineLog, s.original, upstreamPayload)
	if wrote {
		log.Infof(
			"responses websocket: downstream_out id=%s type=%d event=%s payload=%s",
			s.sessionID,
			websocket.TextMessage,
			websocketPayloadEventType(errorPayload),
			websocketPayloadPreview(errorPayload),
		)
	}
	return errTerminate
}
