package openai

import (
	"context"
	"net/http"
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
}

// decide reports whether errMsg must be withheld from the client and whether the
// turn must be replayed on another credential.
//
// The first quota error of the pinned credential starts the replay when an
// alternative credential exists. An error of that replay is withheld as well, so
// the caller can answer with the original quota error instead of an error that
// only describes the alternative credential.
func (s *responsesWebsocketPinnedQuotaFailover) decide(
	ctx context.Context,
	h *OpenAIResponsesAPIHandler,
	errMsg *interfaces.ErrorMessage,
	modelName string,
	requestJSON []byte,
	pinnedAuthID string,
	attemptedAuthID string,
	downstreamCommitted bool,
) (suppress bool, failover bool) {
	if s == nil || errMsg == nil || errMsg.Error == nil || downstreamCommitted {
		return false, false
	}
	if s.original != nil {
		s.surfaceOriginal = true
		return true, false
	}
	if h == nil || h.AuthManager == nil {
		return false, false
	}
	if cfg := h.CurrentConfig(); cfg == nil || !cfg.CodexPinnedQuotaFailover {
		return false, false
	}
	pinnedAuthID = strings.TrimSpace(pinnedAuthID)
	if pinnedAuthID == "" || strings.TrimSpace(attemptedAuthID) != pinnedAuthID {
		return false, false
	}
	if responsesWebsocketErrorStatus(errMsg) != http.StatusTooManyRequests && !isResponsesWebsocketQuotaOrCooldownError(errMsg.Error) {
		return false, false
	}
	proceed, gateErr := h.AuthManager.EvaluatePreOutputStreamFailoverQuotaGate(ctx, modelName, attemptedAuthID, errMsg.Error)
	if !proceed {
		if gateErr != nil {
			errMsg.Error = gateErr
		}
		return false, false
	}
	if !h.responsesWebsocketHasAlternativeReplayTarget(ctx, modelName, requestJSON, attemptedAuthID) {
		return false, false
	}
	original := *errMsg
	s.original = &original
	return true, true
}

// writeOriginal answers the turn with the pinned credential's quota error after
// the replay on another credential failed before any output. That error carries
// the reset time the client needs; the replay's own error does not.
func (s *responsesWebsocketPinnedQuotaFailover) writeOriginal(
	c *gin.Context,
	writer *responsesWebsocketWriter,
	wsTimelineLog websocketTimelineAppender,
	sessionID string,
) error {
	markAPIResponseTimestamp(c)
	errorPayload, wrote, errTerminate := writeResponsesWebsocketTerminalError(writer, wsTimelineLog, s.original, nil)
	if wrote {
		log.Infof(
			"responses websocket: downstream_out id=%s type=%d event=%s payload=%s",
			sessionID,
			websocket.TextMessage,
			websocketPayloadEventType(errorPayload),
			websocketPayloadPreview(errorPayload),
		)
	}
	return errTerminate
}
