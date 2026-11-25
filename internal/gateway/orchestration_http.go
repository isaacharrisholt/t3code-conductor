package gateway

import (
	"errors"
	"net/http"

	"github.com/isaacharrisholt/t3code-conductor/internal/rpc"
)

// T3 Code's clients load the sidebar and a thread's history over HTTP before, or instead of,
// the socket (`EnvironmentHttpApi`'s orchestration and projects groups). The answers are the
// same snapshots the socket streams send.

func (s *Server) shellSnapshotHTTP(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "orchestration:read"); !ok {
		return
	}
	s.hub.mu.Lock()
	snapshot := s.hub.shellSnapshotLocked()
	s.hub.mu.Unlock()
	// Never `resumable`: the gateway keeps no history of the shell to resume from.
	writeJSON(w, http.StatusOK, snapshot)
}

// threadSnapshotHTTP answers the full, bounded and history routes. The gateway always holds a
// thread's whole transcript, so a bounded snapshot is the full one and history has no more pages.
func (s *Server) threadSnapshotHTTP(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := s.requirePermission(w, r, "orchestration:read"); !ok {
			return
		}
		id := r.PathValue("threadId")
		if err := s.hub.loadTranscript(r.Context(), id); err != nil {
			var failure *rpc.Failure
			if errors.As(err, &failure) {
				threadNotFoundHTTP(w)
				return
			}
			httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", err.Error())
			return
		}
		s.hub.mu.Lock()
		th, ok := s.hub.visibleThreadLocked(id)
		var body map[string]any
		if ok {
			switch kind {
			case "history":
				body = map[string]any{"snapshotSequence": s.hub.seq, "items": []any{}, "nextCursor": nil, "hasMoreHistory": false}
			default:
				body = map[string]any{"snapshotSequence": s.hub.seq, "projection": th.Projection(th.Workspace.ProjectID)}
				if kind == "bounded" {
					body["historyCursor"], body["hasMoreHistory"], body["latestLocalTurnOrdinal"] = nil, false, nil
				}
			}
		}
		s.hub.mu.Unlock()
		if !ok {
			threadNotFoundHTTP(w)
			return
		}
		writeJSON(w, http.StatusOK, body)
	}
}

func (s *Server) projectsSnapshotHTTP(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "orchestration:read"); !ok {
		return
	}
	s.hub.mu.Lock()
	snapshot := s.hub.shellSnapshotLocked()
	s.hub.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"projects": snapshot.Projects, "updatedAt": s.hub.nowString()})
}

func threadNotFoundHTTP(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]string{
		"_tag": "EnvironmentResourceNotFoundError", "code": "not_found", "reason": "thread_not_found", "traceId": randomToken(8),
	})
}
