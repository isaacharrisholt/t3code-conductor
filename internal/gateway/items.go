package gateway

import (
	"encoding/json"
	"strings"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
	"github.com/isaacharrisholt/t3code-conductor/internal/transcript"
)

// addEntry adds one transcript entry as a turn item, and as a message when it is prose.
func addEntry(p *t3.ThreadProjection, threadID string, rid *string, ordinal int, e transcript.Entry, runActive bool) {
	item := t3.TurnItem{
		ID: "item:" + e.ID, ThreadID: threadID, RunID: rid, Ordinal: ordinal,
		Status: "completed", StartedAt: t3.Ptr(e.At), CompletedAt: t3.Ptr(e.At), UpdatedAt: e.At,
	}
	switch e.Kind {
	case transcript.Assistant:
		item.Type = "assistant_message"
		item.MessageID = "msg:" + e.ID
		item.Text = t3.Ptr(e.Text)
		item.Streaming = t3.Ptr(false)
		p.Messages = append(p.Messages, t3.Message{
			CreatedBy: "agent", CreationSource: "provider", ID: item.MessageID, ThreadID: threadID,
			RunID: rid, Role: "assistant", Text: e.Text, Attachments: []any{}, CreatedAt: e.At, UpdatedAt: e.At,
		})
	case transcript.Reasoning:
		item.Type = "reasoning"
		item.Text = t3.Ptr(e.Text)
		item.Streaming = t3.Ptr(false)
	case transcript.Error:
		item.Type = "error"
		item.Status = "failed"
		item.Failure = &t3.Failure{Class: "provider_error", Message: e.Text}
	case transcript.Tool:
		toolItem(&item, e, runActive)
	default:
		return
	}
	p.TurnItems = append(p.TurnItems, item)
}

func toolItem(item *t3.TurnItem, e transcript.Entry, runActive bool) {
	switch {
	case e.Done && e.Failed:
		item.Status = "failed"
	case e.Done:
		item.Status = "completed"
	case runActive:
		item.Status = "running"
		item.CompletedAt = nil
	default:
		// The turn ended without the tool reporting back.
		item.Status = "interrupted"
	}
	if e.Done && e.CompletedAt != "" {
		item.CompletedAt = t3.Ptr(e.CompletedAt)
		item.UpdatedAt = e.CompletedAt
	}
	input, _ := e.Input.(map[string]any)
	if command, ok := input["command"].(string); ok && e.Name == "Bash" {
		item.Type = "command_execution"
		item.Input = command
		if e.Output != "" {
			item.Output = e.Output
		}
		return
	}
	if file := editedFile(e.Name, input); file != "" {
		item.Type = "file_change"
		item.FileName = file
		return
	}
	item.Type = "dynamic_tool"
	item.ToolName = e.Name
	item.Input = e.Input
	if e.Input == nil {
		item.Input = map[string]any{}
	}
	if e.Output != "" {
		item.Output = e.Output
	}
}

// editedFile is the file a Claude edit tool or a Codex file change wrote.
func editedFile(tool string, input map[string]any) string {
	switch tool {
	case "Edit", "Write", "MultiEdit", "NotebookEdit":
		if path, ok := input["file_path"].(string); ok {
			return path
		}
		if path, ok := input["notebook_path"].(string); ok {
			return path
		}
		changes, _ := input["changes"].([]any)
		for _, change := range changes {
			if c, ok := change.(map[string]any); ok {
				if path, ok := c["path"].(string); ok {
					return path
				}
			}
		}
	}
	return ""
}

// Shell is the thread's sidebar row.
func (th *Thread) Shell(projectID string) t3.ThreadShell {
	p := th.Projection(projectID)
	row := t3.ThreadShell{
		AppThread:       p.Thread,
		Status:          "idle",
		SettledOverride: p.Thread.SettledOverride,
		SettledAt:       p.Thread.SettledAt,
		ItemCount:       len(p.TurnItems),
		// Every item is visible; nothing is hidden or inherited.
		VisibleItemCount:       len(p.VisibleTurnItems),
		PendingBackgroundTasks: p.ProviderThreads[0].PendingBackgroundTasks,
	}
	if n := len(p.Runs); n > 0 {
		latest := p.Runs[n-1]
		row.LatestRunID = t3.Ptr(latest.ID)
		row.Status = latest.Status
		if isActiveRun(latest.Status) {
			row.ActiveRunID = t3.Ptr(latest.ID)
		}
		for i := n - 1; i >= 0; i-- {
			row.LatestUserMessageAt = t3.Ptr(p.Runs[i].RequestedAt)
			break
		}
	}
	if th.Status == "error" && th.StatusError != "" {
		row.LastError = t3.Ptr(th.StatusError)
	}
	if n := len(p.Messages); n > 0 {
		m := p.Messages[n-1]
		row.LatestVisibleMessage = &t3.VisibleMessage{ID: m.ID, Role: m.Role, Text: truncate(m.Text, 280), UpdatedAt: m.UpdatedAt}
	}
	return row
}

func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8Start(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

func utf8Start(b byte) bool { return b&0xC0 != 0x80 }

// projectOf is a Conductor project as a T3 project. Its repository identity matches the one
// T3 derives for a local checkout of the same remote, so clients group the two together.
func projectOf(p conductor.Project, createdAt string) t3.Project {
	project := t3.Project{
		ID:            p.ID,
		Title:         p.Name,
		WorkspaceRoot: projectRoot(p.ID),
		DefaultModelSelection: &t3.ModelSelection{
			InstanceID: agentForModel(defaultModel).InstanceID,
			Model:      defaultModel,
		},
		DefaultThreadEnvMode: "worktree",
		Scripts:              []any{},
		CreatedAt:            createdAt,
		UpdatedAt:            createdAt,
	}
	if key := repositoryKey(p.GitRemote); key != "" {
		identity := &t3.RepositoryIdentity{
			CanonicalKey: key,
			Locator:      t3.RepositoryLocator{Source: "git-remote", RemoteName: "origin", RemoteURL: p.GitRemote},
		}
		if _, path, ok := strings.Cut(key, "/"); ok {
			identity.DisplayName = path
			if owner, name, ok := strings.Cut(path, "/"); ok {
				identity.Owner = owner
				identity.Name = name
			}
		}
		project.RepositoryIdentity = identity
	}
	return project
}

// Most capabilities are off: Conductor runs the agent, and the gateway only sees its transcript.
var providerCapabilities = json.RawMessage(`{
	"sessions": {"supportsMultipleProviderThreadsPerSession": false, "supportsModelSwitchInSession": false, "supportsProviderSwitchingViaHandoff": false, "supportsRuntimeModeSwitchInSession": false, "pendingRequestsSurviveRestart": false},
	"threads": {"canCreateEmptyThread": false, "canReadThreadSnapshot": true, "canRollbackThread": false, "canForkThread": false, "canForkFromTurn": false, "canForkFromSubagentThread": false, "exposesNativeThreadId": true},
	"turns": {"exposesNativeTurnId": false, "emitsTurnStarted": true, "emitsTurnCompleted": true, "supportsInterrupt": true, "supportsActiveSteering": false, "supportsSteeringByInterruptRestart": false, "supportsQueuedMessages": false, "terminalStatusQuality": "weak"},
	"streaming": {"streamsAssistantText": false, "streamsReasoning": false, "streamsToolOutput": false, "streamsPlanText": false, "emitsMessageCompleted": true},
	"tools": {"exposesToolItemIds": true, "emitsToolStarted": true, "emitsToolCompleted": true, "emitsToolOutput": true, "supportsMcpTools": true, "supportsDynamicToolCallbacks": false},
	"approvals": {"supportsCommandApproval": false, "supportsFileReadApproval": false, "supportsFileChangeApproval": false, "supportsApplyPatchApproval": false, "approvalsHaveNativeRequestIds": false, "approvalCallbacksAreLiveOnly": false, "approvalsCanOriginateFromSubagents": false},
	"planning": {"emitsPlanUpdated": false, "emitsTodoList": false, "emitsProposedPlan": false, "supportsStructuredQuestions": false, "planDeltasHaveItemIds": false},
	"subagents": {"supportsSubagents": false, "exposesSubagentThreadIds": false, "emitsSubagentLifecycle": false, "canWaitForSubagents": false, "canCloseSubagents": false, "canForkSubagentThread": false},
	"context": {"acceptsSystemContext": false, "acceptsDeveloperContext": false, "acceptsSyntheticUserContext": false, "canGenerateSummaries": false, "canConsumeHandoffSummaries": false, "supportsDeltaHandoff": false, "supportsFullThreadHandoff": false, "maxRecommendedHandoffChars": null},
	"checkpointing": {"appCanCheckpointFilesystem": false, "supportsNestedCheckpointScopes": false, "providerCanRollbackConversation": false, "providerRollbackReturnsSnapshot": false, "providerCanReadConversationSnapshot": false},
	"identity": {"nativeThreadIds": "strong", "nativeTurnIds": "none", "nativeItemIds": "weak", "nativeRequestIds": "none"}
}`)
