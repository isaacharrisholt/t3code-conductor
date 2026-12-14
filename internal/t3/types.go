// Package t3 holds the parts of T3 Code's wire contracts the gateway sends, written from the
// JSON Schemas in contracts/ (dumped from upstream's Effect schemas at the pinned tag).
//
// Required fields have no `omitempty`; a nullable one is a pointer. The conformance test
// validates real gateway output against the schemas, so a field this file gets wrong fails
// there rather than in a client.
package t3

import "encoding/json"

const OrchestrationProtocolVersion = 2

type Platform struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
}

type Descriptor struct {
	EnvironmentID                string          `json:"environmentId"`
	Label                        string          `json:"label"`
	Platform                     Platform        `json:"platform"`
	ServerVersion                string          `json:"serverVersion"`
	OrchestrationProtocolVersion int             `json:"orchestrationProtocolVersion"`
	Capabilities                 map[string]bool `json:"capabilities"`
}

type AuthDescriptor struct {
	Policy            string   `json:"policy"`
	BootstrapMethods  []string `json:"bootstrapMethods"`
	SessionMethods    []string `json:"sessionMethods"`
	SessionCookieName string   `json:"sessionCookieName"`
}

type AuthSession struct {
	Authenticated bool           `json:"authenticated"`
	Auth          AuthDescriptor `json:"auth"`
	// Legacy subset of the grant; Permissions is the whole of it.
	Scopes        []string `json:"scopes,omitempty"`
	Permissions   []string `json:"permissions,omitempty"`
	SessionMethod string   `json:"sessionMethod,omitempty"`
	SessionID     string   `json:"sessionId,omitempty"`
	ExpiresAt     string   `json:"expiresAt,omitempty"`
}

type AccessToken struct {
	AccessToken     string  `json:"access_token"`
	IssuedTokenType string  `json:"issued_token_type"`
	TokenType       string  `json:"token_type"`
	ExpiresIn       float64 `json:"expires_in"`
	Scope           string  `json:"scope"`
}

type WebSocketTicket struct {
	Ticket    string `json:"ticket"`
	ExpiresAt string `json:"expiresAt"`
}

type ServerConfig struct {
	Environment           Descriptor     `json:"environment"`
	Auth                  AuthDescriptor `json:"auth"`
	Cwd                   string         `json:"cwd"`
	KeybindingsConfigPath string         `json:"keybindingsConfigPath"`
	Keybindings           []any          `json:"keybindings"`
	Issues                []any          `json:"issues"`
	Providers             []Provider     `json:"providers"`
	AvailableEditors      []string       `json:"availableEditors"`
	Observability         Observability  `json:"observability"`
	Settings              map[string]any `json:"settings"`
	ServerTime            string         `json:"serverTime,omitempty"`
}

type Observability struct {
	LogsDirectoryPath   string `json:"logsDirectoryPath"`
	LocalTracingEnabled bool   `json:"localTracingEnabled"`
	OtlpTracesEnabled   bool   `json:"otlpTracesEnabled"`
	OtlpMetricsEnabled  bool   `json:"otlpMetricsEnabled"`
}

type Provider struct {
	InstanceID  string       `json:"instanceId"`
	Driver      string       `json:"driver"`
	DisplayName string       `json:"displayName,omitempty"`
	Enabled     bool         `json:"enabled"`
	Installed   bool         `json:"installed"`
	Version     *string      `json:"version"`
	Status      string       `json:"status"`
	Auth        ProviderAuth `json:"auth"`
	CheckedAt   string       `json:"checkedAt"`
	Message     string       `json:"message,omitempty"`
	Models      []Model      `json:"models"`
	// Runtime modes the provider honours; T3 hides the others.
	SupportedRuntimeModes []string `json:"supportedRuntimeModes,omitempty"`
}

type ProviderAuth struct {
	Status string `json:"status"`
	Label  string `json:"label,omitempty"`
}

type Model struct {
	Slug         string            `json:"slug"`
	Name         string            `json:"name"`
	IsCustom     bool              `json:"isCustom"`
	IsDefault    bool              `json:"isDefault,omitempty"`
	IsLegacy     bool              `json:"isLegacy,omitempty"`
	Capabilities ModelCapabilities `json:"capabilities"`
}

type ModelCapabilities struct {
	OptionDescriptors []OptionDescriptor `json:"optionDescriptors"`
}

type OptionDescriptor struct {
	ID      string         `json:"id"`
	Label   string         `json:"label"`
	Type    string         `json:"type"` // select | boolean
	Options []SelectOption `json:"options,omitempty"`
	Role    string         `json:"role,omitempty"`
}

type SelectOption struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	IsDefault bool   `json:"isDefault,omitempty"`
}

type ModelSelection struct {
	InstanceID string            `json:"instanceId"`
	Model      string            `json:"model"`
	Options    []OptionSelection `json:"options,omitempty"`
}

type OptionSelection struct {
	ID    string          `json:"id"`
	Value json.RawMessage `json:"value"`
}

type RepositoryIdentity struct {
	CanonicalKey string            `json:"canonicalKey"`
	Locator      RepositoryLocator `json:"locator"`
	DisplayName  string            `json:"displayName,omitempty"`
	Owner        string            `json:"owner,omitempty"`
	Name         string            `json:"name,omitempty"`
}

type RepositoryLocator struct {
	Source     string `json:"source"` // git-remote
	RemoteName string `json:"remoteName"`
	RemoteURL  string `json:"remoteUrl"`
}

type Project struct {
	ID                    string              `json:"id"`
	Title                 string              `json:"title"`
	WorkspaceRoot         string              `json:"workspaceRoot"`
	RepositoryIdentity    *RepositoryIdentity `json:"repositoryIdentity,omitempty"`
	DefaultModelSelection *ModelSelection     `json:"defaultModelSelection"`
	DefaultThreadEnvMode  string              `json:"defaultThreadEnvMode,omitempty"`
	Scripts               []any               `json:"scripts"`
	CreatedAt             string              `json:"createdAt"`
	UpdatedAt             string              `json:"updatedAt"`
	// Always null: a removed Conductor project leaves the list. The project list requires it.
	DeletedAt *string `json:"deletedAt"`
}

type Lineage struct {
	ParentThreadID       *string `json:"parentThreadId"`
	RelationshipToParent *string `json:"relationshipToParent"`
	RootThreadID         string  `json:"rootThreadId"`
}

// AppThread is the thread record inside a thread projection.
type AppThread struct {
	CreatedBy              string         `json:"createdBy"`
	CreationSource         string         `json:"creationSource"`
	ID                     string         `json:"id"`
	ProjectID              string         `json:"projectId"`
	Title                  string         `json:"title"`
	ProviderInstanceID     string         `json:"providerInstanceId"`
	ModelSelection         ModelSelection `json:"modelSelection"`
	RuntimeMode            string         `json:"runtimeMode"`
	InteractionMode        string         `json:"interactionMode"`
	Branch                 *string        `json:"branch"`
	WorktreePath           *string        `json:"worktreePath"`
	ActiveProviderThreadID *string        `json:"activeProviderThreadId"`
	Lineage                Lineage        `json:"lineage"`
	ForkedFrom             any            `json:"forkedFrom"`
	CreatedAt              string         `json:"createdAt"`
	UpdatedAt              string         `json:"updatedAt"`
	ArchivedAt             *string        `json:"archivedAt"`
	SettledOverride        *string        `json:"settledOverride,omitempty"`
	SettledAt              *string        `json:"settledAt,omitempty"`
	// Always sent, null before the first visit: clients read a missing field as a server that
	// does not track visits, keep their own, and never send the gateway one.
	LastVisitedAt *string `json:"lastVisitedAt"`
	PinnedAt      *string `json:"pinnedAt,omitempty"`
	PinOrderKey   *string `json:"pinOrderKey,omitempty"`
	DeletedAt     *string `json:"deletedAt"`
}

type VisibleMessage struct {
	ID        string `json:"id"`
	Role      string `json:"role"`
	Text      string `json:"text"`
	UpdatedAt string `json:"updatedAt"`
}

// ThreadShell is a thread's row in the sidebar.
type ThreadShell struct {
	AppThread
	LatestRunID               *string         `json:"latestRunId"`
	ActiveRunID               *string         `json:"activeRunId"`
	Status                    string          `json:"status"`
	LastError                 *string         `json:"lastError,omitempty"`
	PendingRuntimeRequest     *PendingRequest `json:"pendingRuntimeRequest"`
	LatestVisibleMessage      *VisibleMessage `json:"latestVisibleMessage"`
	LatestUserMessageAt       *string         `json:"latestUserMessageAt"`
	HasActionableProposedPlan bool            `json:"hasActionableProposedPlan"`
	ItemCount                 int             `json:"itemCount"`
	VisibleItemCount          int             `json:"visibleItemCount"`
	// Required on the shell row, though optional on the projection's thread.
	SettledOverride        *string          `json:"settledOverride"`
	SettledAt              *string          `json:"settledAt"`
	PendingBackgroundTasks []BackgroundTask `json:"pendingBackgroundTasks,omitempty"`
}

// BackgroundTask is work an agent left running. One the agent waits on is "awaited", and T3
// shows its thread waiting.
type BackgroundTask struct {
	TaskID      string  `json:"taskId"`
	Kind        string  `json:"kind"` // command | monitor | subagent | background_task
	Description *string `json:"description,omitempty"`
	Awaited     *bool   `json:"awaited,omitempty"`
}

type ShellSnapshot struct {
	SchemaVersion    int           `json:"schemaVersion"`
	SnapshotSequence int           `json:"snapshotSequence"`
	Projects         []Project     `json:"projects"`
	Threads          []ThreadShell `json:"threads"`
	ArchivedThreads  []ThreadShell `json:"archivedThreads"`
}

type Run struct {
	ID                 string         `json:"id"`
	ThreadID           string         `json:"threadId"`
	Ordinal            int            `json:"ordinal"`
	ProviderInstanceID string         `json:"providerInstanceId"`
	ModelSelection     ModelSelection `json:"modelSelection"`
	ProviderThreadID   *string        `json:"providerThreadId"`
	UserMessageID      string         `json:"userMessageId"`
	RootNodeID         *string        `json:"rootNodeId"`
	ActiveAttemptID    *string        `json:"activeAttemptId"`
	Status             string         `json:"status"`
	QueueHeld          bool           `json:"queueHeld,omitempty"`
	RequestedAt        string         `json:"requestedAt"`
	StartedAt          *string        `json:"startedAt"`
	CompletedAt        *string        `json:"completedAt"`
	CheckpointID       *string        `json:"checkpointId"`
	ContextHandoffID   *string        `json:"contextHandoffId"`
}

type Node struct {
	ID                string  `json:"id"`
	ThreadID          string  `json:"threadId"`
	RunID             *string `json:"runId"`
	ParentNodeID      *string `json:"parentNodeId"`
	RootNodeID        string  `json:"rootNodeId"`
	Kind              string  `json:"kind"`
	Status            string  `json:"status"`
	CountsForRun      bool    `json:"countsForRun"`
	ProviderThreadID  *string `json:"providerThreadId"`
	ProviderTurnID    *string `json:"providerTurnId"`
	NativeItemRef     any     `json:"nativeItemRef"`
	RuntimeRequestID  *string `json:"runtimeRequestId"`
	CheckpointScopeID *string `json:"checkpointScopeId"`
	StartedAt         *string `json:"startedAt"`
	CompletedAt       *string `json:"completedAt"`
}

type ProviderSession struct {
	ID                 string          `json:"id"`
	Driver             string          `json:"driver"`
	ProviderInstanceID string          `json:"providerInstanceId"`
	Status             string          `json:"status"`
	Cwd                string          `json:"cwd"`
	Model              *string         `json:"model"`
	Capabilities       json.RawMessage `json:"capabilities"`
	CreatedAt          string          `json:"createdAt"`
	UpdatedAt          string          `json:"updatedAt"`
	LastError          *string         `json:"lastError"`
}

type NativeRef struct {
	Driver   string `json:"driver"`
	NativeID string `json:"nativeId"`
	Strength string `json:"strength"`
}

type ProviderThread struct {
	ID                        string           `json:"id"`
	Driver                    string           `json:"driver"`
	ProviderInstanceID        string           `json:"providerInstanceId"`
	ProviderSessionID         *string          `json:"providerSessionId"`
	AppThreadID               *string          `json:"appThreadId"`
	OwnerNodeID               *string          `json:"ownerNodeId"`
	NativeThreadRef           *NativeRef       `json:"nativeThreadRef"`
	NativeConversationHeadRef any              `json:"nativeConversationHeadRef"`
	Status                    string           `json:"status"`
	FirstRunOrdinal           *int             `json:"firstRunOrdinal"`
	LastRunOrdinal            *int             `json:"lastRunOrdinal"`
	HandoffIDs                []string         `json:"handoffIds"`
	ForkedFrom                any              `json:"forkedFrom"`
	CreatedAt                 string           `json:"createdAt"`
	UpdatedAt                 string           `json:"updatedAt"`
	PendingBackgroundTasks    []BackgroundTask `json:"pendingBackgroundTasks,omitempty"`
}

type Message struct {
	CreatedBy      string  `json:"createdBy"`
	CreationSource string  `json:"creationSource"`
	ID             string  `json:"id"`
	ThreadID       string  `json:"threadId"`
	RunID          *string `json:"runId"`
	NodeID         *string `json:"nodeId"`
	Role           string  `json:"role"`
	Text           string  `json:"text"`
	Attachments    []any   `json:"attachments"`
	Streaming      bool    `json:"streaming"`
	CreatedAt      string  `json:"createdAt"`
	UpdatedAt      string  `json:"updatedAt"`
}

// TurnItem is one row of a thread's timeline. Fields after the base set belong to one or more
// item types; each is omitted when unset, so the schema sees only the ones its type declares.
type TurnItem struct {
	ID               string  `json:"id"`
	ThreadID         string  `json:"threadId"`
	RunID            *string `json:"runId"`
	NodeID           *string `json:"nodeId"`
	ProviderThreadID *string `json:"providerThreadId"`
	ProviderTurnID   *string `json:"providerTurnId"`
	NativeItemRef    any     `json:"nativeItemRef"`
	ParentItemID     *string `json:"parentItemId"`
	Ordinal          int     `json:"ordinal"`
	Status           string  `json:"status"`
	Title            *string `json:"title"`
	StartedAt        *string `json:"startedAt"`
	CompletedAt      *string `json:"completedAt"`
	UpdatedAt        string  `json:"updatedAt"`
	Type             string  `json:"type"`

	// user_message
	CreatedBy      string `json:"createdBy,omitempty"`
	CreationSource string `json:"creationSource,omitempty"`
	InputIntent    string `json:"inputIntent,omitempty"`
	Attachments    *[]any `json:"attachments,omitempty"`

	// user_message, assistant_message
	MessageID string `json:"messageId,omitempty"`
	// user_message, assistant_message, reasoning. Pointers, because an empty text is still sent.
	Text      *string `json:"text,omitempty"`
	Streaming *bool   `json:"streaming,omitempty"`

	// command_execution: the command. dynamic_tool: the tool's arguments.
	Input any `json:"input,omitempty"`
	// command_execution: text. dynamic_tool: any JSON.
	Output   any    `json:"output,omitempty"`
	ToolName string `json:"toolName,omitempty"`
	// file_change
	FileName string `json:"fileName,omitempty"`

	// user_input_request
	RequestID      string          `json:"requestId,omitempty"`
	Questions      []Question      `json:"questions,omitempty"`
	QuestionAnswer *QuestionAnswer `json:"questionAnswer,omitempty"`

	// error
	Failure *Failure `json:"failure,omitempty"`
}

// Question is one question an agent asks the user.
type Question struct {
	ID          string           `json:"id"`
	Header      string           `json:"header"`
	Question    string           `json:"question"`
	Options     []QuestionOption `json:"options"`
	MultiSelect bool             `json:"multiSelect"`
}

type QuestionOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

// QuestionAnswer is how the user answered a user_input_request, by question id.
type QuestionAnswer struct {
	RequestID               string            `json:"requestId"`
	QuestionTextByID        map[string]string `json:"questionTextById"`
	Answers                 map[string]string `json:"answers"`
	AttachmentsByQuestionID map[string][]any  `json:"attachmentsByQuestionId"`
}

// PendingRequest is the shell row's summary of what the thread waits on.
type PendingRequest struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	CreatedAt string `json:"createdAt"`
	Blocking  bool   `json:"blocking"`
}

type Failure struct {
	Class     string  `json:"class"`
	Message   string  `json:"message"`
	Code      *string `json:"code"`
	Retryable *bool   `json:"retryable"`
}

type ProjectedTurnItem struct {
	Position       int      `json:"position"`
	Visibility     string   `json:"visibility"`
	SourceThreadID string   `json:"sourceThreadId"`
	SourceItemID   string   `json:"sourceItemId"`
	Item           TurnItem `json:"item"`
}

type ThreadProjection struct {
	Thread           AppThread           `json:"thread"`
	Runs             []Run               `json:"runs"`
	Attempts         []any               `json:"attempts"`
	Nodes            []Node              `json:"nodes"`
	Subagents        []any               `json:"subagents"`
	ProviderSessions []ProviderSession   `json:"providerSessions"`
	ProviderThreads  []ProviderThread    `json:"providerThreads"`
	ProviderTurns    []any               `json:"providerTurns"`
	RuntimeRequests  []any               `json:"runtimeRequests"`
	Messages         []Message           `json:"messages"`
	Plans            []any               `json:"plans"`
	TurnItems        []TurnItem          `json:"turnItems"`
	CheckpointScopes []any               `json:"checkpointScopes"`
	Checkpoints      []any               `json:"checkpoints"`
	ContextHandoffs  []any               `json:"contextHandoffs"`
	ContextTransfers []any               `json:"contextTransfers"`
	VisibleTurnItems []ProjectedTurnItem `json:"visibleTurnItems"`
	UpdatedAt        string              `json:"updatedAt"`
}

// DomainEvent is one whole-entity upsert on a thread stream.
type DomainEvent struct {
	ID         string `json:"id"`
	ThreadID   string `json:"threadId"`
	OccurredAt string `json:"occurredAt"`
	Type       string `json:"type"`
	Payload    any    `json:"payload"`
}

// EnvironmentError is the typed failure most orchestration methods declare.
type TaggedError struct {
	Tag     string `json:"_tag"`
	Message string `json:"message"`
}

func Ptr[T any](v T) *T { return &v }
