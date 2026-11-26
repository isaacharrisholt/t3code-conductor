// Package conductor is a client for the parts of Conductor's public API
// (https://api.conductor.build/v0/openapi.json) the gateway uses.
package conductor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

const DefaultBaseURL = "https://api.conductor.build"

// Every list endpoint pages with limit/offset. The cap stops a runaway `hasMore` from looping.
const (
	pageSize = 100
	maxPages = 50
)

type Project struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	GitRemote string `json:"gitRemote"`
}

type Workspace struct {
	ID             string `json:"id"`
	ProjectID      string `json:"projectId"`
	Name           string `json:"name"`
	State          string `json:"state"` // initializing | ready | sleeping | archived | deleted | updating
	RepoURL        string `json:"repoUrl"`
	CreatedAt      string `json:"createdAt"`
	DeepLink       string `json:"deepLink"`
	LastActivityAt string `json:"lastActivityAt"`
	// The member who created the workspace, as /me gives their id.
	CreatorID string `json:"creatorId"`
	// While Conductor prepares the workspace: building_snapshot | preparing | setting_up | updating.
	LifecycleStep string `json:"lifecycleStep,omitempty"`
}

type WorkspaceStatus struct {
	WorkspaceID   string `json:"workspaceId"`
	Status        string `json:"status"`
	LifecycleStep string `json:"lifecycleStep"`
	UpdatedAt     string `json:"updatedAt"`
	ErrorMessage  string `json:"errorMessage"`
}

type Section struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// "pinned" for the Pinned section every account has, "custom" for the rest.
	Kind         string   `json:"kind"`
	WorkspaceIDs []string `json:"workspaceIds"`
}

type Session struct {
	ID            string `json:"id"`
	DeepLink      string `json:"deepLink"`
	Name          string `json:"name"`
	Model         string `json:"model"`
	ResolvedModel string `json:"resolvedModel"`
	Effort        string `json:"effort"`
	FastMode      bool   `json:"fastMode"`
	ArchivedAt    string `json:"archivedAt"`
}

type SessionStatus struct {
	WorkspaceID  string `json:"workspaceId"`
	SessionID    string `json:"sessionId"`
	Status       string `json:"status"` // idle | working | error
	UpdatedAt    string `json:"updatedAt"`
	ErrorMessage string `json:"errorMessage"`
	LastError    string `json:"lastError"`
}

// Message content is untyped in Conductor's spec; the transcript package reads it.
type Message struct {
	ID           string          `json:"id"`
	SessionID    string          `json:"sessionId"`
	SessionIndex int             `json:"sessionIndex"`
	Type         string          `json:"type"`
	Content      json.RawMessage `json:"content"`
	ReceivedAt   string          `json:"receivedAt"`
}

type MessageReceipt struct {
	MessageID string `json:"messageId"`
	State     string `json:"state"`
}

type CreatedWorkspace struct {
	WorkspaceID string `json:"workspaceId"`
	SessionID   string `json:"sessionId"`
}

type FavoriteModel struct {
	Agent    string `json:"agent"`
	Model    string `json:"model"`
	Effort   string `json:"effort"`
	FastMode bool   `json:"fastMode"`
}

// ModelChoice is what Conductor needs to start an agent.
type ModelChoice struct {
	Agent    string `json:"agent"`
	Model    string `json:"model"`
	Effort   string `json:"effort,omitempty"`
	FastMode *bool  `json:"fastMode,omitempty"`
}

type APIError struct {
	// Zero when the request never got an HTTP response.
	Status     int
	Message    string
	RetryAfter time.Duration
}

func (e *APIError) Error() string { return e.Message }

type Client struct {
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

func NewClient(baseURL, apiKey string) *Client {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return &Client{BaseURL: baseURL, APIKey: apiKey, HTTP: &http.Client{Timeout: 20 * time.Second}}
}

// A request Conductor turns away for going too fast is tried once more after the wait it asks for,
// when that wait is short, so a click in T3 does not fail because a poll used up the allowance.
const maxRetryWait = 15 * time.Second

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	err := c.once(ctx, method, path, query, body, out)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusTooManyRequests || apiErr.RetryAfter <= 0 || apiErr.RetryAfter > maxRetryWait {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(apiErr.RetryAfter):
	}
	return c.once(ctx, method, path, query, body, out)
}

func (c *Client) once(ctx context.Context, method, path string, query url.Values, body, out any) error {
	u := c.BaseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.APIKey)
	req.Header.Set("Accept", "application/json")
	// Conductor's proxy rejects some default user agents with 403.
	req.Header.Set("User-Agent", "t3code-conductor")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		// A cancelled call is the gateway stopping, not Conductor failing.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &APIError{Message: fmt.Sprintf("Could not reach Conductor (%v).", err)}
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return &APIError{Status: res.StatusCode, Message: "Conductor's response was cut off."}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		apiErr := &APIError{Status: res.StatusCode, Message: fmt.Sprintf("Conductor answered with HTTP %d.", res.StatusCode)}
		var structured struct {
			UserMessage string `json:"userMessage"`
		}
		if json.Unmarshal(data, &structured) == nil && structured.UserMessage != "" {
			apiErr.Message = structured.UserMessage
		}
		if seconds, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && seconds >= 0 {
			apiErr.RetryAfter = time.Duration(seconds) * time.Second
		}
		return apiErr
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return &APIError{Status: res.StatusCode, Message: fmt.Sprintf("Conductor returned an unexpected response (%v).", err)}
	}
	return nil
}

type page[T any] struct {
	Data    []T  `json:"data"`
	HasMore bool `json:"hasMore"`
}

func walkPages[T any](ctx context.Context, c *Client, path string, query url.Values) ([]T, error) {
	var all []T
	q := url.Values{}
	for k, v := range query {
		q[k] = v
	}
	q.Set("limit", strconv.Itoa(pageSize))
	for p := 0; p < maxPages; p++ {
		q.Set("offset", strconv.Itoa(len(all)))
		var result page[T]
		if err := c.do(ctx, http.MethodGet, path, q, nil, &result); err != nil {
			return nil, err
		}
		all = append(all, result.Data...)
		if !result.HasMore || len(result.Data) == 0 {
			break
		}
	}
	return all, nil
}

// Me is the member the API key belongs to.
type Me struct {
	UserID string `json:"userId"`
}

// Me reads who the API key belongs to. Unlike the rest of the API, it is not under /v0.
func (c *Client) Me(ctx context.Context) (Me, error) {
	var out Me
	err := c.do(ctx, http.MethodGet, "/me", nil, nil, &out)
	return out, err
}

func (c *Client) ListProjects(ctx context.Context) ([]Project, error) {
	return walkPages[Project](ctx, c, "/v0/projects", nil)
}

func (c *Client) ListSections(ctx context.Context) ([]Section, error) {
	return walkPages[Section](ctx, c, "/v0/sections", nil)
}

type WorkspaceQuery struct {
	// Only workspaces whose last activity is at or after this time.
	Since           time.Time
	IncludeArchived bool
	// Only workspaces this member created.
	Creator string
}

func (c *Client) ListWorkspaces(ctx context.Context, opts WorkspaceQuery) ([]Workspace, error) {
	q := url.Values{}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339))
	}
	if opts.IncludeArchived {
		q.Set("includeArchived", "true")
	}
	if opts.Creator != "" {
		q.Set("creator", opts.Creator)
	}
	return walkPages[Workspace](ctx, c, "/v0/workspaces", q)
}

func (c *Client) GetWorkspace(ctx context.Context, workspaceID string) (Workspace, error) {
	var out Workspace
	err := c.do(ctx, http.MethodGet, "/v0/workspaces/"+url.PathEscape(workspaceID), nil, nil, &out)
	return out, err
}

func (c *Client) GetWorkspaceStatus(ctx context.Context, workspaceID string) (WorkspaceStatus, error) {
	var out WorkspaceStatus
	err := c.do(ctx, http.MethodGet, "/v0/workspaces/"+url.PathEscape(workspaceID)+"/status", nil, nil, &out)
	return out, err
}

func (c *Client) ListWorkspaceSessions(ctx context.Context, workspaceID string) ([]Session, error) {
	q := url.Values{"includeArchived": {"true"}}
	return walkPages[Session](ctx, c, "/v0/workspaces/"+url.PathEscape(workspaceID)+"/sessions", q)
}

func (c *Client) GetSessionStatus(ctx context.Context, sessionID string) (SessionStatus, error) {
	var out SessionStatus
	err := c.do(ctx, http.MethodGet, "/v0/sessions/"+url.PathEscape(sessionID)+"/status", nil, nil, &out)
	return out, err
}

// ListMessages returns every message after `after`, or the whole transcript when it is empty.
// Conductor serves at most 100 messages a page, and an agent's session runs to thousands, each
// tool call and status change being one. A whole transcript is read several pages at a time;
// the cap only stops a runaway hasMore.
const (
	messagePagesAtOnce = 6
	maxMessagePages    = 2000
)

// ListMessages reads a session's messages after a given one, or all of them when after is empty.
func (c *Client) ListMessages(ctx context.Context, sessionID, after string) ([]Message, error) {
	if after == "" {
		return c.listAllMessages(ctx, sessionID)
	}
	var all []Message
	cursor := after
	for p := 0; p < maxMessagePages; p++ {
		q := url.Values{"limit": {strconv.Itoa(pageSize)}}
		if cursor != "" {
			q.Set("after", cursor)
		}
		var result page[Message]
		if err := c.do(ctx, http.MethodGet, "/v0/sessions/"+url.PathEscape(sessionID)+"/messages", q, nil, &result); err != nil {
			return nil, err
		}
		all = append(all, result.Data...)
		if !result.HasMore || len(result.Data) == 0 {
			break
		}
		cursor = result.Data[len(result.Data)-1].ID
	}
	return all, nil
}

// listAllMessages reads a whole transcript by offset. The first page comes alone, since most
// sessions fit in it; after that, pages come messagePagesAtOnce at a time, in order.
func (c *Client) listAllMessages(ctx context.Context, sessionID string) ([]Message, error) {
	path := "/v0/sessions/" + url.PathEscape(sessionID) + "/messages"
	read := func(n int) (page[Message], error) {
		var result page[Message]
		q := url.Values{"limit": {strconv.Itoa(pageSize)}, "offset": {strconv.Itoa(n * pageSize)}}
		err := c.do(ctx, http.MethodGet, path, q, nil, &result)
		return result, err
	}
	first, err := read(0)
	if err != nil {
		return nil, err
	}
	all := first.Data
	if !first.HasMore || len(first.Data) < pageSize {
		return all, nil
	}
	for next := 1; next < maxMessagePages; next += messagePagesAtOnce {
		pages := make([]page[Message], messagePagesAtOnce)
		errs := make([]error, messagePagesAtOnce)
		var wg sync.WaitGroup
		for i := range messagePagesAtOnce {
			wg.Add(1)
			go func() {
				defer wg.Done()
				pages[i], errs[i] = read(next + i)
			}()
		}
		wg.Wait()
		for i := range messagePagesAtOnce {
			if errs[i] != nil {
				return nil, errs[i]
			}
			all = append(all, pages[i].Data...)
			if !pages[i].HasMore || len(pages[i].Data) < pageSize {
				return all, nil
			}
		}
	}
	return all, nil
}

type CreateWorkspaceInput struct {
	ProjectID string `json:"projectId"`
	Branch    string `json:"branch,omitempty"`
	Message   string `json:"message,omitempty"`
	ModelChoice
}

func (c *Client) CreateWorkspace(ctx context.Context, in CreateWorkspaceInput) (CreatedWorkspace, error) {
	var out CreatedWorkspace
	err := c.do(ctx, http.MethodPost, "/v0/workspaces", nil, in, &out)
	return out, err
}

type CreateSessionInput struct {
	WorkspaceID string `json:"workspaceId"`
	SessionID   string `json:"sessionId,omitempty"`
	Name        string `json:"name,omitempty"`
	MessageID   string `json:"messageId,omitempty"`
	Message     string `json:"message,omitempty"`
	ModelChoice
}

func (c *Client) CreateSession(ctx context.Context, in CreateSessionInput) (Session, error) {
	var out Session
	err := c.do(ctx, http.MethodPost, "/v0/sessions", nil, in, &out)
	return out, err
}

// SendMessage sends a prompt, with the ids of files already uploaded to the session.
func (c *Client) SendMessage(ctx context.Context, sessionID, messageID, text string, attachmentIDs []string) (MessageReceipt, error) {
	var out MessageReceipt
	body := map[string]any{"messageId": messageID, "message": text}
	if len(attachmentIDs) > 0 {
		var refs []map[string]string
		for _, id := range attachmentIDs {
			refs = append(refs, map[string]string{"id": id})
		}
		body["attachments"] = refs
	}
	err := c.do(ctx, http.MethodPost, "/v0/sessions/"+url.PathEscape(sessionID)+"/messages", nil, body, &out)
	return out, err
}

func (c *Client) post(ctx context.Context, path string, body any) error {
	if body == nil {
		body = map[string]any{}
	}
	return c.do(ctx, http.MethodPost, path, nil, body, nil)
}

func (c *Client) CancelSession(ctx context.Context, sessionID string) error {
	return c.post(ctx, "/v0/sessions/"+url.PathEscape(sessionID)+"/cancel", nil)
}

func (c *Client) RenameSession(ctx context.Context, sessionID, name string) error {
	return c.post(ctx, "/v0/sessions/"+url.PathEscape(sessionID)+"/rename", map[string]string{"name": name})
}

func (c *Client) SetSessionArchived(ctx context.Context, sessionID string, archived bool) error {
	return c.post(ctx, "/v0/sessions/"+url.PathEscape(sessionID)+"/"+archiveVerb(archived), nil)
}

func (c *Client) SetWorkspaceArchived(ctx context.Context, workspaceID string, archived bool) error {
	return c.post(ctx, "/v0/workspaces/"+url.PathEscape(workspaceID)+"/"+archiveVerb(archived), nil)
}

// SetWorkspaceSection files a workspace in a section, or in none when sectionID is empty.
func (c *Client) SetWorkspaceSection(ctx context.Context, workspaceID, sectionID string) error {
	body := map[string]any{"sectionId": nil}
	if sectionID != "" {
		body["sectionId"] = sectionID
	}
	return c.do(ctx, http.MethodPut, "/v0/workspaces/"+url.PathEscape(workspaceID)+"/section", nil, body, nil)
}

func archiveVerb(archived bool) string {
	if archived {
		return "archive"
	}
	return "unarchive"
}

func (c *Client) FavoriteModels(ctx context.Context) ([]FavoriteModel, error) {
	var out struct {
		FavoriteModels []FavoriteModel `json:"favoriteModels"`
	}
	err := c.do(ctx, http.MethodGet, "/v0/favorite-models", nil, nil, &out)
	return out.FavoriteModels, err
}

type CreateAttachmentInput struct {
	// The caller's id, so one id names the file in T3 and in Conductor.
	AttachmentID string `json:"attachmentId,omitempty"`
	Filename     string `json:"filename"`
	ContentType  string `json:"contentType"`
	ByteSize     int64  `json:"byteSize"`
}

type AttachmentUpload struct {
	Attachment struct {
		ID   string `json:"id"`
		Path string `json:"path"`
	} `json:"attachment"`
	Upload struct {
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
	} `json:"upload"`
}

// CreateAttachment allocates a file in a session. Its bytes go to the presigned URL it returns,
// through UploadAttachment.
func (c *Client) CreateAttachment(ctx context.Context, sessionID string, in CreateAttachmentInput) (AttachmentUpload, error) {
	var out AttachmentUpload
	err := c.do(ctx, http.MethodPost, "/v0/sessions/"+url.PathEscape(sessionID)+"/attachments", nil, in, &out)
	return out, err
}

// UploadAttachment sends a file's bytes to the storage URL CreateAttachment gave. The URL is
// presigned, so it carries no API key.
func (c *Client) UploadAttachment(ctx context.Context, upload AttachmentUpload, body io.Reader, size int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, upload.Upload.URL, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	for k, v := range upload.Upload.Headers {
		req.Header.Set(k, v)
	}
	res, err := (&http.Client{Timeout: 5 * time.Minute}).Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &APIError{Message: fmt.Sprintf("Could not upload the attachment (%v).", err)}
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return &APIError{Status: res.StatusCode, Message: fmt.Sprintf("Conductor's storage refused the attachment (HTTP %d).", res.StatusCode)}
	}
	return nil
}

type Attachment struct {
	Attachment struct {
		ID          string  `json:"id"`
		Path        string  `json:"path"`
		ContentType *string `json:"contentType"`
		ByteSize    *int64  `json:"byteSize"`
	} `json:"attachment"`
	Download struct {
		// Presigned, and good for five minutes.
		URL string `json:"url"`
	} `json:"download"`
}

func (c *Client) GetAttachment(ctx context.Context, sessionID, attachmentID string) (Attachment, error) {
	var out Attachment
	err := c.do(ctx, http.MethodGet, "/v0/sessions/"+url.PathEscape(sessionID)+"/attachments/"+url.PathEscape(attachmentID), nil, nil, &out)
	return out, err
}

// ListLatestMessages reads the end of a transcript: its last page of messages and the one
// before. Conductor lists messages oldest first and gives no count, so the last page is found
// with one-message probes: doubling the page until one is past the end, then halving the gap.
func (c *Client) ListLatestMessages(ctx context.Context, sessionID string) ([]Message, error) {
	path := "/v0/sessions/" + url.PathEscape(sessionID) + "/messages"
	read := func(n, limit int) ([]Message, error) {
		q := url.Values{"limit": {strconv.Itoa(limit)}, "offset": {strconv.Itoa(n * pageSize)}}
		var result page[Message]
		err := c.do(ctx, http.MethodGet, path, q, nil, &result)
		return result.Data, err
	}
	exists := func(page int) (bool, error) {
		found, err := read(page, 1)
		return len(found) > 0, err
	}
	if ok, err := exists(0); err != nil || !ok {
		return nil, err
	}
	// last holds messages; past does not.
	last, past := 0, 1
	for {
		ok, err := exists(past)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		last, past = past, past*2
	}
	for past-last > 1 {
		mid := (last + past) / 2
		ok, err := exists(mid)
		if err != nil {
			return nil, err
		}
		if ok {
			last = mid
		} else {
			past = mid
		}
	}
	var out []Message
	for n := max(last-1, 0); n <= last; n++ {
		found, err := read(n, pageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, found...)
	}
	return out, nil
}
