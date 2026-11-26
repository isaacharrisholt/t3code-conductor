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
// tool call and status change being one, while one request takes a fifth of a second or more.
// So pages are read many at a time: Conductor took 20 at once without complaint, which read an
// 11,000-message transcript in 1.5 seconds rather than 7 at 6 at once. The cap only stops a
// runaway hasMore.
const (
	messagePagesAtOnce = 20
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
// sessions fit in it. After that, messagePagesAtOnce readers each take the next page not yet
// taken, until a page comes back short: that one is the transcript's last.
func (c *Client) listAllMessages(ctx context.Context, sessionID string) ([]Message, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	first, err := c.readMessagePage(ctx, sessionID, 0, pageSize)
	if err != nil {
		return nil, err
	}
	if !first.HasMore || len(first.Data) < pageSize {
		return first.Data, nil
	}
	var (
		mu       sync.Mutex
		pages    = map[int][]Message{}
		next     = 1
		last     = maxMessagePages - 1
		firstErr error
		wg       sync.WaitGroup
	)
	for range messagePagesAtOnce {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				n := next
				if n > last || firstErr != nil {
					mu.Unlock()
					return
				}
				next++
				mu.Unlock()
				result, err := c.readMessagePage(ctx, sessionID, n, pageSize)
				mu.Lock()
				switch {
				case err != nil:
					if firstErr == nil {
						firstErr = err
						cancel()
					}
				default:
					pages[n] = result.Data
					if (!result.HasMore || len(result.Data) < pageSize) && n < last {
						last = n
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	all := first.Data
	for n := 1; n <= last; n++ {
		all = append(all, pages[n]...)
	}
	return all, nil
}

// readMessagePage reads the nth page of a transcript, of pageSize messages, or fewer with limit.
func (c *Client) readMessagePage(ctx context.Context, sessionID string, n, limit int) (page[Message], error) {
	var result page[Message]
	q := url.Values{"limit": {strconv.Itoa(limit)}, "offset": {strconv.Itoa(n * pageSize)}}
	err := c.do(ctx, http.MethodGet, "/v0/sessions/"+url.PathEscape(sessionID)+"/messages", q, nil, &result)
	return result, err
}

// allAtOnce runs do for 0 to count-1 at the same time, and returns the first error.
func allAtOnce(count int, do func(i int) error) error {
	errs := make([]error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = do(i)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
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

// How many one-message probes ListLatestMessages makes at once.
const probesAtOnce = 16

// ListLatestMessages reads the end of a transcript: its last page of messages and the one
// before. Conductor lists messages oldest first and gives no count, so the last page is found
// with one-message probes, a round of them at once: first at doubling pages, then spread across
// the gap between the last page found and the first page past the end, until they meet. An
// 11,000-message transcript takes three rounds.
func (c *Client) ListLatestMessages(ctx context.Context, sessionID string) ([]Message, error) {
	// last holds messages; past does not. -1 is not yet known.
	last, past := -1, -1
	probe := func(pages []int) error {
		found := make([]bool, len(pages))
		err := allAtOnce(len(pages), func(i int) error {
			result, err := c.readMessagePage(ctx, sessionID, pages[i], 1)
			found[i] = len(result.Data) > 0
			return err
		})
		if err != nil {
			return err
		}
		// Pages hold messages up to the transcript's end, so the pages found come first.
		for i, n := range pages {
			if found[i] {
				last = max(last, n)
			}
		}
		for i, n := range pages {
			if !found[i] && n > last && (past < 0 || n < past) {
				past = n
			}
		}
		return nil
	}
	doubling := func(from int) []int {
		var pages []int
		for n := from; len(pages) < probesAtOnce; n *= 2 {
			pages = append(pages, n)
		}
		return pages
	}
	if err := probe(append([]int{0}, doubling(1)[:probesAtOnce-1]...)); err != nil {
		return nil, err
	}
	if last < 0 {
		return nil, nil
	}
	for past < 0 {
		if err := probe(doubling(last * 2)); err != nil {
			return nil, err
		}
	}
	for past-last > 1 {
		step := (past - last + probesAtOnce - 1) / probesAtOnce
		var pages []int
		for n := last + step; n < past; n += step {
			pages = append(pages, n)
		}
		if err := probe(pages); err != nil {
			return nil, err
		}
	}
	ends := []int{last}
	if last > 0 {
		ends = []int{last - 1, last}
	}
	read := make([][]Message, len(ends))
	err := allAtOnce(len(ends), func(i int) error {
		result, err := c.readMessagePage(ctx, sessionID, ends[i], pageSize)
		read[i] = result.Data
		return err
	})
	if err != nil {
		return nil, err
	}
	var out []Message
	for _, messages := range read {
		out = append(out, messages...)
	}
	return out, nil
}
