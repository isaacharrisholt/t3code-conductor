package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/rpc"
	"github.com/isaacharrisholt/t3code-conductor/internal/transcript"
)

// Files T3 attaches to messages.
//
// T3 uploads a file before it knows which message, or even which thread, it is for, but
// Conductor takes files only into a session. So the gateway keeps an upload in its uploads
// folder until the message goes out, passes it to Conductor then, and drops its copy. The
// gateway picks the file's id and Conductor keeps it, so one id names the file throughout.
// After that, the file is read from Conductor.
//
// Upload and download links carry their own short-lived signature instead of the bearer token:
// T3 uploads with a bare request and shows images with <img>.

const (
	uploadURLTTL = 10 * time.Minute
	assetURLTTL  = time.Hour
	// T3's own limits for what a message may carry.
	maxImageBytes = 10 << 20
	maxFileBytes  = 50 << 20
)

// attachmentRef is a file a message names, as T3 sends it.
type attachmentRef struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	MimeType  string `json:"mimeType"`
	SizeBytes int64  `json:"sizeBytes"`
}

func (a attachmentRef) file() transcript.Attachment {
	return transcript.Attachment{ID: a.ID, Name: a.Name, MimeType: a.MimeType, Size: a.SizeBytes}
}

func filesOf(refs []attachmentRef) []transcript.Attachment {
	var out []transcript.Attachment
	for _, a := range refs {
		out = append(out, a.file())
	}
	return out
}

// chatAttachment is T3's view of a file. Images T3 can preview show as images; anything else,
// or an image too large to preview, as a file.
func chatAttachment(a transcript.Attachment) map[string]any {
	mimeType := firstNonEmpty(a.MimeType, "application/octet-stream")
	name := firstNonEmpty(a.Name, a.ID)
	if len(name) > 255 {
		name = name[:255]
	}
	kind := "file"
	switch {
	case strings.HasPrefix(strings.ToLower(mimeType), "image/") && a.Size <= maxImageBytes:
		kind = "image"
	case a.Size > maxFileBytes:
		// T3 caps a file's size; a type it does not know shows as a plain attachment.
		kind = "conductor-file"
	}
	size := a.Size
	if kind == "file" && size < 1 {
		// Conductor did not say, and T3 requires a size.
		size = 1
	}
	return map[string]any{"type": kind, "id": a.ID, "name": name, "mimeType": mimeType, "sizeBytes": size}
}

func chatAttachments(files []transcript.Attachment) []any {
	out := []any{}
	for _, a := range files {
		out = append(out, chatAttachment(a))
	}
	return out
}

// promptText is what Conductor is sent for a prompt. It needs some text, and T3 allows a
// message that is only files.
func promptText(text string, files []transcript.Attachment) string {
	if strings.TrimSpace(text) != "" || len(files) == 0 {
		return text
	}
	var names []string
	for _, a := range files {
		names = append(names, firstNonEmpty(a.Name, a.ID))
	}
	return "Attached: " + strings.Join(names, ", ")
}

// Uploads the gateway holds are named by id, so only its own ids are allowed near the disk.
var uploadID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type uploadMeta struct {
	Name     string `json:"name"`
	MimeType string `json:"mimeType"`
}

func (h *Hub) uploadPath(id string) (string, bool) {
	if !uploadID.MatchString(id) {
		return "", false
	}
	return filepath.Join(h.uploadsDir, id), true
}

func (h *Hub) writeUploadMeta(id string, meta uploadMeta) error {
	path, ok := h.uploadPath(id)
	if !ok {
		return fmt.Errorf("bad attachment id %q", id)
	}
	if err := os.MkdirAll(h.uploadsDir, 0o700); err != nil {
		return err
	}
	raw, _ := json.Marshal(meta)
	return os.WriteFile(path+".json", raw, 0o600)
}

// readUpload says whether the gateway holds an upload's bytes, and what T3 said it was.
func (h *Hub) readUpload(id string) (uploadMeta, bool) {
	path, ok := h.uploadPath(id)
	if !ok {
		return uploadMeta{}, false
	}
	if _, err := os.Stat(path); err != nil {
		return uploadMeta{}, false
	}
	var meta uploadMeta
	if raw, err := os.ReadFile(path + ".json"); err == nil {
		_ = json.Unmarshal(raw, &meta)
	}
	return meta, true
}

func (h *Hub) removeUpload(id string) {
	if path, ok := h.uploadPath(id); ok {
		_ = os.Remove(path)
		_ = os.Remove(path + ".json")
	}
}

// urlClaim is what a signed upload or download link allows.
type urlClaim struct {
	Use     string `json:"u"` // upload | asset
	ID      string `json:"i"`
	Expires int64  `json:"e"` // Unix milliseconds
	// The most an upload may hold.
	Size   int64 `json:"s,omitempty"`
	Inline bool  `json:"d,omitempty"`
	// An image a tool returned, in place of a file: the thread, the tool's item and the
	// image's place among the tool's images.
	Thread string `json:"t,omitempty"`
	Item   string `json:"m,omitempty"`
	Index  int    `json:"x,omitempty"`
}

var urlEncoding = base64.RawURLEncoding

func (h *Hub) signURL(c urlClaim) string {
	payload, _ := json.Marshal(c)
	encoded := urlEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, h.urlKey)
	mac.Write([]byte(encoded))
	return encoded + "." + urlEncoding.EncodeToString(mac.Sum(nil))
}

func (h *Hub) readURL(token, use string) (urlClaim, bool) {
	encoded, sig, ok := strings.Cut(token, ".")
	if !ok {
		return urlClaim{}, false
	}
	mac := hmac.New(sha256.New, h.urlKey)
	mac.Write([]byte(encoded))
	given, err := urlEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(given, mac.Sum(nil)) {
		return urlClaim{}, false
	}
	payload, err := urlEncoding.DecodeString(encoded)
	var c urlClaim
	if err != nil || json.Unmarshal(payload, &c) != nil {
		return urlClaim{}, false
	}
	if c.Use != use || h.now().UnixMilli() > c.Expires {
		return urlClaim{}, false
	}
	return c, true
}

// newURLKey signs links until the gateway restarts; clients mint new links as they need them.
func newURLKey() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}

// CreateUploadURL answers attachments.createUploadUrl.
func (h *Hub) CreateUploadURL(_ context.Context, payload json.RawMessage) (any, error) {
	var in attachmentRef
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	limit := int64(maxImageBytes)
	if in.Type == "file" {
		limit = maxFileBytes
	}
	if in.SizeBytes < 1 || in.SizeBytes > limit {
		return nil, fmt.Errorf("attachments may be up to %d bytes", limit)
	}
	id := newUUID()
	if err := h.writeUploadMeta(id, uploadMeta{Name: in.Name, MimeType: in.MimeType}); err != nil {
		return nil, err
	}
	expires := h.now().Add(uploadURLTTL).UnixMilli()
	token := h.signURL(urlClaim{Use: "upload", ID: id, Expires: expires, Size: in.SizeBytes})
	return map[string]any{"attachmentId": id, "relativeUrl": "/api/attachments/upload/" + token, "expiresAt": expires}, nil
}

// ServeUpload takes the bytes of a file attachments.createUploadUrl allowed.
func (h *Hub) ServeUpload(w http.ResponseWriter, r *http.Request) {
	claim, ok := h.readURL(r.PathValue("token"), "upload")
	path, valid := h.uploadPath(claim.ID)
	if !ok || !valid {
		http.Error(w, "This upload link is invalid or has expired.", http.StatusForbidden)
		return
	}
	body := http.MaxBytesReader(w, r.Body, claim.Size)
	tmp, err := os.CreateTemp(h.uploadsDir, claim.ID+".*.part")
	if err != nil {
		http.Error(w, "Could not store the upload.", http.StatusInternalServerError)
		return
	}
	defer os.Remove(tmp.Name())
	_, err = io.Copy(tmp, body)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		h.log.Warn("could not store an upload", "attachment", claim.ID, "error", err)
		http.Error(w, "Could not store the upload.", http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// DeleteAttachment answers attachments.delete: T3 dropped a file from a draft.
func (h *Hub) DeleteAttachment(_ context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		AttachmentID string `json:"attachmentId"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	h.removeUpload(in.AttachmentID)
	return nil, nil
}

// PersistChatAttachments answers assets.persistChatAttachments, the older way to upload: images
// inline as data URLs.
func (h *Hub) PersistChatAttachments(_ context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		Attachments []struct {
			attachmentRef
			DataURL string `json:"dataUrl"`
		} `json:"attachments"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	out := []any{}
	for _, a := range in.Attachments {
		data, err := decodeDataURL(a.DataURL)
		if err != nil {
			return nil, err
		}
		id := a.ID
		if !uploadID.MatchString(id) {
			id = newUUID()
		}
		if err := h.writeUploadMeta(id, uploadMeta{Name: a.Name, MimeType: a.MimeType}); err != nil {
			return nil, err
		}
		path, _ := h.uploadPath(id)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			return nil, err
		}
		out = append(out, chatAttachment(transcript.Attachment{ID: id, Name: a.Name, MimeType: a.MimeType, Size: int64(len(data))}))
	}
	return map[string]any{"attachments": out}, nil
}

func decodeDataURL(s string) ([]byte, error) {
	header, data, ok := strings.Cut(s, ",")
	if !ok || !strings.HasPrefix(header, "data:") || !strings.HasSuffix(header, ";base64") {
		return nil, errors.New("attachments must be base64 data URLs")
	}
	return base64.StdEncoding.DecodeString(data)
}

// remoteFile is where Conductor keeps a file the gateway passed on or found in a transcript.
type remoteFile struct {
	SessionID string
	// Conductor's id, which differs from T3's only if Conductor did not keep the one given.
	ID string
}

// CreateAssetURL answers assets.createUrl for attachments and images tools returned, the only
// resources the gateway can serve: Conductor's workspaces have no files it can reach.
func (h *Hub) CreateAssetURL(ctx context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		Resource json.RawMessage `json:"resource"`
	}
	_ = json.Unmarshal(payload, &in)
	var resource struct {
		Tag          string `json:"_tag"`
		AttachmentID string `json:"attachmentId"`
		FileName     string `json:"fileName"`
		Disposition  string `json:"disposition"`
		ThreadID     string `json:"threadId"`
		ItemID       string `json:"itemId"`
		Index        int    `json:"index"`
	}
	_ = json.Unmarshal(in.Resource, &resource)
	linkedFile := resource.Tag == "media-file" || resource.Tag == "workspace-file"
	// Images agents read live in the thread's transcript, which may hold only its end: right
	// after a restart, clients ask for images in threads the gateway has not read whole.
	if linkedFile || resource.Tag == "tool-output-image" {
		if err := h.loadTranscript(ctx, resource.ThreadID); err != nil {
			return nil, rpc.Fail(map[string]any{"_tag": "AssetWorkspaceAssetNotFoundError", "resource": in.Resource})
		}
	}
	// A file an agent's reply links to is served only when it is an image the agent read; see
	// Thread.linkedImage.
	if linkedFile {
		var linked struct {
			Path string `json:"path"`
		}
		_ = json.Unmarshal(in.Resource, &linked)
		itemID, ok := h.linkedImage(resource.ThreadID, linked.Path)
		if !ok {
			h.log.Info("a client asked for a file the agent did not read as an image", "thread", resource.ThreadID, "path", linked.Path)
			return nil, rpc.Fail(map[string]any{"_tag": "AssetWorkspaceAssetNotFoundError", "resource": in.Resource})
		}
		resource.Tag, resource.ItemID, resource.Index = "tool-output-image", itemID, 0
	}
	if resource.Tag == "tool-output-image" {
		image, ok := h.toolImage(resource.ThreadID, resource.ItemID, resource.Index)
		if !ok {
			return nil, rpc.Fail(map[string]any{"_tag": "AssetWorkspaceAssetNotFoundError", "resource": in.Resource})
		}
		expires := h.now().Add(assetURLTTL).UnixMilli()
		token := h.signURL(urlClaim{Use: "asset", Thread: resource.ThreadID, Item: resource.ItemID, Index: resource.Index, Expires: expires, Inline: true})
		// Named as T3 names these.
		name := fmt.Sprintf("image-%d.%s", resource.Index+1, strings.TrimPrefix(image.MimeType, "image/"))
		return map[string]any{"relativeUrl": "/api/assets/" + token + "/" + url.PathEscape(name), "expiresAt": expires}, nil
	}
	if resource.Tag != "attachment" {
		return nil, rpc.Fail(map[string]any{"_tag": "AssetWorkspaceContextNotFoundError", "resource": in.Resource})
	}
	meta, held := h.readUpload(resource.AttachmentID)
	h.mu.Lock()
	_, remote := h.remoteFiles[resource.AttachmentID]
	h.mu.Unlock()
	if !held && !remote {
		return nil, rpc.Fail(map[string]any{"_tag": "AssetAttachmentNotFoundError", "resource": in.Resource})
	}
	name := firstNonEmpty(resource.FileName, meta.Name, resource.AttachmentID)
	if name == "." || name == ".." {
		name = resource.AttachmentID
	}
	expires := h.now().Add(assetURLTTL).UnixMilli()
	token := h.signURL(urlClaim{Use: "asset", ID: resource.AttachmentID, Expires: expires, Inline: resource.Disposition == "inline"})
	return map[string]any{"relativeUrl": "/api/assets/" + token + "/" + url.PathEscape(name), "expiresAt": expires}, nil
}

// ServeAsset sends a file an asset link names: the gateway's copy while it holds one, else
// Conductor's.
func (h *Hub) ServeAsset(w http.ResponseWriter, r *http.Request) {
	claim, ok := h.readURL(r.PathValue("token"), "asset")
	if !ok {
		http.Error(w, "This link is invalid or has expired.", http.StatusForbidden)
		return
	}
	disposition := "attachment"
	if claim.Inline {
		disposition = "inline"
	}
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": r.PathValue("name")}))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, max-age=3600")

	if claim.Item != "" {
		image, ok := h.toolImage(claim.Thread, claim.Item, claim.Index)
		data, err := base64.StdEncoding.DecodeString(image.Data)
		if !ok || err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", image.MimeType)
		_, _ = w.Write(data)
		return
	}
	if meta, held := h.readUpload(claim.ID); held {
		path, _ := h.uploadPath(claim.ID)
		w.Header().Set("Content-Type", firstNonEmpty(meta.MimeType, "application/octet-stream"))
		http.ServeFile(w, r, path)
		return
	}
	h.mu.Lock()
	file, ok := h.remoteFiles[claim.ID]
	h.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	attachment, err := h.api.GetAttachment(r.Context(), file.SessionID, file.ID)
	if err != nil {
		h.log.Warn("could not find an attachment in Conductor", "attachment", claim.ID, "error", err)
		http.Error(w, conductorMessage(err), http.StatusBadGateway)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, attachment.Download.URL, nil)
	if err != nil {
		http.Error(w, "Conductor gave a bad download link.", http.StatusBadGateway)
		return
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		http.Error(w, "Could not download the attachment from Conductor.", http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		http.Error(w, "Could not download the attachment from Conductor.", http.StatusBadGateway)
		return
	}
	contentType := res.Header.Get("Content-Type")
	if attachment.Attachment.ContentType != nil && *attachment.Attachment.ContentType != "" {
		contentType = *attachment.Attachment.ContentType
	}
	w.Header().Set("Content-Type", firstNonEmpty(contentType, "application/octet-stream"))
	if res.ContentLength >= 0 {
		w.Header().Set("Content-Length", fmt.Sprint(res.ContentLength))
	}
	_, _ = io.Copy(w, res.Body)
}

// toolImage finds an image a tool returned in a thread's transcript.
func (h *Hub) toolImage(threadID, itemID string, index int) (transcript.Image, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok := h.visibleThreadLocked(threadID)
	if !ok {
		return transcript.Image{}, false
	}
	return th.toolImage(itemID, index)
}

func (h *Hub) linkedImage(threadID, linked string) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok := h.visibleThreadLocked(threadID)
	if !ok || linked == "" {
		return "", false
	}
	return th.linkedImage(linked)
}

// noteRemoteFiles records where the files of newly read prompts live.
func (h *Hub) noteRemoteFilesLocked(sessionID string, messages []conductor.Message) {
	for _, m := range messages {
		if p := transcript.Prompt(m); p != nil {
			for _, a := range p.Attachments {
				if _, ok := h.remoteFiles[a.ID]; !ok {
					h.remoteFiles[a.ID] = remoteFile{SessionID: sessionID, ID: a.ID}
				}
			}
		}
	}
}

// deliver sends a prompt to Conductor, passing on its files first. A retry is safe: files
// passed on before are not sent again, and Conductor keeps one copy of a message per id.
func (h *Hub) deliver(ctx context.Context, sessionID, messageID, text string, files []transcript.Attachment) error {
	var ids []string
	for _, a := range files {
		id, err := h.passOn(ctx, sessionID, a)
		if err != nil {
			return err
		}
		ids = append(ids, id)
	}
	_, err := h.api.SendMessage(ctx, sessionID, messageID, promptText(text, files), ids)
	return err
}

// passOn uploads a file the gateway holds to a session and drops the gateway's copy. It
// returns the id Conductor knows the file by.
func (h *Hub) passOn(ctx context.Context, sessionID string, a transcript.Attachment) (string, error) {
	h.mu.Lock()
	passed, ok := h.remoteFiles[a.ID]
	h.mu.Unlock()
	if ok {
		return passed.ID, nil
	}
	path, valid := h.uploadPath(a.ID)
	f, err := os.Open(path)
	if !valid || err != nil {
		return "", fmt.Errorf("The attachment %s is no longer available. Remove it and attach it again.", firstNonEmpty(a.Name, a.ID))
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	meta, _ := h.readUpload(a.ID)
	upload, err := h.api.CreateAttachment(ctx, sessionID, conductor.CreateAttachmentInput{
		AttachmentID: a.ID,
		Filename:     firstNonEmpty(a.Name, meta.Name, a.ID),
		ContentType:  firstNonEmpty(a.MimeType, meta.MimeType, "application/octet-stream"),
		ByteSize:     info.Size(),
	})
	if err != nil {
		return "", err
	}
	if err := h.api.UploadAttachment(ctx, upload, f, info.Size()); err != nil {
		return "", err
	}
	id := firstNonEmpty(upload.Attachment.ID, a.ID)
	h.mu.Lock()
	h.remoteFiles[a.ID] = remoteFile{SessionID: sessionID, ID: id}
	h.remoteFiles[id] = remoteFile{SessionID: sessionID, ID: id}
	h.mu.Unlock()
	f.Close()
	h.removeUpload(a.ID)
	return id, nil
}

// Uploads for drafts nobody sent are dropped after this long.
const uploadRetention = 7 * 24 * time.Hour

// pruneUploads drops held uploads older than uploadRetention.
func (h *Hub) pruneUploads() {
	entries, err := os.ReadDir(h.uploadsDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err == nil && h.now().Sub(info.ModTime()) > uploadRetention {
			_ = os.Remove(filepath.Join(h.uploadsDir, entry.Name()))
		}
	}
}
