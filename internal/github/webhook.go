package github

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/signature"
	"github.com/sperano/fonderie/internal/store"
)

const (
	// SignatureHeader carries the HMAC-SHA256 of the body under the
	// repository webhook secret.
	SignatureHeader = "X-Hub-Signature-256"
	// EventHeader names the delivery's event.
	EventHeader = "X-GitHub-Event"
	// eventPush is the only event processed.
	eventPush = "push"
	// MaxWebhookBytes bounds a delivery's body: push payloads list every
	// commit's files.
	MaxWebhookBytes = 1 << 20
	// PushIDPrefix starts the request id of a push.
	PushIDPrefix = "push"
	// requesterPrefix starts requestedBy, before the pusher's name.
	requesterPrefix = "github:"
	// unknownPusher is the pusher of a payload that names none.
	unknownPusher = "unknown"
	// zeroSHA is the after of a push that deleted its branch, and the
	// before of one that created it.
	zeroSHA = "0000000000000000000000000000000000000000"
)

// Submitter queues builds: *queue.Scheduler.
type Submitter interface {
	Submit(ctx context.Context, r queue.Request) (store.Build, queue.Outcome, error)
}

// Images lists the catalogue: *catalog.Catalog.
type Images interface {
	Images() []catalog.Image
}

// Comparer reads the files changed between two commits: *Heads.
type Comparer interface {
	ChangedFiles(ctx context.Context, repository, base, head string) ([]string, error)
}

// errBranchCreated is the net change of a push that created its branch:
// it has no before to compare with.
var errBranchCreated = errors.New("the push created its branch: there is no before to compare with")

// errMalformedBefore is the net change of a push whose before is not a
// commit SHA.
var errMalformedBefore = errors.New("the push's before is not a commit SHA")

// Webhook serves POST /webhook/github: GitHub push deliveries become
// branch-head requests of the images they build.
type Webhook struct {
	// SecretFile holds the webhook secret, read at every delivery so a
	// rotated Secret applies at once; empty refuses every delivery.
	SecretFile string
	Catalog    Images
	Queue      Submitter
	// Files reads a push's net changed files.
	Files Comparer
	Log   *slog.Logger
}

// Enqueued is one build a delivery queued (or found already queued).
type Enqueued struct {
	ID          string `json:"id"`
	Image       string `json:"image"`
	Environment string `json:"environment"`
}

type pushAnswer struct {
	Builds []Enqueued `json:"builds"`
}

type ignoredAnswer struct {
	Ignored string `json:"ignored"`
}

type errorAnswer struct {
	Error string `json:"error"`
}

// ServeHTTP checks the signature, then queues the push's builds: 202 with
// them (none for a push that builds nothing, a deleted branch, a tag), 202
// {"ignored": "<event>"} for another event; 401 or 403 for a missing or
// bad signature, 400 for a body that is not a push, 413 past
// MaxWebhookBytes, 500 when the queue fails (GitHub redelivers; the ids
// make that safe). It answers only once every build is stored.
func (h *Webhook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBytes))
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			writeJSON(w, http.StatusRequestEntityTooLarge, errorAnswer{"body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, errorAnswer{"unreadable body"})
		return
	}
	if status := h.refusal(r, body); status != 0 {
		writeJSON(w, status, errorAnswer{http.StatusText(status)})
		return
	}
	if event := r.Header.Get(EventHeader); event != eventPush {
		writeJSON(w, http.StatusAccepted, ignoredAnswer{event})
		return
	}
	var push pushEvent
	if err := json.Unmarshal(body, &push); err != nil {
		writeJSON(w, http.StatusBadRequest, errorAnswer{"not a push payload"})
		return
	}
	builds, err := h.enqueue(r.Context(), push)
	if err != nil {
		h.Log.Error("queueing a push failed", "repository", push.Repository.FullName,
			"ref", push.Ref, "after", push.After, "err", err)
		writeJSON(w, http.StatusInternalServerError, errorAnswer{"internal error"})
		return
	}
	writeJSON(w, http.StatusAccepted, pushAnswer{builds})
}

// refusal is signature.Refusal against the secret file; an unreadable file
// is logged and refuses (403).
func (h *Webhook) refusal(r *http.Request, body []byte) int {
	header := r.Header.Get(SignatureHeader)
	if header == "" {
		return http.StatusUnauthorized
	}
	key, err := signature.ReadKey(h.SecretFile)
	if err != nil {
		h.Log.Error("reading the webhook secret failed", "file", h.SecretFile, "err", err)
		return http.StatusForbidden
	}
	return signature.Refusal(header, key, body)
}

// enqueue submits a branch-head request per image the push builds. A
// deleted branch, a zero or malformed after SHA builds nothing. A force
// push queues as any push: the key's pending row takes the new SHA, and a
// running build of a SHA no longer on the branch ends superseded by the
// runner's own fence.
func (h *Webhook) enqueue(ctx context.Context, push pushEvent) ([]Enqueued, error) {
	builds := []Enqueued{}
	if push.Deleted || push.After == zeroSHA || !ValidSHA(push.After) {
		return builds, nil
	}
	branch, _ := push.branch()
	for _, img := range h.selectImages(ctx, push) {
		b, _, err := h.Queue.Submit(ctx, pushRequest(img, branch, push))
		if err != nil {
			return nil, err
		}
		builds = append(builds, Enqueued{ID: b.ID, Image: img.Name, Environment: img.Environment})
	}
	return builds, nil
}

// selectImages lists the images push builds: of its repository and
// branch, those without onPush.filePatterns, and those whose patterns
// admit the push's net change (before to after, read from GitHub only
// when an image has patterns). The payload's commit files are not used:
// a merge commit lists every file it brought in, so merging main into a
// branch and the branch back would build images the push did not change.
// When the net change is unknown (a created branch, a failed or truncated
// comparison), every image of the repository and branch is built, logged
// as a warning: a needed build is never left out.
func (h *Webhook) selectImages(ctx context.Context, push pushEvent) []catalog.Image {
	images := pushImages(h.Catalog.Images(), push)
	if !slices.ContainsFunc(images, hasFilePatterns) {
		return images
	}
	files, err := h.netFiles(ctx, push)
	if err != nil {
		h.Log.Warn("the push's changed files are unknown: every image of its branch is queued",
			"repository", push.Repository.FullName, "ref", push.Ref, "after", push.After, "err", err)
		return images
	}
	return admitted(images, files)
}

func (h *Webhook) netFiles(ctx context.Context, push pushEvent) ([]string, error) {
	switch {
	case push.Created || push.Before == zeroSHA:
		return nil, errBranchCreated
	case !ValidSHA(push.Before):
		return nil, errMalformedBefore
	}
	return h.Files.ChangedFiles(ctx, push.Repository.FullName, push.Before, push.After)
}

func pushRequest(img catalog.Image, branch string, push pushEvent) queue.Request {
	name := strings.TrimSpace(push.Pusher.Name)
	if name == "" {
		name = unknownPusher
	}
	return queue.Request{
		ID:    queue.HeadRequestID(PushIDPrefix, img.Name, img.Environment, push.After),
		Image: img.Name, Environment: img.Environment, Kind: store.KindBranchHead,
		Branch: branch, SHA: push.After, RequestedBy: requesterPrefix + name, Source: store.SourcePush,
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
