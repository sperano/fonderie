package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

func TestSubmitCreatesAManualBuild(t *testing.T) {
	h := newAPI(t, nil)
	want(t, h.post(t, submitBody("r1")), http.StatusCreated, queuedTool("r1"))
	b := h.build(t, "r1")
	if b.Kind != store.KindManual || b.Source != store.SourceAPI || b.State != store.StateQueued {
		t.Fatalf("stored %+v, want a queued manual build from the api", b)
	}
}

func TestSubmitOfAKnownIDReturnsTheBuild(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	// Another body under the same id: the build as it is, unchanged.
	again := `{"id": "r1", "image": "web", "environment": "prod", "ref": "dev", "requestedBy": "other"}`
	want(t, h.post(t, again), http.StatusOK, queuedTool("r1"))
	// A known id does not excuse a bad field.
	bad := `{"id": "r1", "image": "nope", "environment": "lab", "ref": "main", "requestedBy": "eric"}`
	wantProblems(t, h.post(t, bad), []string{`image: "nope" is not in the catalogue`})
}

func TestSubmitProblems(t *testing.T) {
	long := func(n int) string { return strings.Repeat("a", n) }
	for _, tc := range []struct {
		name, body string
		problems   []string
	}{
		{"uppercase id", `{"id": "R1", "image": "tool", "environment": "lab", "ref": "main", "requestedBy": "eric"}`,
			[]string{"id: " + store.IDRule}},
		{"id too long", `{"id": "` + long(31) + `", "image": "tool", "environment": "lab", "ref": "main", "requestedBy": "eric"}`,
			[]string{"id: " + store.IDRule}},
		{"unknown image", `{"id": "r1", "image": "nope", "environment": "lab", "ref": "main", "requestedBy": "eric"}`,
			[]string{`image: "nope" is not in the catalogue`}},
		{"wrong environment", `{"id": "r1", "image": "tool", "environment": "prod", "ref": "main", "requestedBy": "eric"}`,
			[]string{`environment: image "tool" is not built for "prod"`}},
		{"two-line ref", `{"id": "r1", "image": "tool", "environment": "lab", "ref": "main\nx", "requestedBy": "eric"}`,
			[]string{"ref: must be a single line, without control characters"}},
		{"ref too long", `{"id": "r1", "image": "tool", "environment": "lab", "ref": "` + long(201) + `", "requestedBy": "eric"}`,
			[]string{"ref: over 200 characters"}},
		{"requestedBy too long", `{"id": "r1", "image": "tool", "environment": "lab", "ref": "main", "requestedBy": "` + long(101) + `"}`,
			[]string{"requestedBy: over 100 characters"}},
		{"everything missing", `{}`, []string{"id: " + store.IDRule, `image: "" is not in the catalogue`,
			"ref: required", "requestedBy: required"}},
		{"not JSON", `id=r1`, []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}},
		{"a number", `{"id": 1}`, []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}},
		{"trailing data", submitBody("r1") + `{}`, []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}},
		{"trailing brace", submitBody("r1") + `}`, []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}},
		{"trailing bracket", submitBody("r1") + " ]", []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newAPI(t, nil)
			rec := h.post(t, tc.body)
			wantProblems(t, rec, tc.problems)
			if _, err := h.sched.Get(context.Background(), "r1"); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("r1 stored after a refused submit: %v", err)
			}
		})
	}
}

func wantProblems(t *testing.T, rec interface {
	Result() *http.Response
}, problems []string) {
	t.Helper()
	r := rec.Result()
	defer r.Body.Close()
	var body problemsJSON
	decode(t, r, &body)
	if r.StatusCode != http.StatusBadRequest || !slices.Equal(body.Problems, problems) {
		t.Fatalf("= %d %q, want 400 %q", r.StatusCode, body.Problems, problems)
	}
}

func TestSubmitAcceptsTheLimits(t *testing.T) {
	h := newAPI(t, nil)
	id := "a" + strings.Repeat("-", store.MaxIDLength-2) + "z"
	ref := strings.Repeat("é", MaxRefLength) // characters, not bytes
	by := strings.Repeat("b", MaxActorLength)
	body := `{"id": "` + id + `", "image": "tool", "environment": "lab", "ref": "` + ref + `", "requestedBy": "` + by + `"}`
	if rec := h.post(t, body); rec.Code != http.StatusCreated {
		t.Fatalf("submit at the limits = %d %s", rec.Code, rec.Body)
	}
	if b := h.build(t, id); b.Ref != ref || b.RequestedBy != by {
		t.Fatalf("stored ref %q by %q", b.Ref, b.RequestedBy)
	}
}

func TestSubmitBodyLimit(t *testing.T) {
	h := newAPI(t, nil)
	base := submitBody("r1")
	fits := base + strings.Repeat(" ", MaxBodyBytes-len(base))
	if rec := h.post(t, fits); rec.Code != http.StatusCreated {
		t.Fatalf("a body of exactly %d bytes = %d %s", MaxBodyBytes, rec.Code, rec.Body)
	}
	over := submitBody("r2") + strings.Repeat(" ", MaxBodyBytes-len(base)+1)
	want(t, h.post(t, over), http.StatusRequestEntityTooLarge, `{"error": "request body over 16384 bytes"}`)
}

func TestSubmitFailureIsAnInternalError(t *testing.T) {
	h := newAPI(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the store refuses a done context
	body := submitBody("r1")
	rec := h.callCtx(t, ctx, http.MethodPost, buildsPath, body, SignatureHeader, sign(testKey, body))
	want(t, rec, http.StatusInternalServerError, `{"error": "internal error"}`)
	if !strings.Contains(h.logs.String(), `"msg":"submitting a build failed","err":"context canceled"`) {
		t.Fatalf("cause not logged: %s", h.logs)
	}
}

func TestGetBuild(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	want(t, h.authed(t, http.MethodGet, buildsPath+"/r1"), http.StatusOK, queuedTool("r1"))
	want(t, h.authed(t, http.MethodGet, buildsPath+"/r2"), http.StatusNotFound, `{"error": "build not found"}`)
}

func TestGetBuildFailureIsAnInternalError(t *testing.T) {
	h := newAPI(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := h.callCtx(t, ctx, http.MethodGet, buildsPath+"/r1", "", "Authorization", "Bearer "+testToken)
	want(t, rec, http.StatusInternalServerError, `{"error": "internal error"}`)
}

func TestCancelAQueuedBuild(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	rec := h.authed(t, http.MethodDelete, buildsPath+"/r1", ActorHeader, "eric@spe.quebec")
	want(t, rec, http.StatusOK, `{"id": "r1", "image": "tool", "environment": "lab", "kind": "manual", "ref": "main",
		"state": "cancelled", "reason": "cancelled", "requestedBy": "eric", "source": "api", "attempt": 1,
		"createdAt": "2026-11-28T12:00:00Z", "finishedAt": "2026-11-28T12:00:00Z", "cancelledBy": "eric@spe.quebec"}`)
	if b := h.build(t, "r1"); b.State != store.StateCancelled || b.CancelledBy != "eric@spe.quebec" {
		t.Fatalf("stored %s by %q", b.State, b.CancelledBy)
	}
}

func TestCancelARunningBuildStopsItsTask(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	rec := h.authed(t, http.MethodDelete, buildsPath+"/r1")
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	if want := []string{queuetest.TaskName("r1", 1)}; !slices.Equal(h.runner.Stopped, want) {
		t.Fatalf("stopped %v, want %v", h.runner.Stopped, want)
	}
	if b := h.build(t, "r1"); b.State != store.StateCancelled || b.CancelledBy != "" {
		t.Fatalf("stored %s by %q, want cancelled by nobody named", b.State, b.CancelledBy)
	}
}

func TestCancelErrors(t *testing.T) {
	h := newAPI(t, nil)
	want(t, h.authed(t, http.MethodDelete, buildsPath+"/r1"), http.StatusNotFound, `{"error": "build not found"}`)
	h.mustSubmit(t, "r1")
	h.finish(t, "r1")
	want(t, h.authed(t, http.MethodDelete, buildsPath+"/r1"), http.StatusConflict,
		`{"error": "not cancellable", "state": "succeeded"}`)
	h.mustSubmit(t, "r2")
	wantProblems(t, h.authed(t, http.MethodDelete, buildsPath+"/r2", ActorHeader, strings.Repeat("x", MaxActorLength+1)),
		[]string{"X-Fonderie-Actor: over 100 characters"})
	wantProblems(t, h.authed(t, http.MethodDelete, buildsPath+"/r2", ActorHeader, "eric\tx"),
		[]string{"X-Fonderie-Actor: must be a single line, without control characters"})
	wantProblems(t, h.authed(t, http.MethodDelete, buildsPath+"/r2", ActorHeader, "eric\xff"),
		[]string{"X-Fonderie-Actor: not UTF-8"})
	if b := h.build(t, "r2"); b.State != store.StateQueued {
		t.Fatalf("r2 is %s after refused cancels, want queued", b.State)
	}
}

func TestCancelFailingToStopIsAnInternalError(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	h.runner.StopErr = errors.New("apiserver down")
	want(t, h.authed(t, http.MethodDelete, buildsPath+"/r1"), http.StatusInternalServerError, `{"error": "internal error"}`)
	if b := h.build(t, "r1"); b.State != store.StateRunning {
		t.Fatalf("r1 is %s, want still running", b.State)
	}
}

func TestQueues(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	h.finish(t, "r1")
	h.mustSubmit(t, "r2")
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	h.mustSubmit(t, "r3")
	want(t, h.authed(t, http.MethodGet, "/api/v1/queues"), http.StatusOK, `{"generatedAt": "2026-11-28T12:00:00Z", "queues": [
		{"image": "tool", "environment": "lab",
		 "running": {"id": "r2", "image": "tool", "environment": "lab", "kind": "manual", "ref": "main",
			"state": "running", "requestedBy": "eric", "source": "api", "attempt": 1,
			"taskName": "img-r2-1", "createdAt": "2026-11-28T12:00:00Z", "startedAt": "2026-11-28T12:00:00Z"},
		 "pending": [`+queuedTool("r3")+`],
		 "finished": [{"id": "r1", "image": "tool", "environment": "lab", "kind": "manual", "ref": "main",
			"state": "succeeded", "requestedBy": "eric", "source": "api", "attempt": 1,
			"taskName": "img-r1-1", "createdAt": "2026-11-28T12:00:00Z",
			"startedAt": "2026-11-28T12:00:00Z", "finishedAt": "2026-11-28T12:00:00Z"}]},
		{"image": "web", "environment": "prod", "running": null, "pending": [], "finished": []}]}`)
}

func TestQueuesFailureIsAnInternalError(t *testing.T) {
	h := newAPI(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := h.callCtx(t, ctx, http.MethodGet, "/api/v1/queues", "", "Authorization", "Bearer "+testToken)
	want(t, rec, http.StatusInternalServerError, `{"error": "internal error"}`)
}

func TestGetBuildShowsTheQuietWindowUntilItEnds(t *testing.T) {
	h := newAPI(t, nil)
	// p1 queues behind the running r0, so it waits the quiet window.
	r0 := `{"id": "r0", "image": "web", "environment": "prod", "ref": "main", "requestedBy": "eric"}`
	if rec := h.post(t, r0); rec.Code != http.StatusCreated {
		t.Fatalf("submit r0 = %d %s", rec.Code, rec.Body)
	}
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	_, _, err := h.sched.Submit(context.Background(), queue.Request{
		ID: "p1", Image: "web", Environment: "prod", Kind: store.KindBranchHead,
		Branch: "main", SHA: "abc123", RequestedBy: "github", Source: store.SourcePush,
	})
	if err != nil {
		t.Fatal(err)
	}
	pushed := func(reason string) string {
		return `{"id": "p1", "image": "web", "environment": "prod", "kind": "branch-head", "ref": "abc123",
			"branch": "main", "sha": "abc123", "state": "queued", ` + reason + `"requestedBy": "github",
			"source": "push", "attempt": 1, "createdAt": "2026-11-28T12:00:00Z",
			"notBefore": "2026-11-28T12:05:00Z", "firstSeenAt": "2026-11-28T12:00:00Z"}`
	}
	want(t, h.authed(t, http.MethodGet, buildsPath+"/p1"), http.StatusOK,
		pushed(`"reason": "quiet window until 2026-11-28T12:05:00Z", `))
	h.clock.Advance(catalog.DefaultQuietSeconds * time.Second)
	want(t, h.authed(t, http.MethodGet, buildsPath+"/p1"), http.StatusOK, pushed(""))
}

// runningWithLinks is an API with testLinks whose build r1 runs.
func runningWithLinks(t *testing.T) *apiHarness {
	t.Helper()
	h := newAPI(t, func(o *Options) { o.Links = testLinks })
	h.mustSubmit(t, "r1")
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	return h
}

// wantR1Links checks that b carries the links of r1's first Task.
func wantR1Links(t *testing.T, where string, b *buildJSON) {
	t.Helper()
	want := linksJSON{
		Lucarne: "https://lucarne.example/runs/homelab/kelos-agents/" + queuetest.TaskUID("r1", 1),
		Sillage: "https://sillage.example/open?url=kelos-agents%2F" + queuetest.TaskName("r1", 1),
	}
	if b == nil || b.Links == nil || *b.Links != want {
		t.Fatalf("%s: build = %+v, want links %+v", where, b, want)
	}
}

// toolLabRunning is the running build of snap's tool/lab queue.
func toolLabRunning(t *testing.T, snap snapshotJSON) *buildJSON {
	t.Helper()
	for _, q := range snap.Queues {
		if q.Image == "tool" && q.Environment == "lab" {
			return q.Running
		}
	}
	t.Fatalf("queues = %+v, want a tool/lab queue", snap.Queues)
	return nil
}

func decodeBuild(t *testing.T, rec *httptest.ResponseRecorder) *buildJSON {
	t.Helper()
	var b buildJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestGetBuildLinksARunningBuildsTask(t *testing.T) {
	h := runningWithLinks(t)
	wantR1Links(t, "get", decodeBuild(t, h.authed(t, http.MethodGet, buildsPath+"/r1")))
}

func TestSubmitOfARunningIDLinksItsTask(t *testing.T) {
	h := runningWithLinks(t)
	rec := h.post(t, submitBody("r1"))
	if rec.Code != http.StatusOK {
		t.Fatalf("submit = %d %s", rec.Code, rec.Body)
	}
	wantR1Links(t, "submit", decodeBuild(t, rec))
}

func TestCancelOfARunningBuildLinksItsTask(t *testing.T) {
	h := runningWithLinks(t)
	rec := h.authed(t, http.MethodDelete, buildsPath+"/r1")
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	wantR1Links(t, "cancel", decodeBuild(t, rec))
}

func TestQueuesLinkTheRunningBuildsTask(t *testing.T) {
	h := runningWithLinks(t)
	var snap snapshotJSON
	if err := json.Unmarshal(h.authed(t, http.MethodGet, "/api/v1/queues").Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	wantR1Links(t, "queues", toolLabRunning(t, snap))
}
