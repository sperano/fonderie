package queue

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/store"
)

// checkCompleted is the status of a finished check run.
const checkCompleted = "completed"

// passingConclusions are the conclusions that let a build start.
var passingConclusions = []string{"success", "neutral", "skipped"}

// ReasonChecksUnread is the wait reason of a due branch-head row whose SHA
// changed between Tick's check read and its claim: the next tick reads it.
const ReasonChecksUnread = "checks not read yet"

// commit names the head whose check runs a branch-head row waits on.
type commit struct {
	repository, sha string
}

// checkRead is the answer of one Heads.Checks call.
type checkRead struct {
	runs []CheckRun
	err  error
}

// gate says what a row's start depends on: gated when it waits on the
// required checks of img; otherwise reason is empty when it may start, or
// names why it cannot (a catalogue error). A manual build is never gated.
func (s *Scheduler) gate(b store.Build) (img catalog.Image, gated bool, reason string) {
	if b.Kind != store.KindBranchHead {
		return catalog.Image{}, false, ""
	}
	img, err := s.catalog.Lookup(b.Image, b.Environment)
	if err != nil {
		return catalog.Image{}, false, err.Error()
	}
	if img.OnPush == nil || len(img.OnPush.RequiredChecks) == 0 {
		return img, false, ""
	}
	return img, true, ""
}

// readChecks reads the check runs of every commit once, without holding
// the mutex: Heads is GitHub.
func (s *Scheduler) readChecks(ctx context.Context, commits []commit) map[commit]checkRead {
	reads := map[commit]checkRead{}
	for _, c := range commits {
		if _, ok := reads[c]; ok {
			continue
		}
		runs, err := s.heads.Checks(ctx, c.repository, c.sha)
		reads[c] = checkRead{runs, err}
	}
	return reads
}

// ready says whether a due row may start; when not, the reason names what
// it waits for. A manual build is always ready. A branch-head build is
// ready when every required check of its image passed on its SHA, as
// reads has them; a catalogue or GitHub error is a reason to wait, not a
// failure of the tick.
func (s *Scheduler) ready(b store.Build, reads map[commit]checkRead) (bool, string) {
	img, gated, reason := s.gate(b)
	if !gated {
		return reason == "", reason
	}
	read, ok := reads[commit{img.Repository, b.SHA}]
	switch {
	case !ok:
		return false, ReasonChecksUnread
	case read.err != nil:
		return false, fmt.Sprintf("reading checks: %v", read.err)
	}
	if problem := checksProblem(img.OnPush.RequiredChecks, read.runs); problem != "" {
		return false, problem
	}
	return true, ""
}

// checksProblem says why the required checks have not passed, as
// Hollingsworth's image_build_dispatch.checks_problem does: the first
// non-empty group of missing, unfinished (status not completed) and failed
// (a conclusion not in passingConclusions) required checks, sorted, as
// "<group> required checks: a, b"; empty when every one passed. runs holds
// the latest run per name.
func checksProblem(required []string, runs []CheckRun) string {
	var missing, unfinished, failed []string
	for _, name := range required {
		i := slices.IndexFunc(runs, func(r CheckRun) bool { return r.Name == name })
		switch {
		case i < 0:
			missing = append(missing, name)
		case runs[i].Status != checkCompleted:
			unfinished = append(unfinished, name)
		case !slices.Contains(passingConclusions, runs[i].Conclusion):
			failed = append(failed, name)
		}
	}
	for _, group := range []struct {
		label string
		names []string
	}{{"missing", missing}, {"unfinished", unfinished}, {"failed", failed}} {
		if len(group.names) > 0 {
			slices.Sort(group.names)
			return group.label + " required checks: " + strings.Join(group.names, ", ")
		}
	}
	return ""
}
