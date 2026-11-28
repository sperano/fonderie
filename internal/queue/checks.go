package queue

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/sperano/fonderie/internal/store"
)

// checkCompleted is the status of a finished check run.
const checkCompleted = "completed"

// passingConclusions are the conclusions that let a build start.
var passingConclusions = []string{"success", "neutral", "skipped"}

// ready says whether a due row may start; when not, the reason names what
// it waits for. A manual build is always ready. A branch-head build is
// ready when every required check of its image passed on its SHA; a
// catalogue or GitHub error is a reason to wait, not a failure of the tick.
func (s *Scheduler) ready(ctx context.Context, b store.Build) (bool, string, error) {
	if b.Kind != store.KindBranchHead {
		return true, "", nil
	}
	img, err := s.catalog.Lookup(b.Image, b.Environment)
	if err != nil {
		return false, err.Error(), nil
	}
	if img.OnPush == nil || len(img.OnPush.RequiredChecks) == 0 {
		return true, "", nil
	}
	runs, err := s.heads.Checks(ctx, img.Repository, b.SHA)
	if err != nil {
		return false, fmt.Sprintf("reading checks: %v", err), nil
	}
	if problems := checkProblems(img.OnPush.RequiredChecks, runs); len(problems) > 0 {
		return false, "checks not passed: " + strings.Join(problems, ", "), nil
	}
	return true, "", nil
}

// checkProblems lists, in the catalogue's order, every required check that
// is missing, unfinished (its status) or failed (its conclusion).
func checkProblems(required []string, runs []CheckRun) []string {
	var problems []string
	for _, name := range required {
		i := slices.IndexFunc(runs, func(r CheckRun) bool { return r.Name == name })
		switch {
		case i < 0:
			problems = append(problems, name+" missing")
		case runs[i].Status != checkCompleted:
			problems = append(problems, name+" "+runs[i].Status)
		case !slices.Contains(passingConclusions, runs[i].Conclusion):
			problems = append(problems, name+" "+runs[i].Conclusion)
		}
	}
	return problems
}
