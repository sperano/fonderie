package github

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
)

const (
	// CompareFileLimit is how many files GitHub lists in a comparison at
	// most: a comparison listing that many may have left some out.
	CompareFileLimit = 300
	// compareCommitPageSize is the commits read per comparison: the files
	// come whole on the first page, whatever its size, and the commits
	// are not read.
	compareCommitPageSize = 1

	// The comparison's status: where head stands relative to base.
	compareAhead     = "ahead"
	compareIdentical = "identical"
	compareBehind    = "behind"
	compareDiverged  = "diverged"
)

// ErrIncompleteDiff is a comparison listing CompareFileLimit files.
var ErrIncompleteDiff = errors.New("the comparison lists GitHub's maximum of files")

// comparison is the part of a compare answer ChangedFiles reads.
type comparison struct {
	Status string        `json:"status"`
	Files  []compareFile `json:"files"`
}

type compareFile struct {
	Filename         string `json:"filename"`
	PreviousFilename string `json:"previous_filename"`
}

// names lists every file of c, a renamed file under both its names.
func (c comparison) names() []string {
	var out []string
	for _, f := range c.Files {
		out = append(out, f.Filename)
		if f.PreviousFilename != "" {
			out = append(out, f.PreviousFilename)
		}
	}
	return out
}

// ChangedFiles returns, sorted and once each, the files whose content
// differs between base and head, a renamed file under both names: GET
// /repos/{repository}/compare/{base}...{head}, which diffs head against
// the merge base. When head is ahead of base (or the same commit), that
// is base itself; when head is behind base or diverged from it (a force
// push), it also reads the reverse comparison: a file that differs
// between base and head differs from their merge base in one of them.
// A comparison listing CompareFileLimit files fails with
// ErrIncompleteDiff.
func (h *Heads) ChangedFiles(ctx context.Context, repository, base, head string) ([]string, error) {
	forward, err := h.compare(ctx, repository, base, head)
	if err != nil {
		return nil, err
	}
	files := forward.names()
	switch forward.Status {
	case compareAhead, compareIdentical:
	case compareBehind, compareDiverged:
		reverse, err := h.compare(ctx, repository, head, base)
		if err != nil {
			return nil, err
		}
		files = append(files, reverse.names()...)
	default:
		return nil, fmt.Errorf("github: comparing %s...%s: unknown status %q", base, head, forward.Status)
	}
	slices.Sort(files)
	return slices.Compact(files), nil
}

func (h *Heads) compare(ctx context.Context, repository, base, head string) (comparison, error) {
	var out comparison
	path := repoPath(repository) + "/compare/" + url.PathEscape(base) + "..." + url.PathEscape(head)
	query := url.Values{"per_page": {strconv.Itoa(compareCommitPageSize)}}
	if err := h.client.get(ctx, path, query, &out); err != nil {
		return comparison{}, err
	}
	if len(out.Files) >= CompareFileLimit {
		return comparison{}, fmt.Errorf("github: GET %s: %w", path, ErrIncompleteDiff)
	}
	return out, nil
}
