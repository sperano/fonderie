package github

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"

	"github.com/sperano/fonderie/internal/queue"
)

// checkRunPageSize is the one page of check runs read per commit, as
// Hollingsworth's image_build_dispatch.CHECK_RUN_PAGE_SIZE.
const checkRunPageSize = 100

// shaPattern is a full commit SHA, as GitHub writes it.
var shaPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// ValidSHA reports whether s is a full lowercase commit SHA.
func ValidSHA(s string) bool { return shaPattern.MatchString(s) }

// Heads is queue.Heads, and the reconcile ticker's branch heads, on the
// REST API.
type Heads struct {
	client *Client
}

// NewHeads reads through client.
func NewHeads(client *Client) *Heads { return &Heads{client: client} }

// BranchHead returns the SHA at the head of branch: GET
// /repos/{repository}/branches/{branch}, field commit.sha.
func (h *Heads) BranchHead(ctx context.Context, repository, branch string) (string, error) {
	var out struct {
		Commit struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}
	path := repoPath(repository) + "/branches/" + url.PathEscape(branch)
	if err := h.client.get(ctx, path, nil, &out); err != nil {
		return "", err
	}
	if !ValidSHA(out.Commit.SHA) {
		return "", fmt.Errorf("github: GET %s: commit.sha %q is not a commit SHA", path, out.Commit.SHA)
	}
	return out.Commit.SHA, nil
}

// checkRun is the part of a check run Checks reads.
type checkRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// Checks returns the latest check run of each name on sha: GET
// /repos/{repository}/commits/{sha}/check-runs?per_page=100, one page.
// The latest is the highest id (a re-run is a new run with a higher id),
// as Hollingsworth's image_build_dispatch.latest_check_runs keeps it; the
// runs come in the order of their first appearance.
func (h *Heads) Checks(ctx context.Context, repository, sha string) ([]queue.CheckRun, error) {
	var out struct {
		CheckRuns []checkRun `json:"check_runs"`
	}
	path := repoPath(repository) + "/commits/" + url.PathEscape(sha) + "/check-runs"
	query := url.Values{"per_page": {strconv.Itoa(checkRunPageSize)}}
	if err := h.client.get(ctx, path, query, &out); err != nil {
		return nil, err
	}
	return latestRuns(out.CheckRuns), nil
}

func latestRuns(runs []checkRun) []queue.CheckRun {
	index := map[string]int{}
	var latest []checkRun
	for _, r := range runs {
		if r.Name == "" {
			continue
		}
		i, ok := index[r.Name]
		switch {
		case !ok:
			index[r.Name] = len(latest)
			latest = append(latest, r)
		case r.ID > latest[i].ID:
			latest[i] = r
		}
	}
	out := make([]queue.CheckRun, len(latest))
	for i, r := range latest {
		out[i] = queue.CheckRun{Name: r.Name, Status: r.Status, Conclusion: r.Conclusion}
	}
	return out
}
