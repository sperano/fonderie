package github

import (
	"slices"
	"strings"

	"github.com/bmatcuk/doublestar/v4"

	"github.com/sperano/fonderie/internal/catalog"
)

// branchRefPrefix starts the ref of a branch push.
const branchRefPrefix = "refs/heads/"

// pushEvent is the part of a GitHub push payload the webhook reads.
type pushEvent struct {
	Ref        string       `json:"ref"`
	After      string       `json:"after"`
	Deleted    bool         `json:"deleted"`
	Repository repository   `json:"repository"`
	Pusher     pusher       `json:"pusher"`
	Commits    []pushCommit `json:"commits"`
	HeadCommit *pushCommit  `json:"head_commit"`
}

type repository struct {
	FullName string `json:"full_name"`
}

type pusher struct {
	Name string `json:"name"`
}

type pushCommit struct {
	Added    []string `json:"added"`
	Modified []string `json:"modified"`
	Removed  []string `json:"removed"`
}

// branch is the pushed branch; false for a tag or another ref.
func (p pushEvent) branch() (string, bool) {
	b, ok := strings.CutPrefix(p.Ref, branchRefPrefix)
	return b, ok && b != ""
}

// changedFiles lists the files the push added, modified or removed, once
// each, sorted: every commit's and head_commit's (GitHub truncates
// commits, head_commit is always the pushed head).
func (p pushEvent) changedFiles() []string {
	var files []string
	commits := p.Commits
	if p.HeadCommit != nil {
		commits = append(slices.Clip(commits), *p.HeadCommit)
	}
	for _, c := range commits {
		files = append(files, c.Added...)
		files = append(files, c.Modified...)
		files = append(files, c.Removed...)
	}
	slices.Sort(files)
	return slices.Compact(files)
}

// matchingImages lists, in the catalogue's order, the images p builds: its
// repository, a branch of their onPush.branches, and changed files their
// onPush.filePatterns admit.
func matchingImages(images []catalog.Image, p pushEvent) []catalog.Image {
	branch, ok := p.branch()
	if !ok {
		return nil
	}
	files := p.changedFiles()
	var out []catalog.Image
	for _, img := range images {
		if img.OnPush == nil || img.Repository != p.Repository.FullName ||
			!slices.Contains(img.OnPush.Branches, branch) {
			continue
		}
		if MatchesFilePaths(files, img.OnPush.FilePatterns.Include, img.OnPush.FilePatterns.Exclude) {
			out = append(out, img)
		}
	}
	return out
}

// MatchesFilePaths is Kelos' filePatterns rule (kelos internal/source
// MatchesFilePaths), with its doublestar globs: without patterns every
// push passes; otherwise the files matching an exclude glob are removed,
// and a push passes when a file remains and, with include globs, a
// remaining file matches one.
func MatchesFilePaths(files, include, exclude []string) bool {
	if len(include) == 0 && len(exclude) == 0 {
		return true
	}
	remaining := slices.DeleteFunc(slices.Clone(files), func(f string) bool { return matchesAny(exclude, f) })
	if len(remaining) == 0 {
		return false
	}
	if len(include) == 0 {
		return true
	}
	return slices.ContainsFunc(remaining, func(f string) bool { return matchesAny(include, f) })
}

// matchesAny reports whether file matches one of globs; a malformed glob
// matches nothing, as in Kelos.
func matchesAny(globs []string, file string) bool {
	return slices.ContainsFunc(globs, func(g string) bool {
		ok, _ := doublestar.Match(g, file)
		return ok
	})
}
