package github

import (
	"slices"
	"strings"

	"github.com/bmatcuk/doublestar/v4"

	"github.com/sperano/fonderie/internal/catalog"
)

// branchRefPrefix starts the ref of a branch push.
const branchRefPrefix = "refs/heads/"

// pushEvent is the part of a GitHub push payload the webhook reads. Its
// commits' files are not read: a merge lists the files it brought in from
// the other branch, not the push's net change (see Webhook.selectImages).
type pushEvent struct {
	Ref        string     `json:"ref"`
	Before     string     `json:"before"`
	After      string     `json:"after"`
	Created    bool       `json:"created"`
	Deleted    bool       `json:"deleted"`
	Repository repository `json:"repository"`
	Pusher     pusher     `json:"pusher"`
}

type repository struct {
	FullName string `json:"full_name"`
}

type pusher struct {
	Name string `json:"name"`
}

// branch is the pushed branch; false for a tag or another ref.
func (p pushEvent) branch() (string, bool) {
	b, ok := strings.CutPrefix(p.Ref, branchRefPrefix)
	return b, ok && b != ""
}

// pushImages lists, in the catalogue's order, the images a push to p's
// branch may build: its repository and a branch of their onPush.branches,
// whatever their onPush.filePatterns.
func pushImages(images []catalog.Image, p pushEvent) []catalog.Image {
	branch, ok := p.branch()
	if !ok {
		return nil
	}
	var out []catalog.Image
	for _, img := range images {
		if img.OnPush != nil && img.Repository == p.Repository.FullName &&
			slices.Contains(img.OnPush.Branches, branch) {
			out = append(out, img)
		}
	}
	return out
}

// hasFilePatterns reports whether img's push builds depend on the changed
// files. img must have onPush.
func hasFilePatterns(img catalog.Image) bool {
	fp := img.OnPush.FilePatterns
	return len(fp.Include) > 0 || len(fp.Exclude) > 0
}

// admitted keeps, in order, the images whose onPush.filePatterns admit
// files. images must have onPush.
func admitted(images []catalog.Image, files []string) []catalog.Image {
	var out []catalog.Image
	for _, img := range images {
		fp := img.OnPush.FilePatterns
		if MatchesFilePaths(files, fp.Include, fp.Exclude) {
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
