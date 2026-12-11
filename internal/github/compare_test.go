package github

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
)

const (
	compareBase = "1111111111111111111111111111111111111111"
	compareHead = "2222222222222222222222222222222222222222"
)

var (
	forwardPath = "/repos/sperano/hollingsworth/compare/" + compareBase + "..." + compareHead
	reversePath = "/repos/sperano/hollingsworth/compare/" + compareHead + "..." + compareBase
)

// filesAtLimit is a file list GitHub may have cut.
func filesAtLimit() []string {
	files := make([]string, CompareFileLimit)
	for i := range files {
		files[i] = "f"
	}
	return files
}

func TestChangedFilesReadsTheComparison(t *testing.T) {
	s := &apiServer{answers: map[string]answer{forwardPath: {http.StatusOK, `{"status": "ahead", "files": [
		{"filename": "b.go"}, {"filename": "a/new.go", "previous_filename": "a/old.go"}, {"filename": "b.go"}]}`}}}
	got, err := newHeads(t, s, staticToken).ChangedFiles(context.Background(), "sperano/hollingsworth", compareBase, compareHead)
	if want := []string{"a/new.go", "a/old.go", "b.go"}; err != nil || !slices.Equal(got, want) {
		t.Fatalf("ChangedFiles = %q, %v; want %q", got, err, want)
	}
	reqs := s.requests()
	if len(reqs) != 1 || reqs[0].URL.RawQuery != "per_page=1" || reqs[0].Header.Get("Authorization") != "Bearer "+testToken {
		t.Fatalf("requests = %v, want one GET %s?per_page=1 with the token", reqs, forwardPath)
	}
}

func TestChangedFilesByStatus(t *testing.T) {
	forwardFiles := `[{"filename": "head-side"}]`
	reverse := answer{http.StatusOK, `{"status": "diverged", "files": [{"filename": "base-side"}]}`}
	tests := []struct {
		status    string
		want      []string
		wantPaths []string
	}{
		{"ahead", []string{"head-side"}, []string{forwardPath}},
		{"identical", []string{"head-side"}, []string{forwardPath}},
		{"behind", []string{"base-side", "head-side"}, []string{forwardPath, reversePath}},
		{"diverged", []string{"base-side", "head-side"}, []string{forwardPath, reversePath}},
	}
	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			s := &apiServer{answers: map[string]answer{
				forwardPath: {http.StatusOK, `{"status": "` + tt.status + `", "files": ` + forwardFiles + `}`},
				reversePath: reverse,
			}}
			got, err := newHeads(t, s, staticToken).ChangedFiles(context.Background(), "sperano/hollingsworth", compareBase, compareHead)
			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("ChangedFiles = %q, %v; want %q", got, err, tt.want)
			}
			var paths []string
			for _, r := range s.requests() {
				paths = append(paths, r.URL.Path)
			}
			if !slices.Equal(paths, tt.wantPaths) {
				t.Fatalf("asked %q, want %q", paths, tt.wantPaths)
			}
		})
	}
}

func TestChangedFilesFails(t *testing.T) {
	atLimit := answer{http.StatusOK, compareBody("diverged", filesAtLimit()...)}
	underLimit := answer{http.StatusOK, compareBody("ahead", filesAtLimit()[1:]...)}
	diverged := answer{http.StatusOK, compareBody("diverged", "x")}
	tests := []struct {
		name             string
		forward, reverse answer
		want             string
		incomplete       bool
	}{
		{"forward at the file limit", atLimit, diverged,
			"github: GET " + forwardPath + ": " + ErrIncompleteDiff.Error(), true},
		{"reverse at the file limit", diverged, atLimit,
			"github: GET " + reversePath + ": " + ErrIncompleteDiff.Error(), true},
		{"forward error", answer{http.StatusNotFound, `{"message":"No common ancestor"}`}, diverged,
			"github: GET " + forwardPath + ": 404 Not Found: No common ancestor", false},
		{"reverse error", diverged, answer{http.StatusInternalServerError, `{}`},
			"github: GET " + reversePath + ": 500 Internal Server Error", false},
		{"unknown status", answer{http.StatusOK, compareBody("sideways", "x")}, diverged,
			`github: comparing ` + compareBase + `...` + compareHead + `: unknown status "sideways"`, false},
		{"undecodable", answer{http.StatusOK, `{"files": 1}`}, diverged,
			"github: GET " + forwardPath + ": decoding the response: json: cannot unmarshal number into Go struct field comparison.files of type []github.compareFile", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &apiServer{answers: map[string]answer{forwardPath: tt.forward, reversePath: tt.reverse}}
			got, err := newHeads(t, s, staticToken).ChangedFiles(context.Background(), "sperano/hollingsworth", compareBase, compareHead)
			if got != nil || errText(err) != tt.want || errors.Is(err, ErrIncompleteDiff) != tt.incomplete {
				t.Fatalf("ChangedFiles = %q, %v; want %q (incomplete %v)", got, err, tt.want, tt.incomplete)
			}
		})
	}
	t.Run("under the file limit, the files", func(t *testing.T) {
		s := &apiServer{answers: map[string]answer{forwardPath: underLimit}}
		got, err := newHeads(t, s, staticToken).ChangedFiles(context.Background(), "sperano/hollingsworth", compareBase, compareHead)
		if err != nil || !slices.Equal(got, []string{"f"}) {
			t.Fatalf("ChangedFiles = %q, %v; want [f]", got, err)
		}
	})
}
