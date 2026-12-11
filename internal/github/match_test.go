package github

import (
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/sperano/fonderie/internal/catalog"
)

// catalogFile is the real rendered catalogue.
const catalogFile = "../catalog/testdata/catalog.json"

func loadCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	cat, err := catalog.LoadFile(catalogFile)
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func TestMatchesFilePaths(t *testing.T) {
	tests := []struct {
		name             string
		files            []string
		include, exclude []string
		want             bool
	}{
		{"no patterns, no files", nil, nil, nil, true},
		{"include, no files", nil, []string{"**"}, nil, false},
		{"include matches", []string{"a/b.go"}, []string{"a/**"}, nil, true},
		{"include misses", []string{"b/a.go"}, []string{"a/**"}, nil, false},
		{"single star stays in a directory", []string{"a/b/c.go"}, []string{"a/*"}, nil, false},
		{"exclude only, a file remains", []string{"docs/x.md", "main.go"}, nil, []string{"docs/**"}, true},
		{"exclude only, all excluded", []string{"docs/x.md"}, nil, []string{"docs/**"}, false},
		{"an excluded file does not hide another included", []string{"a/x.md", "a/y.go"}, []string{"a/**"}, []string{"**/*.md"}, true},
		{"the included file is excluded", []string{"a/x.md", "b/y.go"}, []string{"a/**"}, []string{"**/*.md"}, false},
		{"a malformed glob matches nothing", []string{"a/b"}, []string{"a/[b"}, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := MatchesFilePaths(tt.files, tt.include, tt.exclude); got != tt.want {
				t.Fatalf("MatchesFilePaths(%q, %q, %q) = %v, want %v", tt.files, tt.include, tt.exclude, got, tt.want)
			}
		})
	}
}

// TestCatalogFilePatterns pins every file pattern of the real catalogue:
// one file each glob builds, and the neighbours it must not.
func TestCatalogFilePatterns(t *testing.T) {
	cat := loadCatalog(t)
	tests := []struct {
		image string
		file  string
		want  bool
	}{
		{"devbox", "docker/devbox/Dockerfile", true},
		{"devbox", "docker/devbox/entrypoint.sh", false},
		{"kelos-agent", "docker/kelos-agent/Dockerfile", true},
		{"kelos-agent", "docker/kelos-agent/hooks/pre.sh", true},
		{"kelos-agent", "docker/kelos-agent-extra/Dockerfile", false},
		{"kelos-agent", "helm/kelos/Chart.yaml", true},
		{"kelos-agent", "helm/kelos/templates/x.yaml", false},
		{"kelos-image-builder", "docker/kelos-image-builder/Dockerfile", true},
		{"kelos-image-builder", "docker/kelos-agent/Dockerfile", false},
		{"portal-docs", "portal-docs/docs/index.md", true},
		{"portal-docs", "helm/portal-docs/Chart.yaml", false},
	}
	for _, tt := range tests {
		t.Run(tt.image+" "+tt.file, func(t *testing.T) {
			img, err := cat.Lookup(tt.image, "hollingsworth")
			if err != nil {
				t.Fatal(err)
			}
			fp := img.OnPush.FilePatterns
			if got := MatchesFilePaths([]string{tt.file}, fp.Include, fp.Exclude); got != tt.want {
				t.Fatalf("%s builds on %s: %v, want %v", tt.image, tt.file, got, tt.want)
			}
		})
	}
}

// TestPinCommitsNeverTriggerTheirOwnPushBuild is Hollingsworth's
// image_builds_template_test.py test_pin_commits_never_trigger_their_own_push_build
// on Kelos' globs: a pin PR's merge changes only the pin files, which must
// not rebuild the image (an endless pin loop).
func TestPinCommitsNeverTriggerTheirOwnPushBuild(t *testing.T) {
	cat := loadCatalog(t)
	data, err := os.ReadFile(catalogFile)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]struct {
		Pins []struct {
			File string `json:"file"`
		} `json:"pins"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, img := range cat.Images() {
		if img.Repository != "sperano/hollingsworth" || img.OnPush == nil || len(img.OnPush.FilePatterns.Include) == 0 {
			continue
		}
		var files []string
		for _, p := range raw[img.Name].Pins {
			files = append(files, p.File)
		}
		for _, matched := range admitted([]catalog.Image{img}, files) {
			t.Errorf("a commit of %s's pins %q builds %s", img.Name, files, matched.Name)
		}
		checked++
	}
	// devbox, kelos-agent, kelos-image-builder, portal-docs.
	const filteredImages = 4
	if checked != filteredImages {
		t.Fatalf("checked %d images, want %d: the catalogue changed", checked, filteredImages)
	}
}

func TestPushImagesAreTheRepositoryAndBranchImages(t *testing.T) {
	cat := loadCatalog(t)
	tests := []struct {
		name, ref, repository string
		want                  []string
	}{
		{"every image of the branch, patterns or not", "refs/heads/main", "sperano/hollingsworth",
			[]string{"devbox", "kelos-agent", "kelos-image-builder", "portal-docs"}},
		{"another repository", "refs/heads/main", "sperano/gordon", []string{"gordon"}},
		{"a branch no image builds", "refs/heads/feature", "sperano/hollingsworth", nil},
		{"a tag", "refs/tags/main", "sperano/hollingsworth", nil},
		{"an empty branch", "refs/heads/", "sperano/hollingsworth", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, img := range pushImages(cat.Images(), pushEvent{Ref: tt.ref, Repository: repository{tt.repository}}) {
				got = append(got, img.Name)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("pushImages = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestAdmittedKeepsTheImagesWhosePatternsMatch(t *testing.T) {
	images := pushImages(loadCatalog(t).Images(),
		pushEvent{Ref: "refs/heads/main", Repository: repository{"sperano/hollingsworth"}})
	var got []string
	for _, img := range admitted(images, []string{"portal-docs/docs/x.md", "docker/devbox/Dockerfile"}) {
		got = append(got, img.Name)
	}
	if want := []string{"devbox", "portal-docs"}; !slices.Equal(got, want) {
		t.Fatalf("admitted = %q, want %q", got, want)
	}
}

func TestHasFilePatterns(t *testing.T) {
	for _, tt := range []struct {
		name string
		fp   catalog.FilePatterns
		want bool
	}{
		{"none", catalog.FilePatterns{}, false},
		{"include", catalog.FilePatterns{Include: []string{"a/**"}}, true},
		{"exclude", catalog.FilePatterns{Exclude: []string{"docs/**"}}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			img := catalog.Image{OnPush: &catalog.OnPush{FilePatterns: tt.fp}}
			if got := hasFilePatterns(img); got != tt.want {
				t.Fatalf("hasFilePatterns(%+v) = %v, want %v", tt.fp, got, tt.want)
			}
		})
	}
}
