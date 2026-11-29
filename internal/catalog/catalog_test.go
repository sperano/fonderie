package catalog

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const testdataFile = "testdata/catalog.json"

func loadTestdata(t *testing.T) *Catalog {
	t.Helper()
	c, err := LoadFile(testdataFile)
	if err != nil {
		t.Fatalf("LoadFile(%s): %v", testdataFile, err)
	}
	return c
}

func TestLoadFileReadsTheRenderedCatalogue(t *testing.T) {
	c := loadTestdata(t)
	want := []string{
		"devbox", "gordon", "kelos-agent", "kelos-image-builder", "lucarne",
		"maurice-web", "portal-docs", "puckdb", "sillage", "vigie",
	}
	if got := c.Names(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

func TestImagesListsEveryEntryByName(t *testing.T) {
	c := loadTestdata(t)
	images := c.Images()
	var names []string
	for _, img := range images {
		names = append(names, img.Name)
		if looked, err := c.Lookup(img.Name, img.Environment); err != nil || !reflect.DeepEqual(looked, img) {
			t.Errorf("Images() entry %s differs from Lookup: %v", img.Name, err)
		}
	}
	if !reflect.DeepEqual(names, c.Names()) {
		t.Fatalf("Images() names = %v, want %v", names, c.Names())
	}
}

func TestLoadFileTypesACoalescingImageWithChecks(t *testing.T) {
	img, err := loadTestdata(t).Lookup("vigie", "hollingsworth")
	if err != nil {
		t.Fatal(err)
	}
	want := Image{
		Name:        "vigie",
		Repository:  "sperano/vigie",
		Environment: "hollingsworth",
		Branches:    []string{"main"},
		Platforms:   []string{"linux/amd64", "linux/arm64"},
		OnPush: &OnPush{
			Branches:       []string{"main"},
			Coalesce:       true,
			RequiredChecks: []string{"check", "web"},
			QuietSeconds:   DefaultQuietSeconds,
			MaxWaitSeconds: DefaultMaxWaitSeconds,
			MaxAttempts:    DefaultMaxAttempts,
		},
	}
	if !reflect.DeepEqual(img, want) {
		t.Fatalf("vigie = %+v (onPush %+v), want %+v (onPush %+v)", img, *img.OnPush, want, *want.OnPush)
	}
}

func TestLoadFileTypesFilePatterns(t *testing.T) {
	img, err := loadTestdata(t).Lookup("portal-docs", "hollingsworth")
	if err != nil {
		t.Fatal(err)
	}
	want := FilePatterns{Include: []string{"portal-docs/**"}}
	if !reflect.DeepEqual(img.OnPush.FilePatterns, want) || img.OnPush.Coalesce {
		t.Fatalf("portal-docs onPush = %+v, want filePatterns %+v and no coalesce", *img.OnPush, want)
	}
}

func TestLoadKeepsExplicitTimings(t *testing.T) {
	c, err := Load(catalogueWith(t, func(e map[string]any) {
		e["onPush"] = map[string]any{
			"branches": []string{"main"}, "quietSeconds": 10, "maxWaitSeconds": 20, "maxAttempts": 1,
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	img, err := c.Lookup("sample", "hollingsworth")
	if err != nil {
		t.Fatal(err)
	}
	got := [3]int{img.OnPush.QuietSeconds, img.OnPush.MaxWaitSeconds, img.OnPush.MaxAttempts}
	if got != [3]int{10, 20, 1} {
		t.Fatalf("timings = %v, want [10 20 1]", got)
	}
}

func TestLoadLeavesOnPushNilWithoutIt(t *testing.T) {
	c, err := Load(catalogueWith(t, func(map[string]any) {}))
	if err != nil {
		t.Fatal(err)
	}
	img, err := c.Lookup("sample", "hollingsworth")
	if err != nil {
		t.Fatal(err)
	}
	if img.OnPush != nil {
		t.Fatalf("OnPush = %+v, want nil", *img.OnPush)
	}
}

func TestLoadNamesTheFirstInvalidImageInNameOrder(t *testing.T) {
	const invalidImages = 10
	entries := make(map[string]any, invalidImages)
	for i := range invalidImages {
		e := sample()
		e["repository"] = "no-slash"
		entries[string(rune('a'+i))] = e
	}
	data, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Load(data)
	if err == nil || !strings.HasPrefix(err.Error(), `catalogue: image "a": `) {
		t.Fatalf("err = %v, want it to name image a", err)
	}
}

func TestLookupRefusesUnknownImage(t *testing.T) {
	_, err := loadTestdata(t).Lookup("nope", "hollingsworth")
	if !errors.Is(err, ErrUnknownImage) || err.Error() != `unknown image "nope"` {
		t.Fatalf("err = %v, want ErrUnknownImage naming nope", err)
	}
}

func TestLookupRefusesWrongEnvironment(t *testing.T) {
	_, err := loadTestdata(t).Lookup("vigie", "staging")
	want := `wrong environment: image "vigie" is built for "hollingsworth", not "staging"`
	if !errors.Is(err, ErrWrongEnvironment) || err.Error() != want {
		t.Fatalf("err = %v, want %q", err, want)
	}
}

func TestLoadFileMissing(t *testing.T) {
	_, err := LoadFile(filepath.Join(t.TempDir(), "absent.json"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want os.ErrNotExist", err)
	}
}

// sample is a minimal valid entry; each invalid case below breaks one rule.
func sample() map[string]any {
	return map[string]any{
		"repository":  "sperano/sample",
		"environment": "hollingsworth",
		"branches":    []any{"main"},
		"platforms":   []any{"linux/amd64"},
		"pins":        []any{map[string]any{"file": "x.yaml", "line": "tag:"}},
	}
}

func catalogueWith(t *testing.T, edit func(map[string]any)) []byte {
	t.Helper()
	e := sample()
	edit(e)
	data, err := json.Marshal(map[string]any{"sample": e})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func onPush(fields map[string]any) func(map[string]any) {
	return func(e map[string]any) {
		p := map[string]any{"branches": []any{"main"}}
		for k, v := range fields {
			p[k] = v
		}
		e["onPush"] = p
	}
}

func TestLoadRefusesInvalidEntries(t *testing.T) {
	const prefix = `catalogue: image "sample": `
	cases := []struct {
		name string
		edit func(map[string]any)
		want string
	}{
		{"repository missing", func(e map[string]any) { delete(e, "repository") }, `repository "" is not owner/name`},
		{"repository not owner/name", func(e map[string]any) { e["repository"] = "sample" }, `repository "sample" is not owner/name`},
		{"environment missing", func(e map[string]any) { delete(e, "environment") }, `environment "" must be [a-z0-9-], at most 20 characters`},
		{"environment invalid", func(e map[string]any) { e["environment"] = "Prod" }, `environment "Prod" must be [a-z0-9-], at most 20 characters`},
		{"branches empty", func(e map[string]any) { e["branches"] = []any{} }, "branches is empty"},
		{"branch invalid", func(e map[string]any) { e["branches"] = []any{"-x"} }, `branch "-x" is not a valid branch name`},
		{"branch with ..", func(e map[string]any) { e["branches"] = []any{"a..b"} }, `branch "a..b" is not a valid branch name`},
		{"platforms empty", func(e map[string]any) { delete(e, "platforms") }, "platforms is empty"},
		{"platform unknown", func(e map[string]any) { e["platforms"] = []any{"linux/s390x"} }, `platform "linux/s390x" is neither linux/amd64 nor linux/arm64`},
		{"onPush branches empty", func(e map[string]any) { e["onPush"] = map[string]any{"coalesce": true} }, "onPush.branches is empty"},
		{"onPush branch not allowed", onPush(map[string]any{"branches": []any{"dev"}}), `onPush branch "dev" is not one of branches`},
		{"required check empty", onPush(map[string]any{"requiredChecks": []any{""}}), "onPush.requiredChecks: every entry must be a non-empty single line"},
		{"required check multiline", onPush(map[string]any{"requiredChecks": []any{"a\nb"}}), "onPush.requiredChecks: every entry must be a non-empty single line"},
		{"include pattern empty", onPush(map[string]any{"filePatterns": map[string]any{"include": []any{" "}}}), "onPush.filePatterns.include: every entry must be a non-empty single line"},
		{"exclude pattern empty", onPush(map[string]any{"filePatterns": map[string]any{"exclude": []any{""}}}), "onPush.filePatterns.exclude: every entry must be a non-empty single line"},
		{"include pattern not a glob", onPush(map[string]any{"filePatterns": map[string]any{"include": []any{"docker/[x"}}}), `onPush.filePatterns.include: "docker/[x" is not a valid glob`},
		{"exclude pattern not a glob", onPush(map[string]any{"filePatterns": map[string]any{"exclude": []any{"a/{b"}}}), `onPush.filePatterns.exclude: "a/{b" is not a valid glob`},
		{"quietSeconds negative", onPush(map[string]any{"quietSeconds": -1}), "onPush.quietSeconds -1 is negative"},
		{"maxWaitSeconds negative", onPush(map[string]any{"maxWaitSeconds": -1}), "onPush.maxWaitSeconds -1 is negative"},
		{"maxAttempts negative", onPush(map[string]any{"maxAttempts": -1}), "onPush.maxAttempts -1 is negative"},
		{"maxWait below quiet", onPush(map[string]any{"quietSeconds": 60, "maxWaitSeconds": 30}), "onPush.maxWaitSeconds 30 is shorter than quietSeconds 60"},
		{"maxWait below default quiet", onPush(map[string]any{"maxWaitSeconds": 30}), "onPush.maxWaitSeconds 30 is shorter than quietSeconds 300"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(catalogueWith(t, tc.edit))
			if err == nil || err.Error() != prefix+tc.want {
				t.Fatalf("err = %v, want %q", err, prefix+tc.want)
			}
		})
	}
}

func TestLoadRefusesInvalidNames(t *testing.T) {
	for _, name := range []string{"Upper", "-lead", "trail-", strings.Repeat("a", 21)} {
		data, _ := json.Marshal(map[string]any{name: sample()})
		_, err := Load(data)
		want := "catalogue: image \"" + name + "\": name must be [a-z0-9-], at most 20 characters, not starting or ending with -"
		if err == nil || err.Error() != want {
			t.Errorf("name %q: err = %v, want %q", name, err, want)
		}
	}
}

func TestLoadRefusesInvalidDocuments(t *testing.T) {
	cases := []struct{ name, doc, want string }{
		{"null", `null`, "catalogue: not a JSON object of images"},
		{"empty", `{}`, "catalogue: no images"},
		{"entry not an object", `{"sample": []}`, `catalogue: image "sample": entry is not a JSON object`},
		{"entry null", `{"sample": null}`, `catalogue: image "sample": entry is not a JSON object`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load([]byte(tc.doc))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// The decoder's own errors stay inspectable: a type or syntax error is
// wrapped, not flattened (their text is encoding/json's, not asserted).
func TestLoadWrapsDecodeErrors(t *testing.T) {
	var typeErr *json.UnmarshalTypeError
	if _, err := Load([]byte(`[]`)); !errors.As(err, &typeErr) || !strings.HasPrefix(err.Error(), "catalogue: not a JSON object of images: ") {
		t.Errorf("array: err = %v, want a wrapped *json.UnmarshalTypeError", err)
	}
	var syntaxErr *json.SyntaxError
	if _, err := Load([]byte(`{`)); !errors.As(err, &syntaxErr) {
		t.Errorf("truncated: err = %v, want a wrapped *json.SyntaxError", err)
	}
	bad := catalogueWith(t, func(e map[string]any) { e["branches"] = "main" })
	if _, err := Load(bad); !errors.As(err, &typeErr) || !strings.HasPrefix(err.Error(), `catalogue: image "sample": `) {
		t.Errorf("branches a string: err = %v, want a wrapped *json.UnmarshalTypeError naming sample", err)
	}
}
