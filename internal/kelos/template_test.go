package kelos

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/sperano/fonderie/internal/store"
)

var update = flag.Bool("update", false, "rewrite the golden files")

const (
	testNamespace    = "kelos-agents"
	templateFile     = "testdata/task-template.json"
	goldenFile       = "testdata/task.golden.json"
	templateDeadline = 14400 * time.Second
)

func loadTestTemplate(t *testing.T) *Template {
	t.Helper()
	tmpl, err := LoadTemplate(templateFile, testNamespace)
	if err != nil {
		t.Fatal(err)
	}
	return tmpl
}

func sampleBuild() store.Build {
	return store.Build{ID: "push-0123456789ab", Image: "puckdb", Environment: "production",
		Kind: store.KindBranchHead, Ref: "main", Branch: "main",
		SHA: "0123456789abcdef0123456789abcdef01234567", Attempt: 1}
}

func TestLoadTemplateReadsTheDeadline(t *testing.T) {
	if got := loadTestTemplate(t).Deadline; got != templateDeadline {
		t.Fatalf("Deadline = %v, want %v", got, templateDeadline)
	}
}

func TestLoadTemplateMissingFile(t *testing.T) {
	_, err := LoadTemplate(filepath.Join(t.TempDir(), "none.json"), testNamespace)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err = %v, want os.ErrNotExist", err)
	}
}

func TestRenderMatchesTheGoldenTask(t *testing.T) {
	obj, err := loadTestTemplate(t).Render(sampleBuild())
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.MarshalIndent(obj.Object, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	if *update {
		if err := os.WriteFile(goldenFile, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(goldenFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("rendered Task differs from %s (go test -update rewrites it):\n%s", goldenFile, got)
	}
}

func TestRenderKeepsTheTemplateLabels(t *testing.T) {
	obj, err := loadTestTemplate(t).Render(sampleBuild())
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"kelos.spe.quebec/profile":     "image-build-runner",
		"kelos.spe.quebec/mode":        "model-free",
		"image-build.spe.quebec/image": "puckdb",
		LabelBuild:                     "push-0123456789ab",
		LabelImage:                     "puckdb",
		LabelAttempt:                   "1",
	}
	got := obj.GetLabels()
	if len(got) != len(want) {
		t.Fatalf("labels = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %s = %q, want %q", k, got[k], v)
		}
	}
	pod, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "worker", "podOverrides", "labels")
	if pod["image-build.spe.quebec/runner"] != "true" {
		t.Errorf("pod labels = %v, want the runner label kept", pod)
	}
}

func TestRenderUsesTheRefWithoutASHA(t *testing.T) {
	b := sampleBuild()
	b.Kind, b.SHA, b.Ref = store.KindManual, "", "fedcba9876543210fedcba9876543210fedcba98"
	obj, err := loadTestTemplate(t).Render(b)
	if err != nil {
		t.Fatal(err)
	}
	if p := prompt(t, obj.Object); !strings.Contains(p, "\nref: "+b.Ref+"\n") {
		t.Fatalf("prompt = %q, want ref %s", p, b.Ref)
	}
}

// TestRenderEscapesTheFieldsForJSON feeds the free-text fields a JSON
// injection; the request id and image must make a DNS label (TaskName).
func TestRenderEscapesTheFieldsForJSON(t *testing.T) {
	const injection = `", "injected": "x` + "\n"
	b := sampleBuild()
	b.SHA, b.Ref, b.Environment = "", "main"+injection, "production"+injection
	obj, err := loadTestTemplate(t).Render(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := obj.Object["spec"].(map[string]any)["injected"]; ok {
		t.Fatal("a field injected a spec field")
	}
	p := prompt(t, obj.Object)
	for field, v := range map[string]string{"ref": b.Ref, "environment": b.Environment} {
		if !strings.Contains(p, "\n"+field+": "+v+"\n") {
			t.Errorf("prompt = %q, want the %s verbatim", p, field)
		}
	}
}

func prompt(t *testing.T, obj map[string]any) string {
	t.Helper()
	p, ok := obj["spec"].(map[string]any)["prompt"].(string)
	if !ok {
		t.Fatalf("no spec.prompt in %v", obj)
	}
	return p
}

const validWorker = `"spec": {"worker": {"type": "opencode", "podOverrides": {"activeDeadlineSeconds": 600}}}`

func TestParseTemplateAcceptsTheFiveFields(t *testing.T) {
	src := `{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "metadata": {"namespace": "kelos-agents"},
	"spec": {"prompt": "{{.Request}} {{.Image}} {{.Environment}} {{.Ref}} {{.Attempt}}",
	"worker": {"type": "opencode", "podOverrides": {"activeDeadlineSeconds": 600}}}}`
	tmpl, err := ParseTemplate([]byte(src), testNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if tmpl.Deadline != 600*time.Second {
		t.Fatalf("Deadline = %v, want 10m", tmpl.Deadline)
	}
}

func TestParseTemplateAcceptsTheLargestDeadline(t *testing.T) {
	src := fmt.Sprintf(`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"podOverrides": {"activeDeadlineSeconds": %d}}}}`,
		int64(maxDeadlineSeconds))
	tmpl, err := ParseTemplate([]byte(src), testNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if limit := tmpl.Deadline + TaskGrace; limit <= 0 {
		t.Fatalf("Deadline + TaskGrace = %v, want no overflow", limit)
	}
}

func TestParseTemplateRefuses(t *testing.T) {
	cases := map[string]struct{ src, want string }{
		"syntax": {`{{.Request`, "unclosed action"},
		"unknown field": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "x": "{{.Branch}}", ` + validWorker + `}`,
			"can't evaluate field Branch"},
		"not JSON":     {`{"apiVersion": `, "the rendered Task is not a JSON object"},
		"not a Task":   {`{"apiVersion": "v1", "kind": "Pod", ` + validWorker + `}`, "it renders a v1 Pod, not a kelos.dev/v1alpha2 Task"},
		"old version":  {`{"apiVersion": "kelos.dev/v1alpha1", "kind": "Task", ` + validWorker + `}`, "not a kelos.dev/v1alpha2 Task"},
		"named":        {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "metadata": {"name": "x"}, ` + validWorker + `}`, "it sets metadata.name or generateName"},
		"generateName": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "metadata": {"generateName": "x-"}, ` + validWorker + `}`, "it sets metadata.name or generateName"},
		"namespace": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "metadata": {"namespace": "other"}, ` + validWorker + `}`,
			`its namespace "other" is not "kelos-agents"`},
		"own label": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "metadata": {"labels": {"fonderie.spe.quebec/build": "x"}}, ` + validWorker + `}`,
			"it sets label fonderie.spe.quebec/build, which fonderie owns"},
		"no worker": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {}}`, "it has no spec.worker object"},
		"no deadline": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"type": "opencode"}}}`,
			"activeDeadlineSeconds is not a positive integer"},
		"zero deadline": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"podOverrides": {"activeDeadlineSeconds": 0}}}}`,
			"activeDeadlineSeconds is not a positive integer"},
		"fractional deadline": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"podOverrides": {"activeDeadlineSeconds": 1.5}}}}`,
			"activeDeadlineSeconds is not a positive integer"},
		"overflowing deadline": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"podOverrides": {"activeDeadlineSeconds": 10000000000}}}}`,
			"spec.worker.podOverrides.activeDeadlineSeconds 10000000000 is above 9223371436"},
		"string deadline": {`{"apiVersion": "kelos.dev/v1alpha2", "kind": "Task", "spec": {"worker": {"podOverrides": {"activeDeadlineSeconds": "600"}}}}`,
			"activeDeadlineSeconds is not a positive integer"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseTemplate([]byte(c.src), testNamespace)
			if !errors.Is(err, ErrTemplate) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want ErrTemplate with %q", err, c.want)
			}
		})
	}
}

// The hashes below are the first 8 hex digits of
// printf '%s\0%s\0%s' <image> <id> <attempt> | sha256sum.
func TestTaskName(t *testing.T) {
	cases := []struct {
		image, id string
		attempt   int
		want      string
	}{
		{"puckdb", "push-0123456789ab", 1, "image-build-puckdb-push-0123456789ab-26fb7bb1"},
		// Attempt 0 is attempt 1, as the store counts it.
		{"puckdb", "push-0123456789ab", 0, "image-build-puckdb-push-0123456789ab-26fb7bb1"},
		{"puckdb", "push-0123456789ab", 2, "image-build-puckdb-push-0123456789ab-dc77a84d"},
		{"Gordon", "Req-1", 1, "image-build-gordon-req-1-8c93433a"},
		// 12 + 11 + 1 + 30 + 9 = 63: the image is cut, the id and hash kept.
		{"abcdefghijklmnopqrst", "012345678901234567890123456789", 1,
			"image-build-abcdefghijk-012345678901234567890123456789-bddcfb3e"},
		{"abcdefghijklmnopqrst", "012345678901234567890123456789", 12,
			"image-build-abcdefghijk-012345678901234567890123456789-a48c04eb"},
		// A cut landing on a dash drops it.
		{"abcdefghij-lmnop", "012345678901234567890123456789", 1,
			"image-build-abcdefghij-012345678901234567890123456789-ff9eb330"},
	}
	for _, c := range cases {
		got, err := TaskName(store.Build{Image: c.image, ID: c.id, Attempt: c.attempt})
		if err != nil || got != c.want {
			t.Errorf("TaskName(%s, %s, %d) = %q, %v, want %q", c.image, c.id, c.attempt, got, err, c.want)
		}
		if len(got) > maxNameLength {
			t.Errorf("TaskName(%s, %s, %d) is %d long", c.image, c.id, c.attempt, len(got))
		}
	}
}

// Image and id may both hold dashes: builds whose readable parts join to
// the same text still get distinct names.
func TestTaskNameKeepsBuildsWithTheSameReadablePartApart(t *testing.T) {
	cases := map[string][2]store.Build{
		"attempt-like id":   {{Image: "app", ID: "p1-a2", Attempt: 1}, {Image: "app", ID: "p1", Attempt: 2}},
		"dash moved":        {{Image: "gordon", ID: "app-1", Attempt: 1}, {Image: "gordon-app", ID: "1", Attempt: 1}},
		"cut image":         {{Image: "abcdefghijklmnopqrst", ID: "012345678901234567890123456789", Attempt: 1}, {Image: "abcdefghijklmnopqrsu", ID: "012345678901234567890123456789", Attempt: 1}},
		"last id character": {{Image: "abcdefghijklmnopqrst", ID: "012345678901234567890123456781", Attempt: 2}, {Image: "abcdefghijklmnopqrst", ID: "012345678901234567890123456782", Attempt: 2}},
	}
	for name, c := range cases {
		a, errA := TaskName(c[0])
		b, errB := TaskName(c[1])
		if errA != nil || errB != nil || a == b {
			t.Errorf("%s: TaskName = %q, %v and %q, %v, want two names", name, a, errA, b, errB)
		}
	}
}

func TestTaskNameRefusesAnIDLeavingNoRoomForTheImage(t *testing.T) {
	id := strings.Repeat("a", maxNameLength-len(namePrefix)-len("-")-len("-")-hashLength)
	_, err := TaskName(store.Build{Image: "gordon", ID: id, Attempt: 1})
	want := `task name of build "` + id + `" attempt 1 would exceed 63 characters`
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v, want %s", err, want)
	}
}

func TestTaskNameRefusesANonDNSLabel(t *testing.T) {
	_, err := TaskName(store.Build{Image: "my_image", ID: "r1", Attempt: 1})
	if err == nil || err.Error() != `task name "image-build-my_image-r1-9250537d" is not a DNS label` {
		t.Fatalf("err = %v", err)
	}
}

func TestRenderRefusesANonDNSLabel(t *testing.T) {
	b := sampleBuild()
	b.Image = "a.b"
	_, err := loadTestTemplate(t).Render(b)
	if err == nil || err.Error() != `task name "image-build-a.b-push-0123456789ab-7a794ed9" is not a DNS label` {
		t.Fatalf("err = %v", err)
	}
}
