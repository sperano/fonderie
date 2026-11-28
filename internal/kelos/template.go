// Package kelos runs fonderie's builds as Kelos Tasks (kelos.dev/v1alpha2)
// through the Kubernetes dynamic client: it renders the Task template
// Hollingsworth gives it, creates and deletes the Tasks (queue.Runner),
// lists the ones it owns for queue.Scheduler.Recover, and watches them to
// report each end to the scheduler. It never chooses what a Task runs: the
// template carries the image, ServiceAccount, mounts and profile labels;
// fonderie fills only the request fields, the name and its own labels.
package kelos

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strings"
	"text/template"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/sperano/fonderie/internal/store"
)

// API coordinates of a Task.
const (
	Group      = "kelos.dev"
	Version    = "v1alpha2"
	APIVersion = Group + "/" + Version
	KindTask   = "Task"
	Resource   = "tasks"
)

// Labels fonderie puts on its Tasks; LabelBuild selects them.
const (
	labelPrefix  = "fonderie.spe.quebec/"
	LabelBuild   = labelPrefix + "build"
	LabelImage   = labelPrefix + "image"
	LabelAttempt = labelPrefix + "attempt"
)

// Task names.
const (
	namePrefix = "image-build-"
	// maxNameLength is a DNS label's.
	maxNameLength = 63
	// hashLength is how many hex digits of nameHash a Task name carries.
	hashLength = 8
)

// dnsLabel is an RFC 1123 label.
var dnsLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// maxDeadlineSeconds is the largest activeDeadlineSeconds accepted: the
// Deadline plus TaskGrace must still fit a time.Duration.
const maxDeadlineSeconds = float64((math.MaxInt64 - TaskGrace) / time.Second)

// ErrTemplate refuses a Task template.
var ErrTemplate = errors.New("invalid task template")

// Fields are what a template may use: {{.Request}}, {{.Image}},
// {{.Environment}}, {{.Ref}} and {{.Attempt}}. The strings are escaped for
// a JSON string, so a template places them between quotes.
type Fields struct {
	Request     string
	Image       string
	Environment string
	Ref         string
	Attempt     int
}

// sampleFields render the template once at load.
var sampleFields = Fields{Request: "sample-request", Image: "sample", Environment: "production",
	Ref: "0123456789abcdef0123456789abcdef01234567", Attempt: 1}

// Template is a loaded Task template.
type Template struct {
	tmpl      *template.Template
	namespace string
	// Deadline is the pod's activeDeadlineSeconds, as rendered.
	Deadline time.Duration
}

// LoadTemplate reads the template at path (FONDERIE_TASK_TEMPLATE_FILE).
func LoadTemplate(path, namespace string) (*Template, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseTemplate(data, namespace)
}

// ParseTemplate parses a Task template and checks a sample render: valid
// JSON, a kelos.dev/v1alpha2 Task with spec.worker and a positive
// spec.worker.podOverrides.activeDeadlineSeconds, no name, no namespace
// other than namespace and no fonderie label (fonderie sets them).
func ParseTemplate(data []byte, namespace string) (*Template, error) {
	tmpl, err := template.New("task").Option("missingkey=error").Parse(string(data))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTemplate, err)
	}
	t := &Template{tmpl: tmpl, namespace: namespace}
	obj, err := t.execute(sampleFields)
	if err != nil {
		return nil, err
	}
	if t.Deadline, err = checkTask(obj, namespace); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTemplate, err)
	}
	return t, nil
}

func (t *Template) execute(f Fields) (*unstructured.Unstructured, error) {
	esc := Fields{Request: jsonEscape(f.Request), Image: jsonEscape(f.Image),
		Environment: jsonEscape(f.Environment), Ref: jsonEscape(f.Ref), Attempt: f.Attempt}
	var buf bytes.Buffer
	if err := t.tmpl.Execute(&buf, esc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTemplate, err)
	}
	var obj map[string]any
	if err := json.Unmarshal(buf.Bytes(), &obj); err != nil {
		return nil, fmt.Errorf("%w: the rendered Task is not a JSON object: %v", ErrTemplate, err)
	}
	return &unstructured.Unstructured{Object: obj}, nil
}

// jsonEscape returns s as the inside of a JSON string.
func jsonEscape(s string) string {
	b, _ := json.Marshal(s) //nolint:errcheck // a string always marshals
	return string(b[1 : len(b)-1])
}

func checkTask(obj *unstructured.Unstructured, namespace string) (time.Duration, error) {
	if obj.GetAPIVersion() != APIVersion || obj.GetKind() != KindTask {
		return 0, fmt.Errorf("it renders a %s %s, not a %s %s", obj.GetAPIVersion(), obj.GetKind(), APIVersion, KindTask)
	}
	if obj.GetName() != "" || obj.GetGenerateName() != "" {
		return 0, errors.New("it sets metadata.name or generateName, which fonderie chooses")
	}
	if ns := obj.GetNamespace(); ns != "" && ns != namespace {
		return 0, fmt.Errorf("its namespace %q is not %q", ns, namespace)
	}
	for k := range obj.GetLabels() {
		if strings.HasPrefix(k, labelPrefix) {
			return 0, fmt.Errorf("it sets label %s, which fonderie owns", k)
		}
	}
	if _, ok, _ := unstructured.NestedMap(obj.Object, "spec", "worker"); !ok {
		return 0, errors.New("it has no spec.worker object")
	}
	secs, ok, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "worker", "podOverrides", "activeDeadlineSeconds")
	n, isNum := secs.(float64)
	if !ok || !isNum || n <= 0 || n != float64(int64(n)) {
		return 0, errors.New("spec.worker.podOverrides.activeDeadlineSeconds is not a positive integer")
	}
	if n > maxDeadlineSeconds {
		return 0, fmt.Errorf("spec.worker.podOverrides.activeDeadlineSeconds %d is above %d", int64(n), int64(maxDeadlineSeconds))
	}
	return time.Duration(n) * time.Second, nil
}

// Render returns the Task of b: the template filled with b's fields, named
// by TaskName, in the template's namespace, with fonderie's labels added
// to the template's.
func (t *Template) Render(b store.Build) (*unstructured.Unstructured, error) {
	name, err := TaskName(b)
	if err != nil {
		return nil, err
	}
	obj, err := t.execute(Fields{Request: b.ID, Image: b.Image, Environment: b.Environment, Ref: ref(b), Attempt: b.Attempt})
	if err != nil {
		return nil, err
	}
	obj.SetName(name)
	obj.SetNamespace(t.namespace)
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[LabelBuild], labels[LabelImage], labels[LabelAttempt] = b.ID, b.Image, fmt.Sprint(b.Attempt)
	obj.SetLabels(labels)
	return obj, nil
}

// ref is what the runner builds: the SHA when the build has one (a branch
// head resolved by the queue), else the ref it was asked for.
func ref(b store.Build) string {
	if b.SHA != "" {
		return b.SHA
	}
	return b.Ref
}

// TaskName is image-build-<image>-<request id>-<hash>, lowercase, where
// hash is the first hashLength hex digits of the SHA-256 of the image, the
// request id and the attempt: image and id may both hold dashes, so the
// readable part alone can be the same for two builds (app/p1-a2 attempt 1
// and app/p1 attempt 2), and a retried build's Task must differ from its
// earlier attempt's, which may still exist. The name is cut to 63
// characters by shortening the image; the id and hash stay whole. A name
// that is still no DNS label is refused.
func TaskName(b store.Build) (string, error) {
	image, id := strings.ToLower(b.Image), strings.ToLower(b.ID)
	suffix := "-" + nameHash(b)
	room := maxNameLength - len(namePrefix) - len("-") - len(id) - len(suffix)
	if room < 1 {
		return "", fmt.Errorf("task name of build %q attempt %d would exceed %d characters", b.ID, b.Attempt, maxNameLength)
	}
	if len(image) > room {
		image = strings.TrimRight(image[:room], "-")
	}
	name := namePrefix + image + "-" + id + suffix
	if !dnsLabel.MatchString(name) {
		return "", fmt.Errorf("task name %q is not a DNS label", name)
	}
	return name, nil
}

// nameHash identifies a build's attempt in its Task name. The fields are
// NUL-separated, a byte none of them holds, so distinct triples hash
// distinct inputs; attempts below 1 count as 1, as the store does.
func nameHash(b store.Build) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", b.Image, b.ID, max(b.Attempt, 1))))
	return hex.EncodeToString(sum[:])[:hashLength]
}
