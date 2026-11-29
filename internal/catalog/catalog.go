// Package catalog loads the image catalogue Hollingsworth renders: the
// chart's `imageBuilds.images` as JSON (helm/kelos `catalog.json`, the file
// the runner image_build.py reads). Fonderie reads only what scheduling
// needs (image, repository, environment, branches, platforms, onPush); the
// build fields (pins, bake, buildArgs, ...) are the runner's and are
// ignored here. A request naming an image or environment the catalogue
// lacks is refused through Lookup.
package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
)

// The defaults of an onPush entry that sets none, as
// image_build_dispatch.py has them.
const (
	DefaultQuietSeconds   = 5 * 60
	DefaultMaxWaitSeconds = 30 * 60
	DefaultMaxAttempts    = 3
)

// The patterns image_build_request.py enforces on the same catalogue.
var (
	namePattern       = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,18}[a-z0-9])?$`)
	repositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
	refPattern        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$`)
	platformPattern   = regexp.MustCompile(`^linux/(amd64|arm64)$`)
)

// ErrUnknownImage refuses an image the catalogue does not list.
var ErrUnknownImage = errors.New("unknown image")

// ErrWrongEnvironment refuses an environment the image is not built for.
var ErrWrongEnvironment = errors.New("wrong environment")

// FilePatterns are the include/exclude globs over a push's changed files.
type FilePatterns struct {
	Include []string `json:"include"`
	Exclude []string `json:"exclude"`
}

// OnPush is an image's push automation: the branches whose pushes build
// it, and how the queue coalesces and gates those builds.
type OnPush struct {
	Branches       []string     `json:"branches"`
	Coalesce       bool         `json:"coalesce"`
	FilePatterns   FilePatterns `json:"filePatterns"`
	RequiredChecks []string     `json:"requiredChecks"`
	// The quiet window, its cap and the attempts per SHA; Load fills the
	// Default* values when the entry leaves them out.
	QuietSeconds   int `json:"quietSeconds"`
	MaxWaitSeconds int `json:"maxWaitSeconds"`
	MaxAttempts    int `json:"maxAttempts"`
}

// Image is one catalogue entry.
type Image struct {
	Name        string   `json:"-"`
	Repository  string   `json:"repository"`
	Environment string   `json:"environment"`
	Branches    []string `json:"branches"`
	Platforms   []string `json:"platforms"`
	// Nil when the image is built on request only.
	OnPush *OnPush `json:"onPush"`
}

// Catalog is the validated catalogue, by image name.
type Catalog struct {
	images map[string]Image
}

// LoadFile reads and validates the catalogue file at path.
func LoadFile(path string) (*Catalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("catalogue: %w", err)
	}
	return Load(data)
}

// Load parses and validates a catalogue; the error names the image and the
// field at fault.
func Load(data []byte) (*Catalog, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("catalogue: not a JSON object of images: %w", err)
	}
	if raw == nil {
		return nil, errors.New("catalogue: not a JSON object of images")
	}
	if len(raw) == 0 {
		return nil, errors.New("catalogue: no images")
	}
	images := make(map[string]Image, len(raw))
	// Sorted, so the image an error names is the same on every run.
	for _, name := range slices.Sorted(maps.Keys(raw)) {
		img, err := loadImage(name, raw[name])
		if err != nil {
			return nil, fmt.Errorf("catalogue: image %q: %w", name, err)
		}
		images[name] = img
	}
	return &Catalog{images: images}, nil
}

func loadImage(name string, body json.RawMessage) (Image, error) {
	if !namePattern.MatchString(name) {
		return Image{}, errors.New("name must be [a-z0-9-], at most 20 characters, not starting or ending with -")
	}
	if !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
		return Image{}, errors.New("entry is not a JSON object")
	}
	var img Image
	if err := json.Unmarshal(body, &img); err != nil {
		return Image{}, err
	}
	img.Name = name
	if err := img.validate(); err != nil {
		return Image{}, err
	}
	if img.OnPush != nil {
		img.OnPush.applyDefaults()
	}
	return img, nil
}

func (img Image) validate() error {
	if !repositoryPattern.MatchString(img.Repository) {
		return fmt.Errorf("repository %q is not owner/name", img.Repository)
	}
	if !namePattern.MatchString(img.Environment) {
		return fmt.Errorf("environment %q must be [a-z0-9-], at most 20 characters", img.Environment)
	}
	if len(img.Branches) == 0 {
		return errors.New("branches is empty")
	}
	for _, b := range img.Branches {
		if !validBranch(b) {
			return fmt.Errorf("branch %q is not a valid branch name", b)
		}
	}
	if len(img.Platforms) == 0 {
		return errors.New("platforms is empty")
	}
	for _, p := range img.Platforms {
		if !platformPattern.MatchString(p) {
			return fmt.Errorf("platform %q is neither linux/amd64 nor linux/arm64", p)
		}
	}
	if img.OnPush != nil {
		return img.OnPush.validate(img.Branches)
	}
	return nil
}

func validBranch(b string) bool {
	return refPattern.MatchString(b) && !strings.Contains(b, "..")
}

func (o *OnPush) validate(branches []string) error {
	if len(o.Branches) == 0 {
		return errors.New("onPush.branches is empty")
	}
	for _, b := range o.Branches {
		if !slices.Contains(branches, b) {
			return fmt.Errorf("onPush branch %q is not one of branches", b)
		}
	}
	if err := nonEmptyLines("onPush.requiredChecks", o.RequiredChecks); err != nil {
		return err
	}
	if err := globs("onPush.filePatterns.include", o.FilePatterns.Include); err != nil {
		return err
	}
	if err := globs("onPush.filePatterns.exclude", o.FilePatterns.Exclude); err != nil {
		return err
	}
	return o.validateTimings()
}

// validateTimings checks the fields as set; zero means "the default".
func (o *OnPush) validateTimings() error {
	if o.QuietSeconds < 0 {
		return fmt.Errorf("onPush.quietSeconds %d is negative", o.QuietSeconds)
	}
	if o.MaxWaitSeconds < 0 {
		return fmt.Errorf("onPush.maxWaitSeconds %d is negative", o.MaxWaitSeconds)
	}
	if o.MaxAttempts < 0 {
		return fmt.Errorf("onPush.maxAttempts %d is negative", o.MaxAttempts)
	}
	quiet, maxWait := o.QuietSeconds, o.MaxWaitSeconds
	if quiet == 0 {
		quiet = DefaultQuietSeconds
	}
	if maxWait == 0 {
		maxWait = DefaultMaxWaitSeconds
	}
	if maxWait < quiet {
		return fmt.Errorf("onPush.maxWaitSeconds %d is shorter than quietSeconds %d", maxWait, quiet)
	}
	return nil
}

func (o *OnPush) applyDefaults() {
	if o.QuietSeconds == 0 {
		o.QuietSeconds = DefaultQuietSeconds
	}
	if o.MaxWaitSeconds == 0 {
		o.MaxWaitSeconds = DefaultMaxWaitSeconds
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = DefaultMaxAttempts
	}
}

// globs checks a file pattern list: non-empty single lines that are valid
// doublestar globs (Kelos' syntax), so none silently matches nothing.
func globs(field string, patterns []string) error {
	if err := nonEmptyLines(field, patterns); err != nil {
		return err
	}
	for _, p := range patterns {
		if !doublestar.ValidatePattern(p) {
			return fmt.Errorf("%s: %q is not a valid glob", field, p)
		}
	}
	return nil
}

func nonEmptyLines(field string, values []string) error {
	for _, v := range values {
		if strings.TrimSpace(v) == "" || strings.ContainsAny(v, "\r\n") {
			return fmt.Errorf("%s: every entry must be a non-empty single line", field)
		}
	}
	return nil
}

// Lookup returns the image a request names, refusing an unknown image
// (ErrUnknownImage) or another environment than its own
// (ErrWrongEnvironment).
func (c *Catalog) Lookup(image, environment string) (Image, error) {
	img, ok := c.images[image]
	if !ok {
		return Image{}, fmt.Errorf("%w %q", ErrUnknownImage, image)
	}
	if img.Environment != environment {
		return Image{}, fmt.Errorf("%w: image %q is built for %q, not %q",
			ErrWrongEnvironment, image, img.Environment, environment)
	}
	return img, nil
}

// Names lists the catalogued images, sorted.
func (c *Catalog) Names() []string {
	return slices.Sorted(maps.Keys(c.images))
}

// Images lists the catalogued images, sorted by name.
func (c *Catalog) Images() []Image {
	out := make([]Image, 0, len(c.images))
	for _, name := range c.Names() {
		out = append(out, c.images[name])
	}
	return out
}
