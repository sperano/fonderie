package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func validBuild() Build {
	return Build{ID: "req-1", Image: "vigie", Environment: "hollingsworth", Kind: KindManual,
		Ref: "main", State: StateQueued, RequestedBy: "eric", Source: SourceAPI}
}

func TestBuildValidate(t *testing.T) {
	if err := validBuild().Validate(); err != nil {
		t.Fatalf("valid build: %v", err)
	}
	cases := []struct {
		name string
		edit func(*Build)
		want string
	}{
		{"empty id", func(b *Build) { b.ID = "" }, `invalid build: id "" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"id too long", func(b *Build) { b.ID = strings.Repeat("a", MaxIDLength+1) },
			`invalid build: id "` + strings.Repeat("a", MaxIDLength+1) + `" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"uppercase id", func(b *Build) { b.ID = "Req-1" }, `invalid build: id "Req-1" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"id with underscore", func(b *Build) { b.ID = "a_b" }, `invalid build: id "a_b" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"id ending in a dash", func(b *Build) { b.ID = "req-" }, `invalid build: id "req-" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"id starting with a dash", func(b *Build) { b.ID = "-req" }, `invalid build: id "-req" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
		{"no image", func(b *Build) { b.Image = "" }, "invalid build req-1: image, environment, ref and requested_by are required"},
		{"no environment", func(b *Build) { b.Environment = "" }, "invalid build req-1: image, environment, ref and requested_by are required"},
		{"no ref", func(b *Build) { b.Ref = "" }, "invalid build req-1: image, environment, ref and requested_by are required"},
		{"no requester", func(b *Build) { b.RequestedBy = "" }, "invalid build req-1: image, environment, ref and requested_by are required"},
		{"kind", func(b *Build) { b.Kind = "nightly" }, `invalid build req-1: unknown kind "nightly"`},
		{"source", func(b *Build) { b.Source = "cron" }, `invalid build req-1: unknown source "cron"`},
		{"state", func(b *Build) { b.State = "paused" }, `invalid build req-1: unknown state "paused"`},
		{"attempt", func(b *Build) { b.Attempt = -1 }, "invalid build req-1: attempt -1 is negative"},
		{"negative rate-limited attempts", func(b *Build) { b.Attempt, b.RateLimitedAttempts = 2, -1 },
			"invalid build req-1: rate-limited attempts -1 not in [0, attempt 2)"},
		{"rate-limited attempts reaching attempt", func(b *Build) { b.Attempt, b.RateLimitedAttempts = 2, 2 },
			"invalid build req-1: rate-limited attempts 2 not in [0, attempt 2)"},
		{"rate-limited attempts on an unset attempt", func(b *Build) { b.RateLimitedAttempts = 1 },
			"invalid build req-1: rate-limited attempts 1 not in [0, attempt 1)"},
		{"result", func(b *Build) { b.Result = json.RawMessage("{") }, "invalid build req-1: result is not JSON"},
		{"merged id", func(b *Build) { b.MergedIDs = []string{"req-2", "Req_3"} },
			`invalid build req-1: merged id "Req_3" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := validBuild()
			tc.edit(&b)
			err := b.Validate()
			if !errors.Is(err, ErrInvalid) || err.Error() != tc.want {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestIDsOfTheExtremeLengthsAreValid(t *testing.T) {
	for _, id := range []string{"a", "a-" + strings.Repeat("b", MaxIDLength-2)} {
		b := validBuild()
		b.ID = id
		if err := b.Validate(); err != nil {
			t.Fatalf("Validate(%q) = %v", id, err)
		}
	}
}

func TestStateFinished(t *testing.T) {
	for s, want := range map[State]bool{
		StateQueued: false, StateWaiting: false, StateRunning: false,
		StateSucceeded: true, StateFailed: true, StateSuperseded: true,
		StateDeferred: true, StateCancelled: true, "paused": false,
	} {
		if got := s.Finished(); got != want {
			t.Errorf("%s.Finished() = %v, want %v", s, got, want)
		}
	}
}

func TestOpenHidesTheURLOnAParseError(t *testing.T) {
	_, err := Open(context.Background(), "postgres://user:s3cret@host:notaport/db")
	if err == nil || err.Error() != "database url invalid" {
		t.Fatalf("err = %v, want \"database url invalid\"", err)
	}
}

func TestValidID(t *testing.T) {
	for id, want := range map[string]bool{
		"a": true, "20261128-120000-ab12": true, strings.Repeat("a", MaxIDLength): true,
		"": false, strings.Repeat("a", MaxIDLength+1): false, "Req-1": false, "-a": false,
		"a-": false, "a_b": false,
	} {
		if got := ValidID(id); got != want {
			t.Errorf("ValidID(%q) = %v, want %v", id, got, want)
		}
	}
	if want := "must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit"; IDRule != want {
		t.Errorf("IDRule = %q, want %q", IDRule, want)
	}
}
