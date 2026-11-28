package store

import (
	"errors"
	"testing"
	"testing/fstest"
)

func TestLatestVersionCountsTheEmbeddedMigrations(t *testing.T) {
	if got := LatestVersion(); got != 1 {
		t.Fatalf("LatestVersion() = %d, want 1", got)
	}
}

func TestLoadMigrationsOrdersByNumber(t *testing.T) {
	fsys := fstest.MapFS{
		"migrations/0002_b.sql": {Data: []byte("B")},
		"migrations/0001_a.sql": {Data: []byte("A")},
	}
	ms, err := loadMigrations(fsys)
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != 2 || ms[0].name != "0001_a.sql" || ms[0].sql != "A" || ms[1].version != 2 {
		t.Fatalf("migrations = %+v", ms)
	}
}

func TestLoadMigrationsRefusesBadSets(t *testing.T) {
	cases := []struct {
		name string
		fsys fstest.MapFS
		want string
	}{
		{"gap", fstest.MapFS{"migrations/0001_a.sql": {}, "migrations/0003_c.sql": {}},
			"migration 0003_c.sql: expected version 2"},
		{"no number", fstest.MapFS{"migrations/init.sql": {}},
			"migration init.sql: name is not NNNN_<name>.sql"},
		{"not sql", fstest.MapFS{"migrations/0001_a.txt": {}},
			"migration 0001_a.txt: name is not NNNN_<name>.sql"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadMigrations(tc.fsys)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestCompareSchema(t *testing.T) {
	err := compareSchema(0, 1)
	want := "database schema is behind: it is at version 0, this binary needs 1: run `fonderie migrate` first"
	if !errors.Is(err, ErrSchemaBehind) || err.Error() != want {
		t.Fatalf("behind: err = %v, want %q", err, want)
	}
	if err := compareSchema(1, 1); err != nil {
		t.Fatalf("current: err = %v", err)
	}
	if err := compareSchema(2, 1); err != nil {
		t.Fatalf("ahead: err = %v", err)
	}
}
