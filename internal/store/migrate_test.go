package store

import (
	"errors"
	"fmt"
	"strconv"
	"testing"
	"testing/fstest"
)

func TestLatestVersionCountsTheEmbeddedMigrations(t *testing.T) {
	if got := LatestVersion(); got != 3 {
		t.Fatalf("LatestVersion() = %d, want 3", got)
	}
}

func TestLoadMigrationsOrdersByNumber(t *testing.T) {
	// Unpadded names: ReadDir lists 10_ before 2_, so only the numeric sort
	// puts them in order.
	const count = 10
	fsys := fstest.MapFS{}
	for v := 1; v <= count; v++ {
		fsys[fmt.Sprintf("migrations/%d_m.sql", v)] = &fstest.MapFile{Data: []byte(strconv.Itoa(v))}
	}
	ms, err := loadMigrations(fsys)
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != count {
		t.Fatalf("got %d migrations, want %d", len(ms), count)
	}
	for i, m := range ms {
		want := i + 1
		if m.version != want || m.name != fmt.Sprintf("%d_m.sql", want) || m.sql != strconv.Itoa(want) {
			t.Fatalf("migration %d = %+v, want version %d", i, m, want)
		}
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
