package goclickzetta

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// Integration tests: require CZ_TEST_DSN.
// Run: CZ_TEST_DSN='...' go test -v -run TestVolumeTransferIntegration -timeout 300s
//
// GET pagination (more than one page of files) is not covered here.

func newVolumeTransferTestDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := skipIfNoDSN(t)
	db, err := sql.Open("clickzetta", dsn)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	subdir := fmt.Sprintf("go_sdk_put_get_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if _, err := db.Exec("REMOVE USER VOLUME SUBDIRECTORY '" + subdir + "/'"); err != nil {
			t.Errorf("remove %s: %v", subdir, err)
		}
		db.Close()
	})
	return db, subdir
}

// volumeTransferTargets runs query and returns the target of every row, after
// checking each row succeeded.
func volumeTransferTargets(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	var targets []string
	for rows.Next() {
		var source, target, status string
		var sourceSize, targetSize int64
		if err := rows.Scan(&source, &target, &sourceSize, &targetSize, &status); err != nil {
			t.Fatal(err)
		}
		if status != "SUCCEED" {
			t.Errorf("%s -> %s status = %q", source, target, status)
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(targets)
	return targets
}

func TestVolumeTransferIntegration_PutThenGet(t *testing.T) {
	db, subdir := newVolumeTransferTestDB(t)
	local := filepath.Join(t.TempDir(), "a.csv")
	content := "id,name\n1,go\n"
	if err := os.WriteFile(local, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	targets := volumeTransferTargets(t, db, fmt.Sprintf("PUT '%s' TO USER VOLUME SUBDIRECTORY '%s'", local, subdir))
	if want := subdir + "/a.csv"; len(targets) != 1 || targets[0] != want {
		t.Fatalf("PUT targets = %v, want [%s]", targets, want)
	}

	out := t.TempDir() + string(filepath.Separator)
	targets = volumeTransferTargets(t, db, fmt.Sprintf("GET USER VOLUME FILE '%s/a.csv' TO '%s'", subdir, out))
	downloaded := filepath.Join(out, "a.csv")
	if len(targets) != 1 || targets[0] != downloaded {
		t.Fatalf("GET targets = %v, want [%s]", targets, downloaded)
	}
	got, err := os.ReadFile(downloaded)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != content {
		t.Errorf("downloaded %q, want %q", got, content)
	}
}

func TestVolumeTransferIntegration_PutDirectoryWithSourcePrefix(t *testing.T) {
	db, subdir := newVolumeTransferTestDB(t)
	dir := t.TempDir()
	for _, name := range []string{"keep/p_1.csv", "keep/sub/p_2.csv", "skip/q.csv"} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// SOURCE_PREFIX is a prefix of the local path. Only files under it are
	// uploaded, and the server strips it, so keep/sub/ stays a subdirectory.
	prefix := filepath.Join(dir, "keep") + "/"
	query := fmt.Sprintf("PUT '%s/' TO USER VOLUME SUBDIRECTORY '%s/dir' SOURCE_PREFIX = '%s'", dir, subdir, prefix)
	targets := volumeTransferTargets(t, db, query)
	want := []string{subdir + "/dir/p_1.csv", subdir + "/dir/sub/p_2.csv"}
	if strings.Join(targets, ",") != strings.Join(want, ",") {
		t.Errorf("PUT targets = %v, want %v", targets, want)
	}
}
