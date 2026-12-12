package traffic

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestBackupRecoversUncommittedAndUploadedFiles(t *testing.T) {
	tr := backupTestTraffic(t)
	runner := testBackupRunner(t, tr, "gdrive:backup", 10)
	orphan := "requests-" + strings.Repeat("a", 32) + ".jsonl.gz"
	partial := "requests-" + strings.Repeat("b", 32) + ".jsonl.gz.part"
	for _, name := range []string{orphan, partial, "unrelated.txt"} {
		if err := os.WriteFile(filepath.Join(runner.dir, name), []byte("incomplete"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	insertBackupRequest(t, tr, "one", []byte("abc"))
	pending, err := runner.prepare(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	runner = testBackupRunner(t, tr, "gdrive:backup", 10)
	for _, name := range []string{orphan, partial} {
		if _, err := os.Stat(filepath.Join(runner.dir, name)); !os.IsNotExist(err) {
			t.Fatalf("orphan %s remains: %v", name, err)
		}
	}
	for _, name := range []string{pending, "unrelated.txt"} {
		if _, err := os.Stat(filepath.Join(runner.dir, name)); err != nil {
			t.Fatalf("needed file %s removed: %v", name, err)
		}
	}
	// Simulate a crash after confirmation and before removing the local package.
	if _, err := tr.db.Exec(`UPDATE traffic_backup_batches SET state='uploaded' WHERE name=?`, pending); err != nil {
		t.Fatal(err)
	}
	runner.run = func(context.Context, ...string) error { return errors.New("confirmed batch must not upload again") }
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(runner.dir, pending)); !os.IsNotExist(err) {
		t.Fatalf("confirmed file remains: %v", err)
	}
	var state string
	if err := tr.db.QueryRow(`SELECT state FROM traffic_backup_batches WHERE name=?`, pending).Scan(&state); err != nil || state != "complete" {
		t.Fatalf("state=%s err=%v", state, err)
	}
}

func TestBackupRcloneLocalRemote(t *testing.T) {
	executable := os.Getenv("ARTEX_TEST_RCLONE")
	if executable == "" {
		t.Skip("set ARTEX_TEST_RCLONE to exercise real rclone with a local remote")
	}
	tr := backupTestTraffic(t)
	insertBackupRequest(t, tr, "real-rclone", []byte{0, 255, 1, 2})
	remoteDir := t.TempDir()
	runner := testBackupRunner(t, tr, ":local:"+remoteDir, 10)
	runner.run = func(ctx context.Context, args ...string) error {
		out, err := exec.CommandContext(ctx, executable, args...).CombinedOutput()
		if err != nil {
			t.Logf("rclone: %s", out)
		}
		return err
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(remoteDir)
	if err != nil || len(files) != 1 {
		t.Fatalf("remote files=%v err=%v", files, err)
	}
	records := readBackupRecords(t, filepath.Join(remoteDir, files[0].Name()))
	if len(records) != 1 || records[0].ID != "real-rclone" {
		t.Fatal("real remote did not receive request")
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	files, err = os.ReadDir(remoteDir)
	if err != nil || len(files) != 1 {
		t.Fatalf("duplicate upload: files=%v err=%v", files, err)
	}
}
