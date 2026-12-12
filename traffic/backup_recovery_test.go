package traffic

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

func TestBackupDefersBrokenRequestAndRetriesWithoutBlockingLaterRows(t *testing.T) {
	tr := backupTestTraffic(t)
	insertBackupRequest(t, tr, "broken", []byte("abc"))
	insertBackupRequest(t, tr, "valid", []byte("def"))
	if _, err := tr.db.Exec(`UPDATE exchange_bodies SET req_body=NULL WHERE id='broken'`); err != nil {
		t.Fatal(err)
	}
	runner := testBackupRunner(t, tr, "gdrive:backup", 1)
	var ids []string
	runner.run = func(ctx context.Context, args ...string) error {
		if args[0] == "copyto" {
			for _, r := range readBackupRecords(t, args[1]) {
				ids = append(ids, r.ID)
			}
		}
		return nil
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != "valid" {
		t.Fatalf("broken request blocked later rows: %v", ids)
	}
	var failures int
	if err := tr.db.QueryRow(`SELECT COUNT(*) FROM traffic_backup_errors WHERE exchange_id='broken'`).Scan(&failures); err != nil || failures != 1 {
		t.Fatalf("failed records=%d err=%v", failures, err)
	}
	if _, err := tr.db.Exec(`UPDATE exchange_bodies SET req_body=? WHERE id='broken'`, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[1] != "broken" {
		t.Fatalf("repaired request not retried: %v", ids)
	}
	if err := tr.db.QueryRow(`SELECT COUNT(*) FROM traffic_backup_errors`).Scan(&failures); err != nil || failures != 0 {
		t.Fatalf("failure not cleared count=%d err=%v", failures, err)
	}
}

func TestBackupPreservesLegacyBlobsAndNonUTF8Headers(t *testing.T) {
	for _, body := range [][]byte{bytes.Repeat([]byte("legacy text"), maxInlineBody/10+1), bytes.Repeat([]byte{0, 255, 1}, maxInlineBody/3+1)} {
		t.Run(fmt.Sprintf("first-byte-%d", body[0]), func(t *testing.T) {
			tr := backupTestTraffic(t)
			stored := tr.spill(body, "application/octet-stream")
			if stored.hash == "" {
				t.Fatal("fixture did not spill")
			}
			head := []byte("POST / HTTP/1.1\nHost: example.test\nX-Name: caf\xe9")
			legacy := append(append([]byte{}, head...), []byte("\n\npreview\n…[truncated] @blob sha256:"+stored.hash)...)
			dir := filepath.Join(tr.dir, "legacy")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "request.http"), legacy, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := tr.db.Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path) VALUES('legacy',1,'example.test','POST','/','https://example.test/',200,'text/plain',?,0,'legacy')`, len(body)); err != nil {
				t.Fatal(err)
			}
			insertBackupRequest(t, tr, "modern", []byte("abc"))
			if _, err := tr.db.Exec(`UPDATE exchange_bodies SET req_head=? WHERE id='modern'`, string(head)); err != nil {
				t.Fatal(err)
			}
			runner := testBackupRunner(t, tr, "gdrive:backup", 10)
			name, err := runner.prepare(context.Background(), 100)
			if err != nil {
				t.Fatal(err)
			}
			records := readBackupRecords(t, filepath.Join(runner.dir, name))
			if len(records) != 2 || !bytes.Equal(records[0].RequestBody, body) {
				t.Fatal("legacy spilled body changed")
			}
			for _, r := range records {
				if r.HeadEncoding != "base64" || !bytes.Equal(r.RequestHead, head) {
					t.Fatal("non-UTF8 request header changed")
				}
			}
		})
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
