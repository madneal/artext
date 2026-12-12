package traffic

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func backupTestTraffic(t *testing.T) *Traffic {
	t.Helper()
	tr, err := Open(t.TempDir(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return tr
}

func insertBackupRequest(t *testing.T, tr *Traffic, id string, body []byte) {
	t.Helper()
	stored := tr.spill(body, "application/octet-stream")
	if _, err := tr.db.Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path) VALUES(?,1,'example.test','POST','/','https://example.test/',201,'text/plain',?,42,'')`, id, len(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.db.Exec(`INSERT INTO exchange_bodies(id,req_head,req_body,req_blob,resp_head,resp_body) VALUES(?,?,?,?,?,?)`, id, "POST / HTTP/1.1\nHost: example.test", stored.inline, nullIfEmpty(stored.hash), "SECRET-RESPONSE-HEAD", []byte("SECRET-RESPONSE-BODY")); err != nil {
		t.Fatal(err)
	}
}

func testBackupRunner(t *testing.T, tr *Traffic, remote string, size int) *backupRunner {
	t.Helper()
	runner, err := tr.newBackupRunner(BackupOptions{Remote: remote, Interval: time.Hour, UploadTimeout: time.Second, BatchSize: size})
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func readBackupRecords(t *testing.T, path string) []backupRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	raw, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("SECRET-RESPONSE")) {
		t.Fatal("response content leaked into backup")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	var records []backupRecord
	for {
		var r backupRecord
		err := dec.Decode(&r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, r)
	}
	return records
}

func TestBackupIncrementalBinaryRequestsAndDestination(t *testing.T) {
	tr := backupTestTraffic(t)
	body := bytes.Repeat([]byte{0, 1, 255, 42}, maxInlineBody/4+100)
	insertBackupRequest(t, tr, "large", body)
	insertBackupRequest(t, tr, "empty", nil)
	runner := testBackupRunner(t, tr, "gdrive:backup", 1)
	var backed []backupRecord
	var calls []string
	runner.run = func(ctx context.Context, args ...string) error {
		calls = append(calls, args[0])
		if args[0] == "copyto" {
			backed = append(backed, readBackupRecords(t, args[1])...)
		}
		return nil
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(backed) != 2 || len(calls) != 4 {
		t.Fatalf("records=%d calls=%v", len(backed), calls)
	}
	if !bytes.Equal(backed[0].RequestBody, body) || backed[0].BodyEncoding != "base64" || backed[0].ResponseStatus != 201 || backed[0].ResponseLength != 42 {
		t.Fatalf("body bytes=%d summary=%+v", len(backed[0].RequestBody), backed[1])
	}
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 4 {
		t.Fatal("already uploaded records re-exported")
	}
	insertBackupRequest(t, tr, "late-same-timestamp", []byte("later"))
	if err := runner.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(backed) != 3 || backed[2].ID != "late-same-timestamp" {
		t.Fatal("missed backdated insertion")
	}
	files, err := os.ReadDir(runner.dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("uploaded packages not cleaned: files=%v err=%v", files, err)
	}
	other := testBackupRunner(t, tr, "gdrive:other", 10)
	var count int
	other.run = func(ctx context.Context, args ...string) error {
		if args[0] == "copyto" {
			count += len(readBackupRecords(t, args[1]))
		}
		return nil
	}
	if err := other.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("new destination got %d records", count)
	}
	var local int
	if err := tr.db.QueryRow(`SELECT COUNT(*) FROM exchange_bodies WHERE resp_body IS NOT NULL`).Scan(&local); err != nil || local != 3 {
		t.Fatalf("local traffic changed count=%d err=%v", local, err)
	}
}

func TestBackupRetriesPersistedBatchAfterSourceDeletion(t *testing.T) {
	tr := backupTestTraffic(t)
	insertBackupRequest(t, tr, "one", []byte("request"))
	runner := testBackupRunner(t, tr, "gdrive:backup", 10)
	var firstPath string
	runner.run = func(ctx context.Context, args ...string) error {
		if args[0] == "copyto" {
			firstPath = args[1]
			return nil
		}
		return errors.New("verification unavailable")
	}
	if err := runner.cycle(context.Background()); err == nil {
		t.Fatal("verification failure not propagated")
	}
	var state string
	var attempts int
	if err := tr.db.QueryRow(`SELECT state,attempts FROM traffic_backup_batches`).Scan(&state, &attempts); err != nil || state != "pending" || attempts != 1 {
		t.Fatalf("state=%s attempts=%d err=%v", state, attempts, err)
	}
	if _, err := os.Stat(firstPath); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.db.Exec(`DELETE FROM exchanges; DELETE FROM exchange_bodies`); err != nil {
		t.Fatal(err)
	}
	dir := tr.dir
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted := testBackupRunner(t, reopened, "gdrive:backup", 10)
	var copies int
	restarted.run = func(ctx context.Context, args ...string) error {
		if args[0] == "copyto" {
			copies++
			if args[1] != firstPath {
				t.Fatal("retry changed batch identity")
			}
			records := readBackupRecords(t, args[1])
			if len(records) != 1 || string(records[0].RequestBody) != "request" {
				t.Fatal("pending package lost")
			}
		}
		return nil
	}
	if err := restarted.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if copies != 1 {
		t.Fatalf("copies=%d", copies)
	}
	if _, err := os.Stat(firstPath); !os.IsNotExist(err) {
		t.Fatal("verified package retained")
	}
}

func TestBackupRejectsMissingOrCorruptBodyWithoutMarkingExported(t *testing.T) {
	for _, kind := range []string{"missing", "corrupt", "preview-only"} {
		t.Run(kind, func(t *testing.T) {
			tr := backupTestTraffic(t)
			insertBackupRequest(t, tr, "one", bytes.Repeat([]byte("x"), maxInlineBody+1))
			var hash string
			if err := tr.db.QueryRow(`SELECT req_blob FROM exchange_bodies`).Scan(&hash); err != nil {
				t.Fatal(err)
			}
			path, err := tr.blobPath(hash)
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "missing":
				err = os.Remove(path)
			case "corrupt":
				err = os.WriteFile(path, []byte("bad"), 0o600)
			case "preview-only":
				_, err = tr.db.Exec(`UPDATE exchange_bodies SET req_blob=NULL`)
			}
			if err != nil {
				t.Fatal(err)
			}
			runner := testBackupRunner(t, tr, "gdrive:backup", 10)
			if _, err := runner.prepare(context.Background(), 100); err == nil {
				t.Fatal("incomplete request exported")
			}
			var count int
			if err := tr.db.QueryRow(`SELECT COUNT(*) FROM traffic_backup_items`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("export marker count=%d err=%v", count, err)
			}
			files, err := os.ReadDir(runner.dir)
			if err != nil || len(files) != 0 {
				t.Fatalf("failed export files=%v err=%v", files, err)
			}
		})
	}
}

func TestBackupLegacyRequestAndCanceledCycle(t *testing.T) {
	tr := backupTestTraffic(t)
	path := filepath.Join(tr.dir, "old", "request.http")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("POST / HTTP/1.1\r\nHost: example.test\r\n\r\nabc"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.db.Exec(`INSERT INTO exchanges(id,ts,host,method,url_template,url,status,content_type,req_len,resp_len,path) VALUES('legacy',1,'example.test','POST','/','https://example.test/',200,'text/plain',3,0,'old')`); err != nil {
		t.Fatal(err)
	}
	runner := testBackupRunner(t, tr, "gdrive:backup", 10)
	name, err := runner.prepare(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	records := readBackupRecords(t, filepath.Join(runner.dir, name))
	if len(records) != 1 || string(records[0].RequestBody) != "abc" {
		t.Fatal("legacy request not preserved")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runner.run = func(context.Context, ...string) error { t.Fatal("upload on canceled context"); return nil }
	if err := runner.cycle(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error=%v", err)
	}
}

func TestBackupWorkerCloseCancelsUpload(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("uses POSIX executable fixture")
	}
	tr := backupTestTraffic(t)
	insertBackupRequest(t, tr, "one", []byte("abc"))
	script := filepath.Join(t.TempDir(), "rclone")
	marker := filepath.Join(t.TempDir(), "started")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nprintf started > \"$BACKUP_TEST_MARKER\"\nexec sleep 30\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BACKUP_TEST_MARKER", marker)
	opts := BackupOptions{Remote: "gdrive:backup", RclonePath: script, Interval: time.Hour, UploadTimeout: time.Minute, BatchSize: 10}
	if err := tr.StartBackup(opts); err != nil {
		t.Fatal(err)
	}
	if err := tr.StartBackup(opts); err == nil {
		t.Fatal("duplicate worker allowed")
	}
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("worker did not start immediately")
		case <-ticker.C:
		}
	}
	start := time.Now()
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("close did not cancel rclone")
	}
	if err := tr.StartBackup(opts); err == nil || !strings.Contains(err.Error(), "closing") {
		t.Fatalf("restart after close err=%v", err)
	}
}
