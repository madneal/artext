package traffic

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type BackupOptions struct {
	Remote        string
	RclonePath    string
	Interval      time.Duration
	UploadTimeout time.Duration
	BatchSize     int
}

var backupNameRE = regexp.MustCompile(`^requests-[a-f0-9]{32}\.jsonl\.gz$`)
var legacyBackupBlobRE = regexp.MustCompile(`@blob sha256:([0-9a-f]{64})`)
var errBackupRequestsSkipped = errors.New("unreadable backup requests deferred until next cycle")

const backupBatchBytes = 20 * 1024 * 1024

const backupSchema = `
CREATE TABLE IF NOT EXISTS traffic_backup_batches (
 name TEXT PRIMARY KEY,
 target TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending',
 count INTEGER NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0,
 last_error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_traffic_backup_pending ON traffic_backup_batches(target,state);
CREATE TABLE IF NOT EXISTS traffic_backup_items (
 target TEXT NOT NULL,
 exchange_id TEXT NOT NULL,
 batch TEXT NOT NULL,
 PRIMARY KEY(target,exchange_id)
);
CREATE TABLE IF NOT EXISTS traffic_backup_errors (
 target TEXT NOT NULL,
 exchange_id TEXT NOT NULL,
 last_cycle TEXT NOT NULL,
 error TEXT NOT NULL,
 PRIMARY KEY(target,exchange_id)
);`

type backupRecord struct {
	Version        int    `json:"version"`
	ID             string `json:"id"`
	TS             int64  `json:"ts"`
	Host           string `json:"host"`
	Method         string `json:"method"`
	URL            string `json:"url"`
	RequestHead    []byte `json:"request_head"`
	HeadEncoding   string `json:"head_encoding"`
	RequestBody    []byte `json:"request_body"`
	BodyEncoding   string `json:"body_encoding"`
	RequestLength  int    `json:"request_length"`
	ResponseStatus int    `json:"response_status"`
	ResponseLength int    `json:"response_length"`
	legacyPath     string
}

type backupRunner struct {
	traffic *Traffic
	opts    BackupOptions
	target  string
	cycleID string
	dir     string
	run     func(context.Context, ...string) error
}

// StartBackup starts one worker per Traffic instance. Its ledger belongs to the
// destination: switching remotes must not silently skip previously backed-up rows.
func (t *Traffic) StartBackup(opts BackupOptions) error {
	opts.Remote = strings.TrimRight(strings.TrimSpace(opts.Remote), "/")
	if opts.Remote == "" || strings.HasPrefix(opts.Remote, "-") || !strings.Contains(opts.Remote, ":") {
		return errors.New("traffic backup remote must be an rclone destination such as gdrive:ARTEX/traffic")
	}
	if opts.Interval <= 0 || opts.UploadTimeout <= 0 || opts.BatchSize <= 0 || opts.BatchSize > 10000 {
		return errors.New("traffic backup requires positive interval/timeout and batch_size between 1 and 10000")
	}
	if opts.RclonePath == "" {
		opts.RclonePath = "rclone"
	}
	executable, err := exec.LookPath(opts.RclonePath)
	if err != nil {
		return fmt.Errorf("traffic backup rclone: %w", err)
	}
	t.backupMu.Lock()
	defer t.backupMu.Unlock()
	if t.stopping() {
		return errors.New("traffic recorder is closing")
	}
	if t.backupCancel != nil {
		return errors.New("traffic backup already started")
	}
	runner, err := t.newBackupRunner(opts)
	if err != nil {
		return err
	}
	runner.run = func(ctx context.Context, args ...string) error {
		// rclone output may contain request paths or remote credentials; report only
		// the command's exit status, never echo its output into application logs.
		cmd := exec.CommandContext(ctx, executable, args...)
		cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
		return cmd.Run()
	}
	log.Printf("[traffic-backup] enabled: interval=%s batch_size=%d", opts.Interval, opts.BatchSize)
	ctx, cancel := context.WithCancel(context.Background())
	t.backupCancel = cancel
	t.backupWG.Add(1)
	go func() {
		defer t.backupWG.Done()
		ticker := time.NewTicker(opts.Interval)
		defer ticker.Stop()
		for {
			if err := runner.cycle(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[traffic-backup] failed (will retry next interval): %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return nil
}

func (t *Traffic) newBackupRunner(opts BackupOptions) (*backupRunner, error) {
	sum := sha256.Sum256([]byte(opts.Remote))
	target := hex.EncodeToString(sum[:])
	dir := filepath.Join(t.dir, "_backup", target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	t.wmu.Lock()
	defer t.wmu.Unlock()
	if _, err := t.db.Exec(backupSchema); err != nil {
		return nil, err
	}
	b := &backupRunner{traffic: t, opts: opts, target: target, dir: dir, cycleID: rand.Text()}
	if err := b.recoverFiles(); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *backupRunner) recoverFiles() error {
	files, err := os.ReadDir(b.dir)
	if err != nil {
		return err
	}
	for _, file := range files {
		name := file.Name()
		base := strings.TrimSuffix(name, ".part")
		if file.IsDir() || !backupNameRE.MatchString(base) {
			continue
		}
		var exists bool
		if err := b.traffic.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM traffic_backup_batches WHERE name=? AND target=?)`, name, b.target).Scan(&exists); err != nil {
			return err
		}
		// A crash before the ledger commit leaves an unreferenced file. Its
		// exchanges have no membership markers, so the next batch exports them.
		if !exists {
			if err := os.Remove(filepath.Join(b.dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *backupRunner) cycle(ctx context.Context) error {
	b.cycleID = rand.Text()
	// Fix the horizon so continuous recording cannot starve shutdown or the next
	// interval. Row membership, rather than this horizon, controls deduplication.
	var horizon int64
	if err := b.traffic.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rowid),0) FROM exchanges`).Scan(&horizon); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var name string
		err := b.traffic.db.QueryRowContext(ctx, `SELECT name FROM traffic_backup_batches WHERE target=? AND state='pending' ORDER BY name LIMIT 1`, b.target).Scan(&name)
		if errors.Is(err, sql.ErrNoRows) {
			name, err = b.prepare(ctx, horizon)
		}
		if errors.Is(err, errBackupRequestsSkipped) {
			continue
		}
		if err != nil {
			return err
		}
		if name == "" {
			return b.cleanUploaded(ctx)
		}
		if err := b.upload(ctx, name); err != nil {
			_, saveErr := b.traffic.db.ExecContext(ctx, `UPDATE traffic_backup_batches SET attempts=attempts+1,last_error=? WHERE name=?`, err.Error(), name)
			return errors.Join(err, saveErr)
		}
	}
}

func (b *backupRunner) prepare(ctx context.Context, horizon int64) (name string, retErr error) {
	t := b.traffic
	t.wmu.Lock()
	defer t.wmu.Unlock()
	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT e.id,e.ts,e.host,e.method,e.url,e.req_len,e.status,e.resp_len,e.path
FROM exchanges e WHERE e.rowid<=? AND NOT EXISTS (
 SELECT 1 FROM traffic_backup_items i WHERE i.target=? AND i.exchange_id=e.id
) AND NOT EXISTS (
 SELECT 1 FROM traffic_backup_errors f WHERE f.target=? AND f.exchange_id=e.id AND f.last_cycle=?
) ORDER BY e.rowid LIMIT ?`, horizon, b.target, b.target, b.cycleID, b.opts.BatchSize)
	if err != nil {
		return "", err
	}
	var records []backupRecord
	var requestBytes int64
	for rows.Next() {
		r := backupRecord{Version: 1, BodyEncoding: "base64", HeadEncoding: "base64"}
		if err := rows.Scan(&r.ID, &r.TS, &r.Host, &r.Method, &r.URL, &r.RequestLength, &r.ResponseStatus, &r.ResponseLength, &r.legacyPath); err != nil {
			rows.Close()
			return "", err
		}
		if len(records) > 0 && requestBytes+int64(r.RequestLength) > backupBatchBytes {
			break
		}
		records = append(records, r)
		requestBytes += int64(r.RequestLength)
	}
	err = errors.Join(rows.Err(), rows.Close())
	if err != nil {
		return "", err
	}
	if len(records) == 0 {
		return "", nil
	}
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	name = "requests-" + hex.EncodeToString(random) + ".jsonl.gz"
	path := filepath.Join(b.dir, name)
	file, err := os.OpenFile(path+".part", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer func() {
		file.Close()
		if retErr != nil {
			_ = os.Remove(path + ".part")
			_ = os.Remove(path)
		}
	}()
	gz := gzip.NewWriter(file)
	enc := json.NewEncoder(gz)
	count := 0
	for _, r := range records {
		if err := b.readRequest(ctx, tx, &r); err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if _, saveErr := tx.ExecContext(ctx, `INSERT INTO traffic_backup_errors(target,exchange_id,last_cycle,error) VALUES(?,?,?,?) ON CONFLICT(target,exchange_id) DO UPDATE SET last_cycle=excluded.last_cycle,error=excluded.error`, b.target, r.ID, b.cycleID, err.Error()); saveErr != nil {
				return "", saveErr
			}
			log.Printf("[traffic-backup] request %s deferred until next interval: %v", r.ID, err)
			continue
		}
		if err := enc.Encode(r); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO traffic_backup_items(target,exchange_id,batch) VALUES(?,?,?)`, b.target, r.ID, name); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM traffic_backup_errors WHERE target=? AND exchange_id=?`, b.target, r.ID); err != nil {
			return "", err
		}
		count++
	}
	if count == 0 {
		if err := tx.Commit(); err != nil {
			return "", err
		}
		return "", errBackupRequestsSkipped
	}
	if err := gz.Close(); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(path+".part", path); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO traffic_backup_batches(name,target,count) VALUES(?,?,?)`, name, b.target, count); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return name, nil
}

func (b *backupRunner) readRequest(ctx context.Context, tx *sql.Tx, r *backupRecord) error {
	t := b.traffic
	var blob sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT req_head,req_body,req_blob FROM exchange_bodies WHERE id=?`, r.ID).Scan(&r.RequestHead, &r.RequestBody, &blob)
	if errors.Is(err, sql.ErrNoRows) && r.legacyPath != "" {
		legacy := filepath.Join(t.dir, r.legacyPath, "request.http")
		rel, relErr := filepath.Rel(t.dir, legacy)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return errors.New("invalid legacy traffic path")
		}
		raw, readErr := os.ReadFile(legacy)
		if readErr != nil {
			return readErr
		}
		head, body, found := strings.Cut(string(raw), "\r\n\r\n")
		if !found {
			head, body, _ = strings.Cut(string(raw), "\n\n")
		}
		r.RequestHead, r.RequestBody = []byte(head), []byte(body)
		if len(r.RequestBody) != r.RequestLength {
			if match := legacyBackupBlobRE.FindSubmatch(r.RequestBody); match != nil {
				blob = sql.NullString{String: string(match[1]), Valid: true}
			}
		}
		err = nil
	}
	if err != nil {
		return err
	}
	if blob.Valid && blob.String != "" {
		path, err := t.blobPath(blob.String)
		if err != nil {
			return err
		}
		r.RequestBody, err = os.ReadFile(path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(r.RequestBody)
		if hex.EncodeToString(sum[:]) != blob.String {
			return errors.New("request blob checksum mismatch")
		}
	}
	if len(r.RequestBody) != r.RequestLength {
		return errors.New("incomplete request body")
	}
	return nil
}

func (b *backupRunner) upload(ctx context.Context, name string) error {
	if !backupNameRE.MatchString(name) {
		return errors.New("invalid traffic backup filename")
	}
	path := filepath.Join(b.dir, name)
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("pending backup file: %w", err)
	}
	uploadCtx, cancel := context.WithTimeout(ctx, b.opts.UploadTimeout)
	defer cancel()
	if err := b.run(uploadCtx, "copyto", path, b.opts.Remote+"/"+name, "--checksum", "--retries", "3", "--low-level-retries", "3"); err != nil {
		return fmt.Errorf("rclone copy failed: %w", err)
	}
	if err := b.run(uploadCtx, "check", b.dir, b.opts.Remote, "--include", "/"+name, "--one-way"); err != nil {
		return fmt.Errorf("rclone verification failed: %w", err)
	}
	if _, err := b.traffic.db.ExecContext(ctx, `UPDATE traffic_backup_batches SET state='uploaded',attempts=attempts+1,last_error='' WHERE name=? AND target=?`, name, b.target); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	if _, err := b.traffic.db.ExecContext(ctx, `UPDATE traffic_backup_batches SET state='complete' WHERE name=? AND target=?`, name, b.target); err != nil {
		return err
	}
	log.Printf("[traffic-backup] uploaded and verified batch %s", name)
	return nil
}

func (b *backupRunner) cleanUploaded(ctx context.Context) error {
	rows, err := b.traffic.db.QueryContext(ctx, `SELECT name FROM traffic_backup_batches WHERE target=? AND state='uploaded'`, b.target)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if !backupNameRE.MatchString(name) {
			return errors.New("invalid traffic backup cleanup path")
		}
		if err := os.Remove(filepath.Join(b.dir, name)); err != nil && !os.IsNotExist(err) {
			return err
		}
		if _, err := b.traffic.db.ExecContext(ctx, `UPDATE traffic_backup_batches SET state='complete' WHERE name=? AND target=?`, name, b.target); err != nil {
			return err
		}
	}
	return rows.Err()
}
