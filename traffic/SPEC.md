---
id: traffic-storage
type: module-design
status: draft
title: Traffic recording storage and cloud backup
---

# Traffic recording storage and cloud backup

## Boundary

The traffic subsystem owns the local recording index, captured HTTP request/response content, content-addressed bodies, and its optional cloud backup worker. Live queries and vulnerability evidence continue to read local recordings. Cloud backup is an independent request dataset; it neither moves original recordings nor implements cloud browsing or task-archive restore.

## Capture and storage

SQLite stores exchange metadata and small bodies; large bodies are addressed by SHA-256 on disk. Recording, body garbage collection, and backup export share the writer mutex so a batch cannot race source deletion. Backup reads both current SQLite bodies and older request.http/blob-pointer representations. A backup preserves request bytes available to the recorder, not transport frames or the original encrypted connection.

## Backup contract

The operator explicitly enables backup in config.json and provides an rclone remote. Google OAuth credentials and token refresh belong to rclone. ARTEX invokes its executable directly without a shell; transfer and verification run outside the recording mutex. Configuration is read at startup; invalid configuration or unavailable rclone disables backup without preventing recording.

The worker starts immediately and repeats at a configured interval. Each cycle fixes a source horizon, exports bounded batches, and includes pre-existing local recordings. gzip JSONL records retain request headers and body as Base64, plus version, identity, timestamp, URL, method, host, original body lengths and response status. Response headers and body never enter this dataset. Body length and blob checksum validation reject incomplete captures rather than silently archiving previews. A single large request may exceed the normal batch byte budget.

## Recovery and confirmation

SQLite records batch membership and upload state independently per remote destination, rather than using a timestamp cursor that could omit late or same-second inserts. Batch files are closed and synced before their membership transaction commits. A process restart discards uncommitted partial/orphan files and re-exports their unmarked sources. Pending committed files are retained even if the source is later deleted.

Only successful rclone copy and remote check permit marking a batch uploaded. The worker then removes the local export package and marks cleanup complete. Failures retain the same pending filename for retries; confirmation is idempotent across process interruption. Network failures stop that cycle; unreadable requests are recorded separately and attempted once per cycle without preventing subsequent readable requests from uploading. The ledger retains per-request errors until successful export. A missing pending package is an operator-visible error and is never treated as uploaded.

Changing the destination string establishes a separate ledger; changing the account behind the same rclone remote name cannot be detected. This is a single worker per Traffic instance; independent processes must not share its data directory. Shutdown cancels the worker and external command and waits before closing SQLite. Application logs omit external command output because it may contain sensitive values; credentials and captured secrets remain the operator's responsibility.

## Limits

Backup does not enable recording, recover already deleted sources, remove original local recordings, preserve complete response evidence, or back up PostgreSQL task associations. Operators must retain the whole local data directory for pending batches and their ledger, monitor disk space during persistent upload failure, and configure a writable rclone credentials directory. Real Google Drive authorization requires operator credentials; local-rclone verification does not establish production cloud access.
