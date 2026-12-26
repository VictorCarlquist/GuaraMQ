# Backup and restore

GuaraMQ backups are **logical** and **incremental**. Because both backup and restore go through the same storage interfaces used by the rest of the broker rather than copying raw backend files, they work uniformly across every storage backend—and you can even migrate between backends by backing up from one (such as `fs_log`) and restoring into another (such as `embedded_kv`).

## With the broker running

You can take consistent online backups without stopping traffic. Start the broker with `--backup-dir /backups`, then trigger and list backups through the admin API:

```bash
curl -u admin:... -X POST localhost:8080/admin/backup \
     -H 'content-type: application/json' -d '{"name": "nightly"}'
curl -u admin:... localhost:8080/admin/backups
```

Running the backup request again with the same `name` performs an incremental export, writing only what changed since the previous run.

## Offline

When the broker is stopped, use the `guaramq` CLI with the same storage flags you pass to the broker:

```bash
guaramq backup  --to /backups/nightly --data-dir ./data
guaramq restore --from /backups/nightly --data-dir ./data-new                          # full restore
guaramq restore --from /backups/nightly --data-dir ./data-new --until-ms 1764430000000  # point-in-time restore
```

## A new cluster from a backup

To bootstrap a brand-new Raft or Multi-Raft cluster directly from a backup, pass `--restore-from` when starting the nodes:

```bash
guaramq --storage-backend raft ... --restore-from /backups/nightly
```

The first elected leader replays the restore through Raft so every replica converges on the same data. In Multi-Raft mode, the backup contains one subdirectory per group (`group-<g>`), and the new cluster must be configured with the same number of groups.

## How it works

- **Incremental**: Because event logs are append-only, each run exports only the offsets written after the previous backup. If an exchange was recreated, or if retention pruned events past the end of the previous backup, that exchange is exported again from scratch. As a result, a backup archive can retain more history than the live log.
- **Consistent and crash-safe**: Queue state is captured before reading the log heads, so no restored queue can ever point past the exported events. New backup files carry a generation number, every chunk includes a CRC checksum, and `manifest.json` is replaced atomically at the end. If a backup is interrupted mid-flight, the previous backup remains completely intact.
- **Point-in-time recovery**: Restoring with `--until-ms` rolls each log back to its last event with `timestamp <= until`. Queue positions, scheduled retries, DLQ pointers, and bindings are adjusted automatically so nothing references an offset beyond the cut-off point.
- **Versions are preserved**: Aggregate versions from events before the backup's first offset are recorded in the backup, guaranteeing that a restored log never reuses an aggregate version.
- **Safe target and resumable**: Restore only writes into an empty target directory to prevent accidental overwrites. If a restore is interrupted partway through, run the command again and it resumes from where it stopped.

!!! note
    Aggregate snapshots (`PUT .../snapshot`) are a derived cache rebuilt from events, so they are not included in backups.
