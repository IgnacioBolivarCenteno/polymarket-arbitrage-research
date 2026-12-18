# The raw-feed archive of `apab observe`

How the observer records the raw market feed and observe.db's detail to files, and how those files
are shipped to a second machine, verified and pruned. For operators who run an observation with
little local disk and for developers who read or replay the archive.

`observe.archive = true` records the WebSocket frames and REST book snapshots of the core
PANEL's tokens (`observe.archive_scope = "panel"`, the default; `"all"`: of every subscribed
token) to `<archive_dir>/YYYY/MM/DD/HH.jsonl.zst` (format: the docstring of
`src/apab/observe/archive.py`). It is the only data that lets anything be recomputed later, and it
is bulky: about 1.7 GB a day per 1,000 archived tokens (the cloud test: 433 MB in 65 min of 5,000
tokens at zstd 9; the market's activity changes it). With the panel only, about 5 GB a day for a
3,000-token panel; the whole market with `"all"` would be over 100 GB a day.

What a file covers: with scope `panel`, every file starts with a `scope` record listing the
archived tokens, and every change of the panel adds a `scope` record (tokens added / removed). A
token absent from the scope is NOT ARCHIVED; that is never "no events". `sub` / `unsub` / `open`
records still list everything subscribed. `apab archive status` prints the scope and the number
of tokens (from `scope.json` in the archive directory) and the write rate measured over the time
the files actually cover. Without a panel (`observe.panel_rates` empty) and scope `panel` nothing
is archived: the doctor says so (`archive_scope` WARN). With scope `all`, the doctor WARNs when a
day would exceed `archive_max_gb`.

Most of this page is about keeping the archive safe on a machine with little free space.

## Worker processes (`observe.workers` >= 2)

Each worker holds the WebSocket connections of its own tokens, so each worker archives the frames
of its own panel tokens, into files only it writes:

| file | written by |
|---|---|
| `YYYY/MM/DD/HH.w<i>.jsonl.zst` (a restart in the hour: `HH.w<i>.1.jsonl.zst` ...) | worker i |
| `index.w<i>.jsonl` (its closed files; written before it lets go of the file's lock) | worker i |
| `scope.w<i>.json` (its scope now) | worker i |
| `index.jsonl` (seals, tombstones, hashes computed later), `receipts.jsonl`, `guard_state.json`, `scope.json` (the workers' scopes summed) | the coordinator's guard, `apab archive ship / prune` (as with one process) |

The format is the one process's. Every worker file starts with its `scope` record (`"worker": i`),
and every change of its scope adds one: the absence of a token still means "not archived by this
file". A relationship that MOVES to another worker (two components joined) restarts both workers:
the old worker's file ends (`end` record), the new files of both start with their full scope, so
the moved tokens leave one scope and enter the other; no frame is written twice, and the silence
is the restart (a few seconds; under 20 s in the test).

ONE process decides and deletes: the coordinator. Its disk guard checks every minute over the whole
directory (every worker's files count), prunes closed files only (a worker's file is closed once
it is indexed and its lock is free), and pauses: the pause is sent to every worker, each finishes
its file (`end` "paused: ..."), refuses records and records its own `archive_paused` gap; the
coordinator records the global one (K + 1 rows for one pause, like a sleep); a worker started
during a pause starts paused; the resume goes to everyone. A worker that dies leaves its file
without an end: the coordinator seals it at its next check (asked at once when it sees the death),
exactly as the one process's own crash leftovers are sealed at its next start or ship;
`apab archive verify` then lists it as `unfinished` (readable up to its last flush, not an error).

Readers see ONE archive: `iter_records` merges the files of every worker (and older one-process
files) by time and adds `"w": i` to each record of a worker file (connection ids `c` are per
process: `(w, c)` names a connection); `apab archive status` / `verify` / `stats`, the doctor and
`replay_bench` read them all. The write rate of `archive status` is the total (the time the files
cover is counted once, not once per worker). Scope `all` with workers archives every subscribed
token of every worker; the doctor's `archive_scope` warning is about the total.

## Detail files (observe.db's detail)

`detail/YYYY/MM/DD[.n].detail.jsonl.zst` in the archive directory hold observe.db's DETAIL rows of
one UTC day (`apab.observe.detail.DETAIL_TABLES`: `obs_samples`, `obs_ladders`, `obs_vp_marks`,
`obs_landscape`, `obs_rel_daily`, `obs_controller`, `obs_sweep`, `obs_eval_timing`) and (`INTERVAL_TABLES`) the closed `obs_coverage` intervals that ENDED on that day (whole, with their
ids) and the superseded `obs_universe` rows that stopped being in force on it, written by the
daily job's `detail` step (or `apab observe detail roll`) once the day ended more than
`observe.db_detail_keep_days` ago. `.n` is a second file of the same day (rows that came later, or
intervals closed later with an end in that day). A day of intervals at the size of a laptop run (5
million) is a file of about 100 MB.
Format (version 2: a file may hold the two interval tables; a version-1 file holds the detail
tables only, and a version-1 reader refuses a version-2 file rather than skip them), zstd JSON lines,
self-describing: a header `{"format": "apab-observe-detail",
"version": 2, "day", "day_ms", "until_ms", "schema_version", "exported_ms", "tables": {table: time
column}}`; per table `{"table", "columns"}`, its rows as JSON arrays in that order, `{"table_end",
"rows"}`; last `{"end": true, "rows": {table: n}}` (a file without it is cut short and refused).

They go through the raw files' path: indexed in `index.jsonl` (`"kind": "detail"`, `sha256`,
`file_bytes`, `rows`) only after being written whole and read back; `apab archive ship` copies and
verifies them like an hourly file (receipts, `MANIFEST.sha256`); `apab archive prune` and the disk
guard delete the local copy only when shipped and older than `archive_keep_days` (counted from the
end of the day they hold). Their rows leave observe.db only after the receipt matches
(`rolloff`). `apab archive verify` and `stats` read hourly files only; `apab observe detail
status` is these files' status. On the other machine:
`apab observe detail import --from /path/to/the/share --into copy-of-observe.db` (the copy is made
from the live file when it does not exist; never import into the running observer's file), then
`apab study report --db copy-of-observe.db`. The import reads a file in pieces (a day of intervals
is millions of rows), puts the coverage intervals back row for row with their ids, removes the
file's rows of `obs_coverage_days` in the same transaction (nothing counts twice), and adds the
universe rows as they were; a file found cut or wrong half-way leaves the copy untouched.
The last row of each detail table stays on the observation machine until a later row exists, then leaves with
a later file of its day (`DD.1.detail.jsonl.zst`): no table is ever emptied, so no rowid of a
file is given to another row and an import never takes a file's row for present.

## Raw archive: shipping and pruning

The design: the observation machine keeps a rolling 2-3 days. Once a day the closed hourly files are copied to a
bigger machine on the same network, each copy is verified by its SHA-256, and only verified files
may be deleted locally.

### What protects the data

- **Hashes.** When an hourly file is closed, its SHA-256 and size go into `index.jsonl` (flushed
  and fsynced; `F_FULLFSYNC` on macOS). An index line without a hash gets it computed the
  first time it is needed.
- **Crash leftovers.** A file left without an index line by a crash is found by the next ship (or
  the disk guard) and *sealed*: indexed with `"sealed": true` and `"complete"` saying whether its
  zstd frame ended. It is readable up to its last flush and is shipped like any other file. The
  file being written holds a lock and is never shipped, pruned or sealed.
- **Receipts.** A file counts as shipped only when its copy was read back (or hashed on the
  receiver) and matched. Each success appends a line to `receipts.jsonl` in the archive directory
  (file, sha256, size, dest, shipped_ms, verify mode).
- **Pruning needs a receipt.** `apab archive prune` deletes only files with a matching receipt,
  unless `--force-unshipped` is given explicitly. Each deletion is logged and leaves a tombstone
  line in `index.jsonl`.

### Commands

```sh
apab archive ship --to /Volumes/apab-archive      # copy + verify (read back) + receipts
apab archive ship --to user@receiver:/srv/apab-archive   # rsync over SSH (Linux/macOS receiver only)
apab archive ship --to ... --bwlimit 20M          # at most 20 MiB/s
apab archive prune --keep-days 3 --dry-run        # what would be deleted
apab archive prune                                 # keep-days from observe.archive_keep_days
apab archive status --json                         # for a dashboard or a script
```

`ship` exit codes: 0 everything verified; 3 the destination is unreachable (the other machine is
off or asleep, the share is not mounted or disappeared mid-copy): a normal condition, nothing is
deleted, the next run continues; 1 a file failed (named in the output); 2 bad options or missing
tools. Re-running is always safe: only files without a receipt for that destination are copied, a
`.part` left by an interrupted run is overwritten, a copy already present with the right hash is
accepted, one with a wrong hash is renamed `<name>.bad-<ms>` and copied again.

A destination on the same drive as the archive is refused (`--allow-same-drive` overrides): that
is what an unmounted mount point looks like, and a copy there protects nothing.

At the destination, next to the files, `ship` writes `MANIFEST.sha256` (standard `sha256sum`
format: `<hash>  <relative path>`, one line per file ever shipped there) and `index.jsonl`.
`apab archive verify --dir <copy>` also works on the copy.

### Settings (`[observe]`)

| key | default | meaning |
|---|---|---|
| `archive_scope` | "panel" | "panel": only the core panel's tokens; "all": every subscribed token |
| `archive_max_gb` | 250 | the archive may not grow above this |
| `archive_min_free_gb` | 5 | free space the drive must keep |
| `archive_keep_days` | 3 | shipped files older than this are deleted locally |
| `archive_resume_margin_gb` | 2 | after a pause, archiving resumes above `archive_min_free_gb` + this |
| `archive_drop_unshipped` | false | last resort: delete the oldest never-shipped files (data lost) |
| `archive_ship_to` | "" | default `--to` of `apab archive ship` |

For a machine with about 30 GB free, something like `archive_max_gb = 18`,
`archive_min_free_gb = 8`, `archive_keep_days = 2` leaves room for `observe.db` and logs. On APFS
the free space excludes purgeable space and is shared with local Time Machine snapshots; keep the
floor generous.

### The disk guard

`apab observe` runs `apab.observe.archive_guard.ArchiveGuard.check(now_ms)` about every 60 s (in a
worker thread). It reacts in this order, each step logged and recorded as a gap (`archive_pruned`;
`archive_paused` from a pause to its resume):

1. delete shipped files older than `archive_keep_days` (the rolling window, every check);
2. low on space (below `archive_min_free_gb`, or the archive above `archive_max_gb`): delete
   shipped files oldest first, even inside keep-days;
3. still low: pause archiving (observing goes on); resume automatically once free space is above
   the floor plus `archive_resume_margin_gb`;
4. only with `archive_drop_unshipped = true`: delete the oldest unshipped files, logged as a loss
   (instead of pausing: with this setting, new data wins over old unshipped data).

It never touches `observe.db` or anything that is not an archive file, and it never stops the
observation (windows, landscape, coverage): only the raw archive. A failed check is logged and
retried at the next one. `apab observe`'s status shows the guard's last state (`archive_guard`:
free GB, paused, last action and its time). Only if the guard cannot be set up does the writer's
built-in limit stop archiving for the rest of the session when the floor is reached.

### Receiver on Windows 11 (shared folder, the default)

On the receiving PC:

1. Create a folder on a big drive, e.g. `D:\apab-archive`.
2. Settings > Network & internet > Advanced network settings > Advanced sharing settings: on the
   *Private* profile turn on *Network discovery* and *File and printer sharing* (the LAN must be
   set to Private).
3. Right-click the folder > Properties > Sharing > Advanced Sharing > *Share this folder*, share
   name `apab-archive`; Permissions: give one account (best a dedicated local account with a
   password) *Change* + *Read*. Remove *Everyone*.
4. Settings > System > Power: no sleep while plugged in (or at least not at the ship time),
   otherwise the ship exits 3 and simply tries again the next day.

On the observation machine (macOS):

- Finder > Go > Connect to Server (Cmd-K): `smb://<pc-name>.local/apab-archive` (or the PC's IP),
  sign in with that account and tick *Remember this password in my keychain*. The share appears
  at `/Volumes/apab-archive`.
- From a terminal or a script: `osascript -e 'mount volume "smb://<pc-name>.local/apab-archive"'`
  (uses the keychain), or `mkdir -p ~/mnt/pc && mount_smbfs //<user>@<pc-name>.local/apab-archive ~/mnt/pc`.
- Ship: `apab archive ship --to /Volumes/apab-archive`.

SMB notes: when the mount disappears mid-copy the run ends as "unreachable" (exit 3) with the
files done so far receipted and nothing deleted. A network share may refuse or ignore `fsync`;
that alone is not an error: the read-back hash is the proof. (The read-back goes through the
sender's SMB client; it proves what the server returned, which can come from the client's cache for a
file just written. Re-checking on the PC, below, closes that gap.) Archive file names
(`YYYY/MM/DD/HH[.n].jsonl.zst`, `.part`, `.bad-<ms>`) are all valid on Windows; `ship` refuses any
name Windows would not accept.

Re-check on the PC without extra tools (PowerShell, in the share folder):

```powershell
cd D:\apab-archive
$bad = 0
Get-Content .\MANIFEST.sha256 | ForEach-Object {
    $hash, $rel = $_ -split '  ', 2
    $path = Join-Path (Get-Location) ($rel -replace '/', '\')
    if (-not (Test-Path -LiteralPath $path)) { "MISSING $rel"; $bad++ }
    elseif ((Get-FileHash -Algorithm SHA256 -LiteralPath $path).Hash -ne $hash) { "BAD $rel"; $bad++ }
}
"$bad problem(s)"
```

(`-ne` compares case-insensitively, so the lower-case manifest matches `Get-FileHash`'s upper-case
output.)

### Receiver on Linux or macOS (rsync over SSH, optional)

For a Linux/macOS receiver with `sshd`: set up key-only SSH from the observation machine
(`ssh user@receiver true` must work without a prompt), then
`apab archive ship --to user@receiver:/srv/apab-archive`. It needs `rsync` and `ssh` on the sender
(on macOS, Homebrew's `rsync` is recommended over the one macOS ships) and `sha256sum` or
`shasum` on the receiver; each copy is verified by hashing it on the receiver. Re-check there with
`cd /srv/apab-archive && sha256sum -c MANIFEST.sha256` (macOS: `shasum -a 256 -c MANIFEST.sha256`).
This mode does not work against a Windows OpenSSH server; use the shared folder there.

### A daily schedule (macOS, launchd)

A small script, e.g. `~/apab/ship.sh`:

```sh
#!/bin/sh
cd ~/apab || exit 2
SHARE=/Volumes/apab-archive
[ -d "$SHARE" ] || osascript -e 'mount volume "smb://pc-name.local/apab-archive"' >/dev/null 2>&1
.venv/bin/apab archive ship --to "$SHARE"
code=$?
# prune only deletes files with a receipt, so it is safe after any outcome
.venv/bin/apab archive prune
exit $code
```

and `~/Library/LaunchAgents/local.apab.ship.plist` (replace `USERNAME`: launchd needs absolute
paths; times are local; pick a time after 00:30 UTC
so the previous UTC day is closed):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>local.apab.ship</string>
  <key>ProgramArguments</key><array><string>/bin/sh</string><string>/Users/USERNAME/apab/ship.sh</string></array>
  <key>StartCalendarInterval</key><dict><key>Hour</key><integer>2</integer><key>Minute</key><integer>17</integer></dict>
  <key>StandardOutPath</key><string>/Users/USERNAME/apab/data/ship.log</string>
  <key>StandardErrorPath</key><string>/Users/USERNAME/apab/data/ship.log</string>
</dict>
</plist>
```

Load it with `launchctl load ~/Library/LaunchAgents/local.apab.ship.plist`. `apab archive status`
shows the last ship time and result; a run that ended "unreachable" just waits for the next day.

## The time of a record with the core's sockets

A `ws` record's time is the moment the feed HANDLED the message (`ArchiveWriter.add` stamps it
when `MarketFeed._process_frame` hands the text over), with either sockets
(`observe.core_sockets`). With Python's sockets that moment is also about when the bytes were
read (the library reads only when the loop runs); with the core's, a message is read promptly by
its actor and handled in the next drain, so the record's time includes the loop's delay with
either sockets and the format is the same. The actor's receipt time itself (closer to the network) is
not written to the archive (it would change what the records mean); it feeds the frame
wait and the status's `net_lag_ms`. A replay of an archive written with either sockets works with
the pinned tools unchanged (the records are the same kind and order per connection).

