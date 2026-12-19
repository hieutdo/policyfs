# systemd

PolicyFS is designed to be operated via systemd:

- `pfs@<mount>.service` is the long-running daemon (FUSE mount).
- `pfs-index@<mount>.timer` runs indexing periodically.
- `pfs-move@<mount>.timer` runs mover periodically.
- `pfs-prune@<mount>.timer` runs prune periodically.
- `pfs-maint@<mount>.timer` runs a batched maintenance flow.

## Timer schedules

The Debian package ships these default schedules:

| Unit                      | Schedule                    | Notes                                       |
| ------------------------- | --------------------------- | ------------------------------------------- |
| `pfs-move@<mount>.timer`  | `OnCalendar=*-*-* 00:30:00` | `RandomizedDelaySec=5m`, `Persistent=true`  |
| `pfs-maint@<mount>.timer` | `OnCalendar=*-*-* 00:30:00` | `RandomizedDelaySec=10m`, `Persistent=true` |
| `pfs-prune@<mount>.timer` | `OnCalendar=*-*-* 04:15:00` | `RandomizedDelaySec=10m`, `Persistent=true` |
| `pfs-index@<mount>.timer` | `OnCalendar=*-*-* 05:30:00` | `RandomizedDelaySec=2m`, `Persistent=true`  |

You typically enable either:

- **The maint timer** (`pfs-maint`) if you want one schedule and a single maintenance window. It runs a batched flow.
- **Individual timers** (`pfs-index`, `pfs-move`, `pfs-prune`) if you want to stagger work across the day or tune each phase separately.

!!! warning "A maintenance run can skip both prune and index"
If nothing moves (for example, SSD usage stays below the start threshold), queued deletes still occupy disk space and the index is not refreshed. Use individual timers if these tasks must run independently. Run `pfs prune media` to apply queued changes or `pfs index media` to refresh metadata.

Avoid enabling `pfs-maint@<mount>.timer` at the same time as the individual timers.

## Mover filesystem permissions

The packaged `pfs-move` and `pfs-maint` services run as root unless you add a local systemd override. This lets the mover preserve source file and directory ownership without hard-coding a media user or group.

Directory creation behavior is documented under [mover destinations](config.md#destination). If an override runs the mover as a non-root user, that user must have permission to create the destination tree and apply the source ownership; otherwise the move is rejected before it can leave a partially configured directory chain.

## Inspect timer settings

Show the effective unit (including drop-ins):

```bash
sudo systemctl cat pfs-index@media.timer
```

List next runs:

```bash
systemctl list-timers 'pfs-*@media.timer'
```

## Directory layout

PolicyFS uses standard Linux locations:

- Config: `/etc/pfs/pfs.yaml`
- State: `/var/lib/pfs/<mount>/`
- Runtime: `/run/pfs/<mount>/`
- Logs: journald by default; optional file logging can be enabled via config.

## Check job output

View the last run of a maintenance job:

```bash
journalctl -u pfs-maint@media.service -n 50
```

Example output:

```
Mar 22 00:30:12 host pfs[1234]: move: moved 3 files (2.1 GB) from ssd1 → hdd1
Mar 22 00:30:15 host pfs[1234]: prune: applied 7 events (4 deletes, 3 renames)
Mar 22 00:30:18 host pfs[1234]: index: indexed 12483 files across hdd1, hdd2
```

Exit code 3 means the job ran but found nothing to do - this is normal when disks are not above the threshold or there are no deferred events.

## Common operations

Start/restart a mount:

```bash
sudo systemctl restart pfs@media.service
```

Disable all scheduled jobs for a mount:

```bash
sudo systemctl disable --now pfs-index@media.timer
sudo systemctl disable --now pfs-move@media.timer
sudo systemctl disable --now pfs-prune@media.timer
sudo systemctl disable --now pfs-maint@media.timer
```

## Package upgrades

Debian and Ubuntu package upgrades preserve existing `pfs@<mount>.service` and timer enablement.

During an upgrade, the package snapshots previously enabled mount services and timers before dpkg runs the old cleanup hooks, reloads systemd after unpack, and then restores those specific units. Aborted install or upgrade paths discard that transient snapshot instead of replaying it later.

That means a mount such as `pfs@media.service` and any enabled maintenance timers come back after the package upgrade without needing a manual `systemctl enable` pass.

Packaged unit files live in the distro-managed vendor unit directory; keep local changes in `/etc/systemd/system/*.d/` drop-ins rather than editing vendor files in place.

Newer Debian and Ubuntu packages also migrate legacy packaged copies under `/etc/systemd/system/pfs*` back to the vendor unit directory and rewrite stale wants links, while leaving drop-ins under `*.d/` alone.

Package removal and purge also clean up PolicyFS wants links so reinstall does not silently resurrect old enablement.

## Overrides

Use drop-ins instead of editing vendor unit files:

```bash
sudo systemctl edit pfs@media.service
```

To change a timer schedule, edit the timer unit:

```bash
sudo systemctl edit pfs-index@media.timer
```

Example override:

```ini
[Timer]
OnCalendar=
OnCalendar=*-*-* 03:00:00
RandomizedDelaySec=0
```

Then reload and restart the timer:

```bash
sudo systemctl daemon-reload
sudo systemctl restart pfs-index@media.timer
```
