# Use cases

Choose a use case and replace the example `mounts:` block in `/etc/pfs/pfs.yaml`. Adjust the paths to match your disks.

```yaml
# /etc/pfs/pfs.yaml
fuse:
  allow_other: true # required if Plex/Jellyfin run as a different user

# Paste the complete mounts: block here.
```

<div id="1-media-library-ssd-for-fast-writes-hdd-for-capacity"></div>

## Media library

**Goal:** Put new writes on SSDs, keep reads/listings unified, then move older files to HDDs.

!!! note "About indexed storage"
With `indexed: true`, SQLite serves directory listings. File contents are read-only through the mount. Reading a file or running maintenance can wake the disk.

**Recommended folder layout**

Keep the same relative layout on every disk:

```text
/mnt/ssd1/media/ingest/...
/mnt/ssd2/media/ingest/...
/mnt/ssd1/media/library/{movies,tv,music}/...
/mnt/ssd2/media/library/{movies,tv,music}/...
/mnt/hdd1/media/library/{movies,tv,music}/...
/mnt/hdd2/media/library/{movies,tv,music}/...
/mnt/hdd3/media/library/{movies,tv,music}/...
```

This pairs well with `path_preserving: true`.

**Suggested config:**

```yaml
mounts:
  media:
    mountpoint: /mnt/pfs/media
    storage_paths:
      - { id: ssd1, path: /mnt/ssd1/media, indexed: false }
      - { id: ssd2, path: /mnt/ssd2/media, indexed: false }
      - { id: hdd1, path: /mnt/hdd1/media, indexed: true }
      - { id: hdd2, path: /mnt/hdd2/media, indexed: true }
      - { id: hdd3, path: /mnt/hdd3/media, indexed: true }
    storage_groups:
      ssds: [ssd1, ssd2]
      hdds: [hdd1, hdd2, hdd3]
    routing_rules:
      - match: 'library/music/**'
        targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: 'library/{movies,tv}/**'
        read_targets: [ssds, hdds]
        write_targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: 'ingest/**'
        targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: '**'
        read_targets: [ssds, hdds]
        write_targets: [ssds]
        write_policy: most_free
        path_preserving: true
    mover:
      enabled: true
      jobs:
        - name: ssd-to-hdd
          trigger:
            type: usage
            threshold_start: 80 # start moving files from each SSD at or above 80% usage
            threshold_stop: 70 # stop moving files from each SSD at or below 70% usage
          source:
            groups: [ssds]
            patterns: ['library/{movies,tv}/**']
          destination:
            groups: [hdds]
            policy: most_free
            path_preserving: true
          conditions:
            min_age: 24h
```

**Tips:** Mark HDDs as `indexed: true` to reduce metadata disk touches. Use mover thresholds so the SSDs do not fill up.

<div id="advanced-mirrored-ssd-cache-with-safe-eviction-and-pin-lists"></div>

### Advanced: mirrored SSD cache and pin lists

**Goal:** Mirror movies and TV to HDD and keep recent or pinned files on SSD for playback.

Create the pin list before running the mover (`sudo touch /etc/pfs/pinned.txt`). It can start empty. To keep a file on SSD, add its path relative to the mount, or a glob, one per line. Replace the media library example’s `mover:` block with the following.

```yaml
mover:
  enabled: true
  jobs:
    # 1. Mirror new files to HDD while keeping the SSD copy
    - name: mirror-to-hdd
      trigger:
        type: manual
      source:
        groups: [ssds]
        patterns: ['library/{movies,tv}/**']
      destination:
        groups: [hdds]
        policy: most_free
        path_preserving: true
        skip_if_exists_any: true
      delete_source: false

    # 2. Zero-copy eviction from SSD when a source reaches 80% usage
    - name: evict-ssd-cache
      mode: evict
      trigger:
        type: usage
        threshold_start: 80
        threshold_stop: 50
      source:
        groups: [ssds]
        patterns: ['library/{movies,tv}/**']
        ignore_file: /etc/pfs/pinned.txt
      destination:
        groups: [hdds]
      conditions:
        min_age: 7d
```

Eviction considers all unpinned movies and TV files at least seven days old, oldest first. Each SSD stops at or below 50% usage or when eligible files run out. Before removing the SSD copy, the mover checks for a regular HDD file at the same relative path with the same size and an equal or newer modification time (to the second). Eviction does not compare file contents.

**Optional promotion.** To copy files back to SSD, put their relative paths or globs in `/etc/pfs/promote.txt`, one per line. Add the job below to `mover.jobs` only while the list contains at least one entry. Run it with `pfs move media --job promote-pinned`. Unfiltered maintenance runs also include it. Add paths to `pinned.txt` to keep their SSD copies.

```yaml
- name: promote-pinned
  trigger:
    type: manual
  source:
    groups: [hdds]
    include_file: /etc/pfs/promote.txt
  destination:
    groups: [ssds]
    policy: most_free
    path_preserving: true
    skip_if_exists_any: true
  delete_source: false
```

<div id="2-nvr-cctv-storage-tiered-retention"></div>

## Frigate

**Goal:** Write new NVR recordings, clips, and exports to SSD. Archive recordings to HDD after a minimum age.

**Suggested config:**

```yaml
mounts:
  nvr:
    mountpoint: /mnt/pfs/nvr
    storage_paths:
      - { id: ssd1, path: /mnt/ssd1/nvr, indexed: false }
      - { id: ssd2, path: /mnt/ssd2/nvr, indexed: false }
      - { id: hdd1, path: /mnt/hdd1/nvr, indexed: false }
      - { id: hdd2, path: /mnt/hdd2/nvr, indexed: false }
    storage_groups:
      ssds: [ssd1, ssd2]
      hdds: [hdd1, hdd2]
    routing_rules:
      - match: 'clips/**'
        targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: 'exports/**'
        targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: 'recordings/**'
        read_targets: [ssds, hdds]
        write_targets: [ssds]
        write_policy: most_free
        path_preserving: true
      - match: '**'
        read_targets: [ssds, hdds]
        write_targets: [ssds]
        write_policy: most_free
        path_preserving: true
    mover:
      enabled: true
      jobs:
        - name: archive-footage
          trigger:
            type: manual
          source:
            groups: [ssds]
            patterns: ['recordings/**']
          destination:
            groups: [hdds]
            policy: most_free
            path_preserving: true
          conditions:
            min_age: 24h
```

**Tips:** Use a [systemd timer](systemd.md#timer-schedules) for `pfs maint nvr` or schedule `pfs move nvr --job archive-footage` on its own.

<div id="3-mergerfs-alternative-simplest-starting-point"></div>

## Simple disk pooling

**Goal:** Pool multiple disks under one mountpoint with direct reads and writes. This is a starting point for mergerfs users who want basic pooling without indexing or tiering.

**Suggested config:**

```yaml
mounts:
  media:
    mountpoint: /mnt/pfs/media
    storage_paths:
      - { id: d1, path: /mnt/disk1/media, indexed: false }
      - { id: d2, path: /mnt/disk2/media, indexed: false }
      - { id: d3, path: /mnt/disk3/media, indexed: false }
    storage_groups:
      disks: [d1, d2, d3]
    routing_rules:
      - match: '**'
        read_targets: [disks]
        write_targets: [disks]
        write_policy: most_free
        path_preserving: true
```
