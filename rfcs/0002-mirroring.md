# RFC 0002: Mirroring

Status: accepted

Depends on: RFC 0001

## Summary

The mirror service replicates a registered SlateDB database into another
object-store root: another bucket, region, or cloud. It copies immutable
objects and commits manifests at the target as the atomic step. The target
is a SlateDB database root, but while mirroring is enabled, Sleet is the
only process that writes target manifests.

Mirroring supports disaster recovery, read replicas, backups, and
migrations. All modes run the same sync pass. Mode and retention settings
decide when the pass runs and which old target objects Sleet later removes.

This RFC extends RFC 0001. Placement, config layering, and the process model
apply unchanged unless stated otherwise.

## Motivation

Operators often need a SlateDB copy in another bucket, region, or cloud.
Some copies are warm standby databases. Others are backup roots with restore
points or read replicas. The copy must remain readable at every committed
manifest and must not depend on mirror state stored outside the source and
target object stores.

Sleet schedules shared background services. This RFC adds a mirror service
that uses the same scheduler while keeping the mirror protocol stateless.
The target's highest manifest id is the watermark.

## 1. Goals

1. **Disaster recovery**: a warm standby in another region or cloud, with
   bounded data loss (RPO ~ WAL lag), that fails over by being opened as an
   ordinary database (§3).
2. **Read replicas**: a near-realtime, always-consistent replica for serving
   reads in another region or cloud, read by tailing the target's manifest
   sequence (§5, §11.2).
3. **Backups**: point-in-time, incremental, verifiable snapshots with
   retention independent of the source (§7).
4. **Migration**: move a database between buckets, regions, or clouds with
   downtime bounded by the final WAL delta (§11.5).

## 2. Non-goals

- No data-plane involvement: replica readers open the target directly.
- No cross-root fencing. SlateDB's epochs fence within one root; nothing on
  the target side can stop a writer on the source. Stopping source writers
  at failover is outside Sleet.
- No logical transformation: v1 copies bytes. Filtering, format changes, and
  re-compaction at the target are out (§11.3).
- No mirror chains: a destination can never itself be a registered database
  (§9), so mirroring a mirror is not expressible.
- The fleet root (`sleet.toml`, `dbs/`, `nodes/`) is not mirrored;
  mirroring is per database.
- Databases that are clones (`external_dbs` set) or that use a separate WAL
  object store cannot be mirror sources (§11.4).

## 3. Model

Mirroring builds on three properties of SlateDB's layout:

- Every object under a database root is immutable and uniquely named
  (`manifest/<id:020>.manifest`, `wal/<id:020>.sst`,
  `compacted/<ulid>.sst`) except the `gc/*.boundary` files. New state is
  always a new manifest id committed with create-if-absent.
- A checkpoint is manifest metadata (`id`, `manifest_id`, `expire_time`)
  that pins a manifest and, transitively, every object it references against
  GC.
- Gaps in the manifest id sequence are normal: manifest GC deletes old
  unpinned versions below the latest.

Each registered database may name **mirror targets** (§9): destination roots
the mirror service copies to. A target is a URL, never a registry entry. The
mirror copies the source's immutable objects to the same relative names
under the target root, commits manifests, then advances the target's
manifest boundary. Three invariants define a valid target:

1. **Completeness**: the target's latest manifest always has its full
   closure present. The closure is the manifest's own data objects (the L0
   and sorted-run SSTs of every tree, the root and each RFC-0024 segment,
   under `compacted/`, and WAL SSTs above `replay_after_wal_id`) plus, for
   each live checkpoint in its list, the pinned manifest and that manifest's
   data objects. One level only, matching what GC preserves at the source: a
   pinned manifest's own checkpoint entries are history, may point at
   manifests GC has already deleted, and resolve nowhere. Readers and GC
   follow only the latest manifest's list, so the source guarantees nothing
   deeper.
2. **Single writer**: the mirror task is the only process that writes
   manifests under the target root. External copiers (§8) write only `wal/`
   and `compacted/`.
3. **Readable head**: the target's inclusive manifest boundary is always
   below its highest manifest. After a completed pass at manifest `L`, the
   boundary is `L - 1`. A checked latest-manifest read therefore rejects
   every older cached id and accepts `L`.

Completeness makes the target a valid SlateDB database at every instant: the
latest manifest and every checkpoint-pinned manifest open. Single-writer
holds because any other manifest committer would fork the target's history
away from the source. The readable-head invariant lets
`DbReaderMode::FollowLatest` cross the gaps in the copied manifest sequence
(§5).

Never copied: `compactions/` (job claims and epochs are root-local; a
coordinator later started against the target builds fresh state) and source
`gc/*.boundary` files (source-local state). Sleet advances the target's
`gc/manifest.boundary` as derived mirror state; other target boundaries are
absent until the target goes live and its own services create them.
Zero-byte WAL fence objects are ordinary `wal/` objects and copy like any
other.

## 4. The sync pass

Every mode runs the same pass:

1. **Watermark.** LIST `manifest/` at the target; the highest id `W` is the
   last committed state. The target manifest boundary is derived from this
   watermark, not an independent progress record.
2. **Read.** Read the source's latest manifest `L`. Reject clones and a
   recorded separate WAL store. V2 manifests omit the WAL store location,
   so check for a WAL object under the source root with an id at least
   `max(1, L.next_wal_sst_id - 1)`. A writer creates a fence on open,
   and source GC retains the replay boundary and later WALs.
   If `L = W`, advance the target manifest boundary to `L - 1` to repair
   a crash after a prior manifest commit. Continuous mode keeps tailing
   (step 7).
3. **Diff.** Enumerate the closure of `L` (§3): `L`'s data objects and
   those of every manifest a live checkpoint in `L` pins. A live checkpoint
   whose pinned manifest is already gone means the checkpoint was deleted
   after `L` was read and manifest GC caught up; the pass restarts against
   the new head rather than commit `L` with a live entry that resolves
   nowhere. `specs/mirror.fizz` pins this: skipping the vanished manifest
   instead would break completeness at the target. Read `W`'s manifest back
   from the target and subtract its closure, which is fully present
   (invariant 1) and kept by prune (§7), so shared objects need no check and
   no copy. The subtraction needs nothing beyond `W`'s own manifest: a
   checkpoint live in both pins the same immutable manifest already fetched
   for `L`, and one live only in `W` cannot contribute to `L`'s closure.
   What remains is the candidate list; the target's data directories are
   never listed. WAL candidates are HEAD-checked: the tail (step 7) often
   copies them before the pass, and WALs above `W` are never pruned, so a
   hit is final. Compacted candidates are the copy list: the builtin and rclone
   copiers copy them outright. Names are unique and content immutable, so a
   re-copy is harmless and restarts `min_age`. The external copier HEADs
   each compacted candidate and backfills the misses, which the pin makes
   safe: a pinned pass's closure is spared by prune (§7). With no watermark
   (seeding) the candidates are the whole closure, and the external copier
   LISTs the target once rather than HEADing it per object. If there are no
   compacted candidates and no WAL misses, everything the commit references
   is protected without a pin: commit (step 5) directly. This covers
   checkpoint-only changes such as an operator checkpoint, an expiry strip,
   or a prior pass's unpin.
4. **Pin and copy.** Create a source checkpoint named for the target
   (`sleet-mirror:<target-name>`), lifetime `checkpoint_lifetime`, refreshed
   at half-life while the pass runs; a pass whose pin lapses restarts
   instead of committing. A checkpoint pins the manifest its own creation
   commits, so the pass adopts that manifest as `L` and rediffs. Nothing is
   copied yet, so the slip costs a few manifest reads. Once created, the pin
   is deleted on any post-pin failure or restart (rediff, planning, copy, or
   commit) as well as on completion (step 6). Then the copier works the
   candidate list (step 3). No manifest commits until the whole closure is
   present.
5. **Commit.** PUT the closure's manifests in ascending id order, `L` last,
   each with create-if-absent. On the pinless path (step 3), check the target
   manifest boundary against `L` before each manifest PUT and restart if the
   boundary has already reached or passed `L`; this narrows the window for a
   delayed pinless pass to land a stale manifest after a rival has moved on.
   After `L` is durable, monotonically advance the target's inclusive
   manifest boundary to `L - 1` with SlateDB's conditional-update protocol.
   For `file://` targets, whose object-store adapter has no conditional
   update, a persistent sidecar lock serializes atomic boundary-file
   replacement across processes. The ordering keeps a manifest strictly above
   the boundary at every instant.
6. **Unpin.** Delete the pin. The deletion writes one more source manifest;
   the next pass commits it through step 3's pinless path, converging `W` to
   the source's head. A pin stands only while data objects copy, so a
   caught-up mirror holds no checkpoints and an idle database sees no
   manifest churn from being mirrored.
7. **Tail** (continuous mode, runs between passes). Copy WAL SSTs above
   `L`'s `next_wal_sst_id` in ascending id order as they appear at the
   source. WAL ids are dense, so the tail poll is one GET of the next
   expected id, cheap when idle. SlateDB's replay discovers WALs by
   probing the store past the manifest's recorded state
   (`TableStore::last_seen_wal_id`), so a writer opening the target later
   replays the copied tail exactly like one recovering from a crash. Copying
   in id order means the target never has a WAL gap.

The pass syncs `W` directly to `L`; it cannot replay intermediate manifests.
Only `L` and checkpoint-pinned manifests are protected at the source, so
objects exclusive to unpinned intermediates may already be deleted. Skipping
is safe because manifest id gaps are already normal.

Ascending commit order preserves completeness. A checkpoint pins the
manifest that was latest at its creation, so an entry's `manifest_id` never
exceeds the id of the manifest carrying it, and ascending order lands every
referenced manifest before its referencer. Each transiently latest manifest
during a commit is therefore complete; the only entries in it that can
dangle are checkpoints that died before `L`, and those resolve nowhere at
the source either. Readers reach checkpoints only through the latest
manifest's list and can already race a deletion between listing and opening.

Duplicate mirror tasks are safe. Manifest commits use create-if-absent, and
a race to write the same source manifest body is not a fork.
Boundary updates are monotonic conditional writes, so an older task cannot
move the boundary backward and a newer task advances it only after its head
is complete. `specs/mirror-race.fizz` pins this: two interleaved passes
preserve completeness and the readable-head invariant, and commit identical
bytes on collision.

## 5. Reading a mirror

Replica readers use `DbReaderMode::FollowLatest`. Its cached latest-manifest
lookup first probes the immediate successor, which may be absent across a
mirror gap. It then checks the cached id against
`gc/manifest.boundary`. Once a pass advances the boundary to `L - 1`, every
older id is rejected, the cache is invalidated, and the retry lists
`manifest/` to discover `L`. Read freshness is the reader's poll cadence
plus mirror lag.

Retention sets the read grace. Prune is the only deleter at a target (§7)
and keeps every restore point for `keep`, so a tailing reader has at least
`keep` on any manifest it follows; unset retention deletes nothing. `keep`
must exceed the longest scan a replica runs. Specific manifest reads are
unchecked against the boundary, so retained restore points and explicit
checkpoints below it remain readable.

For a long-lived consistent snapshot, create a named checkpoint at the
source: it arrives in the next copied manifest, mounts at the target by id
(`DbReader` with an explicit checkpoint is read-only), and prune keeps its
closure while it lives (§7).

## 6. Modes

- **`continuous`**: the pass plus the WAL tail, on a `poll` cadence with
  idle backoff. RPO is one poll plus tail copy time. Without `retention`
  (§7) nothing is deleted at the target: superseded objects accumulate until
  the target is opened live and its own GC reclaims them.
- **`periodic`**: one pass every `interval`, no WAL tail. Each committed
  manifest is a point-in-time cut. Scheduling is stateless: a pass runs when
  the target's latest manifest's `LastModified` is older than `interval`.
- One-shot: `sleet mirror sync <root> <db> <target>` runs a single pass
  regardless of mode.

Cost differs by mode. Continuous copies every compaction rewrite, so
cross-store transfer scales with ingest times one plus the compaction write
amplification. A periodic interval longer than the compaction cycle copies
only surviving SSTs. Request cost is independent of the target's size: a
pass reads the closure's manifests and spends one operation per candidate
(§4). A caught-up mirror costs one manifest read per poll and holds no
checkpoints (§4), so mostly-idle databases stay cheap under fleet-wide
targets (§9).

## 7. Retention and backups

A target's committed manifests are its restore points. With a target's
`retention` table set (§9), the pruner, in either mode, keeps two tiers:
restore points (the latest manifest and every manifest younger than `keep`)
and closure support (for each restore point, the manifests its live
checkpoints pin). Support is one level, matching the closure (§3): support
manifests are kept for their objects, and their own checkpoint entries may
dangle. If a kept restore point is missing any of its own data objects, prune
still retains the manifest and its remaining referenced objects and logs a
warning rather than cascading deletion into a damaged backup. Everything else
is deleted: the manifests, then data objects unreferenced by any kept
manifest and older than `min_age`.

Two guards hold data-object deletion back from in-flight passes, both derived
from one source latest-manifest read after listing the target. First, the
pruner spares every object in the source's latest closure (§3), counting
checkpoint entries whether or not they have expired. Retiring them is source
GC's job. Any failure reading the source fails closed for both guards and
stops data-object deletion entirely. A pass's pin puts its adopted manifest
in that closure, so a running pass's whole reference set is spared. Listing
before reading makes the guard exact: any object at the target at list time
that a later pass commits a reference to was already in the source's closure
at read time, because objects arrive at the target only after they exist at
the source, an object dropped from the manifest never returns, and a pin
resolves through checkpoint entries already present at the read. Reusing
objects found at the target, whether staged by a crashed pass or delivered
early by an external copier (§8), is therefore safe.

Second, from that same source manifest's checkpoint list, while any
checkpoint named for the target exists, the pruner deletes nothing newer than
the oldest one's `create_time` less `min_age` (clock slack): staging follows
pinning (§4), so a pass's fresh copies survive even when a checkpoint they
support is deleted mid-pass and drops out of the source's closure. A crashed
pass's pin expires and source GC strips it, freeing its orphans to the next
prune. The WAL tail above the latest manifest is never pruned.

Pruning deletes directly rather than using RFC-0026's boundary-gated delete
operation. The mirror's manifest boundary already permits every historical
manifest deletion, and prune still decides which restore points remain. A
stale task re-creating a pruned manifest lands below `latest`, unreachable to
tailing readers and refused by restore when its data objects are absent, and
is removed once its `LastModified` ages past `keep`; target commits carry no
writer state to lose. Unset retention keeps everything. On a continuous
target, a short `keep` bounds growth at roughly the source's active set plus
one `keep` window of churn.

Pruning is the only deletion that may run against a target. SlateDB's own GC
cannot: it commits manifests (a CAS that strips expired checkpoints), which
violates single-writer (§3), forks the target's history from the source's,
and wedges the next pass, whose create-if-absent finds the source's next id
already taken. The pruner deletes without writing manifests. Once a target
goes live (§11.5) it is an ordinary database and normal GC applies.

Support is judged per restore point because deletion outruns expiry: delete
a 90-day checkpoint on day 40 and newer manifests drop its entry, but a
day-20 restore point (`keep = 30d`) still carries it, live until day 90.
Judged against the latest list alone, prune would delete the pinned
manifest, restore at the day-20 point could not build its closure, and
byte-copy leaves no way to strip the dangling entry. Expired entries are
harmless: they count nowhere.

Restore points map to wall-clock time by the manifest's sequence tracker, so
`--at` accepts a manifest id or a timestamp. A timestamp selects the newest
restore point at or before that time; resolution is bounded by the tracker's
sampling interval (60s stock). For timestamp lookups, restore skips a
non-latest manifest referenced as checkpoint support by a newer manifest when
its own data objects are present and only its own historical live checkpoints
dangle. Any missing data object, or any incomplete closure on a manifest not
referenced as support (including `latest`), fails rather than silently
restoring older data.

`sleet mirror restore <backup-url> <dest-url> --at <point>` is a one-shot
pass with the chosen manifest as `L`, copying its closure to the destination
and committing it. Before writing to the destination, restore verifies that
every manifest and data object in the chosen closure exists at the backup.
`--at` must name a complete restore point: a support manifest's own live
entries may dangle, and restore fails without modifying the destination
rather than commit an incomplete closure. The destination must be empty;
restore refuses anything else and never deletes, so rolling back in place
means restoring to a fresh root and repointing clients. The destination is
then an ordinary database at that point.

## 8. Copiers

`copier` selects who moves data objects. Sleet always commits manifests; the
copier moves only `wal/` and `compacted/`.

- **`builtin`**: Sleet streams objects between the two stores itself,
  `copy_parallelism` objects at a time.
- **`rclone`**: Sleet computes the object list per pass and drives
  `rclone copy --files-from` for the data directories, then commits
  manifests itself. rclone never touches `manifest/`. Because rclone treats
  `--files-from` as a filter and exits zero when listed source objects are
  absent, Sleet HEAD-checks every listed object at the target after rclone
  exits zero and restarts the pass on any miss. The binary path is a node
  flag (`--rclone`).
- **`external`**: bucket replication configured outside Sleet (S3 CRR/SRR,
  GCS Storage Transfer, Azure object replication) ships the data
  directories; the mirror task diffs the closure as usual, backfills missing
  objects through the builtin path, and commits manifests. Backfill covers
  what replication does not deliver: objects predating the replication rule
  (seeding). Prune never deletes an object a later pass will reference (§7),
  so replication is never asked to redeliver. The replication must cover
  only `wal/` and `compacted/` and must not replicate delete markers: a
  propagated delete could remove an object a committed target manifest still
  references. None of these services support regex or glob filters, only
  anchored key prefixes: S3 rules are include-only (two rules per database,
  1,000 rules per bucket configuration), GCS Storage Transfer has anchored
  `includePrefixes`/`excludePrefixes` (1,000 each), Azure `prefixMatch` is
  include-only. The caps also rule external copiers out as fleet-wide
  defaults (§9).

## 9. Configuration and placement

Mirroring is configured on the source: a database's `[mirror.targets]` table
names its destinations, and `mirror` joins `services` like any other
service. Targets are part of the shared `[database]` shape, so fleet-wide
targets live in `sleet.toml` and per-database files override them per-field,
matched by target name, with the usual precedence: built-in defaults ->
`[database]` -> `dbs/<db>.toml`.

`url` is the destination root. On its own it is an exact destination for one
database. Adding `source_prefix` turns the target into a mapping: it applies
to every database under the prefix and sends each one to `url` plus its path
with the prefix stripped, so the fleet target below mirrors
`s3://user-data/tenant1/db1` to `s3://dr-bucket/mirrors/tenant1/db1`.
Prefixes match at path-segment boundaries (`s3://user-data` does not capture
`s3://user-database/x`), and stripping a fixed prefix cannot send two
databases to the same place. For precedence the two fields travel together:
a layer that sets either overrides both. A database with no applicable
target does not mirror; that is how a fleet target is scoped to one bucket
or prefix, and `status` lists databases left uncovered (§10).

```toml
# sleet.toml: databases under s3://user-data mirror to the DR bucket
[database]
services = ["gc", "compactor-coordinator", "compaction-workers", "mirror"]

[database.mirror.targets.dr]
url = "s3://dr-bucket/mirrors"
source_prefix = "s3://user-data"
mode = "continuous"             # continuous | periodic
copier = "builtin"              # builtin | rclone | external
poll = "10s"                    # continuous: pass and tail cadence
# interval = "24h"              # periodic: cadence between passes
# min_age = "300s"              # prune deletion age floor
# checkpoint_lifetime = "15m"   # source pin checkpoint TTL
# copy_parallelism = 8          # builtin: concurrent object copies
```

```toml
# dbs/<percent-encoded source url>.toml: overrides for one database
[mirror.targets.dr]
disabled = true                 # opt out of the fleet-wide target

[mirror.targets.replica]        # read replica
url = "s3://eu-replica/db1"
mode = "continuous"

[mirror.targets.backup]         # add an explicit second target
url = "gs://backups/db1"
mode = "periodic"
interval = "24h"

[mirror.targets.backup.retention]   # restore-point retention (§7)
keep = "30d"
```

Opting out is explicit, because per-field fall-through cannot unset an
inherited target: `disabled` is an ordinary overridable field. A database
mirrors when its resolved services include `mirror` and at least one enabled
target applies; zero targets is a no-op, not an error. Removing or disabling
a target stops that mirror and leaves the destination valid at its
watermark. The target name is an identity: it keys placement and names the
source pin (§4), so renaming one moves its placement and abandons its
checkpoints to expiry.

Placement extends the pair to a triple: each enabled `(database, mirror,
target)` goes to the top-ranked live node offering the service (heartbeat
letter `m`) under the frozen rendezvous hash. `--max-mirror-jobs` caps
concurrent `(database, target)` jobs per node. Mirror nodes must reach both
source and destination stores; placement does not consider reachability.

## 10. Observability

`sleet status --mirrors` reads source and destination heads per `(database,
target)` and reports lag as manifests behind, WAL ids behind, and estimated
seconds. Source and target sequence numbers are mapped through the sequence
tracker. It also flags destination collisions and lists databases with no
applicable target (§9). Mirror task state is reported in the heartbeat body
like other services.

A commit proves its closure by induction: what it shares with `W` was proven
by `W`'s commit, and the pass copies or checks every candidate (§4). A
deletion outside prune (§7) breaks the proof; re-checking a target's
closures after the fact belongs in a SlateDB admin command (§11.6).

## 11. Future work

### 11.1 Projected manifests

Byte-copy makes the target passive. A projected mode would decode the source
manifest and commit an equivalent one through the sequenced protocol at the
target, preserving target-local state: reader-managed checkpoints, retention
checkpoints, stock GC. The target becomes a first-class database while data
objects stay byte-copied. This needs a public manifest write API upstream.

### 11.2 Boundary-free reader (SlateDB contribution)

The target manifest boundary makes `DbReaderMode::FollowLatest` cross a
gapped manifest sequence (§5). SlateDB could instead make a missing
immediate successor fall back to listing. A mirror could then omit the
mutable target boundary while retaining the same reader behavior.

### 11.3 Logical mirroring

Ship only the WAL and run an independent compactor at the target. This cuts
cross-store transfer from ingest times write amplification to roughly ingest,
at the cost of a physically divergent target and a second compaction
protocol.

### 11.4 Excluded sources

Clone sources can be supported by copying the parent's referenced SSTs to
matching relative paths, or by inlining them. Databases with a separate WAL
object store can be supported by mirroring both stores.

### 11.5 Promotion

`sleet mirror promote <root> <db> <target>`: run a final pass while the
source is reachable, disable the target in the source's registry file, and
report the manifest and WAL id the destination ends at. Until then, going
live is manual: disable the target to stop the mirror, then open the
destination; the first writer bumps `writer_epoch` and replays the copied
WAL tail, and a coordinator bumps `compactor_epoch` and builds fresh
compaction state. Epochs fence within one root only, so sequencing source
writer shutdown around the switch stays outside Sleet (§2).

### 11.6 Closure verification

Add a SlateDB admin command that re-checks a database's manifest closures
(existence, sizes, bytes) against its root. The closure walk is the same for
a mirror target as for any database, so the check belongs upstream rather
than in Sleet. Entries of checkpoints retired at the source may dangle at a
target (§3) and would need a flag or a source to judge against.

## Open questions

1. Resolved: SlateDB's public `VersionedManifest` accessors cover the
   closure (the root and segment trees, checkpoints, and the WAL window),
   and Sleet constructs object names itself; the name formats are frozen in
   `src/mirror/layout.rs` and pinned by tests.
2. Racing mirror tasks can briefly create two pin checkpoints; both expire,
   so this is waste, not a hazard. A create-if-name-absent checkpoint API
   upstream would remove it.
3. Periodic scheduling keys off the target manifest's `LastModified`
   (object-store clock). This is coarse but stateless. Does an explicit
   schedule anchor justify new state?
4. The WAL tail poll is one GET when caught up, but a far-behind continuous
   mirror probes many ids. At what lag should it switch to a LIST?
