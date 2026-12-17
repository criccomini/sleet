# RFC 0001: Sleet fleet coordination

Status: accepted

## Summary

Sleet runs SlateDB background services for many databases from a shared pool
of stateless processes. Each process points at one object-store root, writes a
heartbeat there, reads the database registry, and computes the work it owns.

The fleet root is the only coordination dependency. Sleet does not run a
leader election protocol and does not store assignments. When two processes
briefly run the same service for the same database, SlateDB's own fencing and
compare-and-swap operations decide what takes effect.

## Motivation

SlateDB databases need background work: garbage collection, compaction
coordination, compaction execution, and optional mirroring. Running all of
that work in every writer process wastes capacity and makes large fleets hard
to operate.

Sleet moves that work into a small fleet of nodes. Operators register the
database roots they want managed. Nodes then split the work by hashing the
registered database URLs against the live node set.

The design uses object storage, the shared service every SlateDB deployment
already has. Adding ZooKeeper, etcd, or a custom coordinator would make
safety depend on another system.

## Non-goals

- Sleet is not a proxy. Clients keep opening SlateDB database roots directly.
- Sleet does not coordinate writers or readers.
- Sleet does not discover databases automatically in this RFC.
- Sleet does not add a lock service. SlateDB's manifest CAS, epochs, and
  compaction job claims remain the mutual exclusion mechanisms.

## Fleet root

Every Sleet node receives a fleet root URL:

```sh
sleet run s3://ops/sleet --node-id sleet-1
```

The root contains policy, the database registry, and node heartbeats:

```text
<root>/
  sleet.toml
  dbs/<percent-encoded-database-url>.toml
  nodes/<node-id>.<service-letters>.json
```

Nodes read the same tree and compute the same assignments when their views of
the tree match. No file under the root records "node X owns database Y".

## Registry

A file under `dbs/` registers a database. The file name is the canonical
database URL, percent-encoded, with `.toml` appended. The file contents use
the same shape as the `[database]` table in `sleet.toml`.

Registry states:

- no file: Sleet does not manage the database
- empty file: Sleet manages it with fleet defaults
- `services = []`: Sleet keeps it registered but runs no services

Operators can create registry files directly or use:

```sh
sleet register <fleet-root> <database-url>
```

`register` canonicalizes the database URL before writing the file. That keeps
two spellings of the same root from becoming two registry entries. `status`
reports registry entries that alias after canonicalization.

Deleting the registry file unregisters the database.

## Configuration

`sleet.toml` carries fleet-wide defaults:

```toml
[node]
heartbeat_interval = "10s"
heartbeat_timeout = "30s"
config_poll = "1m"

[database]
services = ["gc", "compactor-coordinator", "compaction-workers"]

[database.compaction-workers]
count = 1
```

Sleet resolves each database config in this order:

1. built-in defaults
2. `[database]` in `sleet.toml`
3. the database file under `dbs/`

Fields fall through independently. A database file can override one GC
setting without copying the rest of the fleet policy.

The `[database]` shape includes:

- `services`
- `gc`
- `compactor-coordinator`
- `compaction-workers`
- `mirror`, defined by RFC 0002

GC, coordinator, and worker settings map to SlateDB options. Sleet keeps the
Rust `serde` types in `src/config.rs` as the source for the generated schema
at `schema/config.schema.json`.

The loader checks constraints the schema cannot express, including:

- `heartbeat_interval` must be shorter than `heartbeat_timeout`
- intervals must be positive
- service names must not repeat
- resolved options must stay within their allowed bounds

Nodes reread `sleet.toml` and list `dbs/` every `config_poll`. A node that
cannot read the new view keeps the last valid one. Registry listings include
size and ETag. Empty files require no GET; truncating an override file to
empty clears its cached override so fleet defaults apply immediately. Nodes
refetch changed overrides and re-validate unchanged cached overrides in memory
against the current `sleet.toml`. Returning to strict parsing also rechecks
unchanged overrides in which the node previously skipped fields. An invalid
override keeps its last good version only while that version still validates
against the current `sleet.toml`; otherwise the node disables that database
with a warning, matching a fresh read.

## Heartbeats

Each node writes one heartbeat object every `heartbeat_interval`:

```text
nodes/sleet-1.cgmw.json
```

The service letters are sorted:

| Letter | Service |
| --- | --- |
| `c` | `compactor-coordinator` |
| `g` | `gc` |
| `m` | `mirror` |
| `w` | `compaction-workers` |

`node_id` must be 1 to 128 characters, using letters, numbers, `_`, and `-`.

Placement uses only the heartbeat object name and `LastModified`. The body is
for observability. It carries the Sleet and SlateDB versions and service
state summarized for `sleet status`. Readers ignore unknown fields in the
body. The heartbeat `version` changes only for incompatible formats.

A reader considers a node live when the heartbeat object is younger than
`heartbeat_timeout`. The timestamp comes from object storage. Local clock skew
can change when failover happens, but it does not create a safety dependency.

A node always includes itself in its own live set with its own configured
services, overriding any stale or previous-role heartbeat entry in the
listing. If its heartbeat appears stale, the node has no reliable proof that
it should stop. Counting itself can cause duplicate work during a skewed view.
Counting itself out can leave its current work idle.

When a node changes its offered services, it writes a heartbeat under the new
service suffix. Housekeeping deletes any older heartbeat with the same
`node_id` and a different suffix. If two names are visible for one `node_id`,
the object with the latest `LastModified` wins.

A clean shutdown cancels owned tasks, waits up to 30 seconds for them to
stop, then deletes the heartbeat. `sleet run` starts a clean shutdown on
SIGINT or SIGTERM. Any node may delete other nodes' heartbeats whose
`LastModified` is at least `10 * heartbeat_timeout` behind its own heartbeat's
`LastModified`; comparing object-store timestamps avoids deleting live peers
under local clock skew, and housekeeping never deletes the node's own active
heartbeat.

## Placement

Sleet uses rendezvous hashing over the database and service key. Each live
node that offers the service receives a score. The highest scores own the
work.

Ownership rules:

- `gc`: the top-ranked node owns `(database, gc)`
- `compactor-coordinator`: the top-ranked node owns
  `(database, compactor-coordinator)`
- `compaction-workers`: the top `count` nodes own
  `(database, compaction-workers)`
- `mirror`: RFC 0002 extends the key with the target name

If fewer worker nodes are live than `count`, every live worker node polls that
database.

Removing a node moves the assignments it owned. Adding a node moves the
assignments whose score it now wins. Nodes recompute ownership each heartbeat
tick from the registry, resolved config, and live node set.

Starting in 0.3.0, the score is the unsigned 64-bit SipHash-2-4 result
with both 64-bit key words set to zero. Hash the UTF-8 bytes of the
canonical database URL, service name, and node ID in order, with a single
NUL byte between fields and no trailing delimiter. For mirror placement,
insert the target name between `mirror` and the node ID. Sort by descending
score, breaking ties by ascending node ID in byte order.

Versions 0.1 and 0.2 use FNV-1a 64 over the same bytes. During an upgrade
across the 0.3 boundary, nodes can compute different owners from the same
live set. An assignment can have duplicate owners or none until all nodes
use the same hash and their views converge.

## Process model

`sleet run <root>` is a Tokio process. The Rust API runs the same node loop
through `Fleet::run_node`; its caller owns the runtime, tracing subscriber,
and cancellation signal. Command-line flags cover node-local settings:

- `--node-id`
- `--services`
- `--max-mirror-jobs`
- `--rclone`

`--max-mirror-jobs` defaults from the machine's available parallelism.
Compaction concurrency is bounded per database by the resolved
`compaction-workers` config (`max_concurrent_compactions`), not per node. A
large fleet can run specialized nodes, for example worker-heavy machines
with:

```sh
sleet run <root> --node-id worker-1 --services compaction-workers
```

Each owned assignment runs as a supervised task. Sleet starts and cancels
tasks as placement changes. One-shot commands read object storage and exit.
The `Fleet` Rust facade exposes the same one-shot operations in process.
Nodes do not serve a network API.

The CLI and Rust facade open the fleet root, databases, and mirror
destinations from their URLs. Credentials and provider settings come from
the process environment. One process therefore needs access to every store
that its offered services may own.

## Services

GC runs SlateDB garbage collection in long-running mode. Per-resource
`interval`, `min_age`, and `dry_run` values come from resolved config. WAL
fence GC dry-runs by default. Duplicate GC is safe because SlateDB GC honors
checkpoints, compaction low-watermarks, and boundary files.

Compactor coordinators run SlateDB's standalone coordinator mode. A coordinator
polls manifests, schedules jobs in `.compactions`, reclaims jobs whose worker
heartbeat expired, and commits completed compactions to the manifest.

Compaction workers poll `.compactions` on `compactions_poll_interval`, claim
scheduled jobs with CAS, execute the compaction, heartbeat while working, and
write back the result. Placement chooses who polls. Job claims choose who
performs a specific job.

Mirroring copies immutable database objects to another root and commits
target manifests. RFC 0002 defines its config and protocol.

## Failure behavior

Sleet treats placement as an efficiency decision. Safety belongs to SlateDB.

Temporary duplicate ownership can happen after stale reads, partitions, clock
skew, or a node restart. GC deletes are idempotent. Coordinator manifests are
fenced by `compactor_epoch`. Workers compete through `.compactions` claims.
RFC 0002 covers mirror commits: create-if-absent with identical manifest
bodies.

Temporary missing ownership can happen while views converge. Work waits for a
later poll.

Expected convergence:

| Change | Bound |
| --- | --- |
| clean node exit | next heartbeat list |
| dead node | about `heartbeat_timeout` |
| registry or config edit | `config_poll` plus one heartbeat tick |

Nodes must reach every database required by the services they offer. Placement
does not test network reachability or credentials.

## Coordinator fencing

A running coordinator can be fenced by a newer `compactor_epoch`. Sleet
treats that as evidence of view skew. The fenced task waits one
`heartbeat_interval`, then reruns. Rerunning bumps the epoch again if the task
still owns the assignment.

The daemon recomputes placement on its normal tick and cancels tasks whose
assignments moved. The wait gives the rival daemon the same opportunity to
stand down. Once nodes use the same placement hash and observe a stable
fleet, their views converge within `config_poll` plus one heartbeat tick.
Repeated fencing can stall compaction while the nodes disagree.

## Observability

`sleet status` derives fleet state from object storage:

- node liveness, roles, and versions from `nodes/`
- database intent from `sleet.toml` and `dbs/`
- placement by running the same rendezvous hash
- compaction queue depth when `--compactions` is set
- mirror lag when `--mirrors` is set

The daemon writes structured logs per service assignment. It does not expose
metrics or a network API. Programs can derive the same status in process
through the Rust facade.

## Scaling

Coordination traffic scales with the number of nodes. Each node writes one
heartbeat and lists `nodes/` once per heartbeat tick. Each node lists `dbs/`
once per `config_poll`.

Fleet state scales with the number of registered databases: one registry file
per database. At large fleet sizes, listing `dbs/` is the first pressure
point. An inventory-backed registry is future work.

Database traffic scales with enabled services and their polling intervals.
GC, coordinators, and workers poll each managed database on their configured
intervals. The current model starts one task per owned database and service.
A multiplexed upstream poller could reduce task count later.

## Compatibility

The following formats are stable once a release depends on them:

- registry file names
- heartbeat object names
- service letters
- rendezvous hash algorithm, keys, and tie break (since the 0.3 change)
- JSON schemas generated from config, heartbeat, and CLI response types

The supported Rust facade follows the crate's semantic version. Internal
protocol modules and test seams are not part of that compatibility surface.

New heartbeat body fields are compatible because readers ignore unknown
fields. Config compatibility is defined per field. New optional fields
must preserve existing behavior when absent. Fleet and registry readers
reject unknown fields by default. Setting `allow_unknown_fields` to true
at the root of `sleet.toml` makes both readers skip unknown fields.
Daemon logs and status queries report the skipped paths. Known fields
retain their type and semantic checks. The release schema describes
canonical field names.

New enum values, changes to a field's type or meaning, and removal of a
field require a migration. A renamed field may retain the old spelling
as an alias during migration.

## Future work

Sleet can size worker pools from observed backlog instead of a fixed
per-database `count`.

Sleet can add database discovery by scanning configured bucket prefixes for
SlateDB roots and creating registry files with create-only writes.
