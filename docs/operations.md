# Operations

This page covers the day-to-day work of running Sleet nodes: starting them,
scaling capacity, checking status, and changing the registry.

## Run nodes

Start each node with a unique ID:

```sh
sleet run s3://ops/sleet --node-id sleet-1
```

Run more nodes against the same fleet root to add capacity:

```sh
sleet run s3://ops/sleet --node-id sleet-2
sleet run s3://ops/sleet --node-id sleet-3
```

The default node offers all services:

```text
gc,compactor-coordinator,compaction-workers,mirror
```

Use `--services` to build specialized pools:

```sh
sleet run s3://ops/sleet \
  --node-id compact-1 \
  --services compaction-workers

sleet run s3://ops/sleet \
  --node-id mirror-1 \
  --services mirror \
  --max-mirror-jobs 16
```

`--max-mirror-jobs` caps concurrent mirror copy or prune jobs on one node
and defaults to the machine's available parallelism. Compaction concurrency
is bounded per database by the `compaction-workers` config
(`max_concurrent_compactions`), not per node.

## Logs

Sleet logs through Rust's `tracing` filter. If `RUST_LOG` is unset, the
default filter is `sleet=info,warn`.

```sh
RUST_LOG=sleet=debug,object_store=warn sleet run s3://ops/sleet --node-id sleet-1
```

## Register and unregister databases

Register with the CLI:

```sh
sleet register s3://ops/sleet s3://bucket/db
```

Or create the registry file directly under `dbs/`. An empty file uses fleet
defaults.

To stop managing a database, delete its registry file. To keep it visible but
run no services, set:

```toml
services = []
```

Use per-database files for exceptions:

```toml
services = ["gc", "compaction-workers"]

[compaction-workers]
count = 4
```

## Check status

The base command shows nodes, registered databases, and placement:

```sh
sleet status s3://ops/sleet
```

Check compaction queue depth:

```sh
sleet status s3://ops/sleet --compactions
```

Check mirror lag:

```sh
sleet status s3://ops/sleet --mirrors
```

Use JSON output for automation:

```sh
sleet status s3://ops/sleet --format json
```

The JSON response schema is
[schema/cli.schema.json](../schema/cli.schema.json).

## Change capacity

Sleet nodes are stateless. To add capacity, start more nodes. To remove
capacity, stop nodes cleanly so they delete heartbeats. If a node dies, peers
stop considering it live after `heartbeat_timeout`.

`sleet run` shuts down cleanly on SIGINT or SIGTERM. It cancels owned tasks,
waits up to 30 seconds for them to stop, then deletes its heartbeat and exits
zero. A process killed before that (for example, by a service manager stop
timeout shorter than 30 seconds plus one heartbeat DELETE) leaves its
heartbeat to expire after `heartbeat_timeout`. A second SIGINT or SIGTERM
during shutdown exits immediately with the same effect.

A mirror task observes cancellation only between loop iterations and while
waiting for a `--max-mirror-jobs` slot. An in-progress iteration (a sync pass,
any prune that follows it, and for continuous targets the WAL tail step) runs
to completion first. One that outlasts the 30-second wait stops when the
process exits; its pin checkpoint on the source expires on its own.

For heterogeneous fleets:

- run CPU-heavy machines with `--services compaction-workers`
- run network-heavy machines with `--services mirror`
- leave small nodes on `gc,compactor-coordinator`
- use per-database `compaction-workers.count` for hot databases

Nodes offering a service must be able to reach every database and destination
that service might touch. Placement does not know about network reachability
or credentials.

## Upgrade from 0.1 or 0.2 to 0.3

Version 0.3 changes the placement hash. Expect a one-time reassignment even
if fleet membership stays the same. When upgrading directly from 0.1, remove
`heartbeat_bytes` from compaction worker settings in both `sleet.toml` and
`dbs/*.toml` before starting 0.3. The existing `heartbeat_min_interval`
setting works in both versions. If you plan to stage configuration changes,
add `allow_unknown_fields` to `sleet.toml` only after every reader runs 0.3
or later. Older readers reject the key even when it is set to false.

To avoid mixed-version ownership, stop all 0.1 or 0.2 CLI nodes with
SIGINT (Ctrl-C on a terminal). For embedded nodes, cancel the shutdown
token passed to `Fleet::run_node`. Wait for every old process to exit or
embedded node to return. A clean exit deletes the node's heartbeat. If a
heartbeat remains, wait until it is at least `node.heartbeat_timeout` old
before starting the 0.3 nodes. Background services pause during this
cutover.

During a rolling upgrade, some assignments can run twice or go idle.
Coordinators can repeatedly fence each other and stall compaction until
the last older node exits and the live views converge. The `SLEET` column
in `sleet status` shows each node's reported version. The CLI computes
owners using its own version's hash, and `Fleet::status` uses the hash in
the linked Sleet library. Upgrade status clients along with the nodes.

## Roll config changes

Nodes re-read `sleet.toml` and `dbs/` every `config_poll`. A config change
usually takes effect within `config_poll` plus one heartbeat tick.

For low-risk changes:

1. Write the new config or registry file.
2. Run `sleet status` and check warnings.
3. Watch node logs for parse or validation errors.

If a node cannot read a new config, it keeps the last good config, which avoids
dropping all assignments.

## Operate mirrors carefully

While a destination is a mirror target:

- do not register it as a Sleet database
- do not run SlateDB GC against it
- do not write manifests there outside Sleet
- do not propagate delete markers from external replication

Promotion is manual today. Stop source writers, disable the mirror target, run
a final sync if needed, then open the destination as an ordinary database. See
[Mirroring](mirroring.md).

## Cost controls

The main recurring object-store operations are:

- one heartbeat PUT per node per heartbeat interval
- one `nodes/` LIST per node per heartbeat interval
- one `dbs/` LIST per node per `config_poll`
- per-database service polls based on config
- extra status reads when `--compactions` or `--mirrors` is used
