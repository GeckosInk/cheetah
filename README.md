# cheetah-db

High-throughput key/value store with a trie-backed pair table purpose-built for statistical data
pipelines. cheetah-db ingests byte-encoded contexts, n-gram payloads, and arbitrary binary blobs,
keeps them partitioned by value size, and exposes TCP + CLI commands that stream results with
bounded memory use. The engine targets workloads where millions of probabilities, counters, or
other dense analytical slices must be served with predictable latency.

<img src="https://github.com/cekkr/cheetah/blob/main/assets/cheetah-logo.png?raw=true" width="480"/>

## Highlights

- **Byte-faithful layout.** Every entry is cataloged by byte length, table ID, and entry index, so
  reads turn into deterministic `ReadAt` calls instead of scanning variable-length payloads.
- **Trie-indexed pair table.** The `pairs/` directory holds nodes that behave like a prefix tree.
  Nodes index a single byte per hop by default, while the optional 2-byte stride (set via
  `pair_index_bytes`) buys shallower lookups. `PAIR_SCAN` and `PAIR_REDUCE` walk that trie, making
  namespace sweeps and reducer workloads practical even when the keyspace spans billions of n-gram
  contexts. Unique suffixes automatically collapse into jump nodes so single-key branches no longer
  allocate full tables, and **adaptive node indexing** keeps a sparse node as a compact
  binary-searched list instead of reserving its whole branch array — so the wide stride no longer
  costs ~707 KB per node.
- **Multi-field record tables.** `RECORD` declares a table whose rows carry several fixed-width
  fields — `cnt:uint:4,prob:float:4,label:string:12` — so one thing is described by *one* row instead
  of the same key repeated under `cnt:`, `prob:` and `meta:`. Byte widths are per field and declared,
  which keeps the row arithmetic; a field can be **added or removed on a live table** without
  rewriting a single row, because offsets never move and a row shorter than the current schema simply
  reads `null` for what it predates. `RECORD compact` reclaims the space a removal left behind, when
  you want it back. `RECORD select` evaluates typed field predicates inside the server with bounded
  work, and an opt-in per-field secondary index accelerates the predicates that justify its write cost.
- **Associative recall.** `GRAPH_RECALL` takes several terms at once and spreads activation from all
  of them, returning everything they co-activate above a requested precision — each hit with the
  seeds that reached it, its distance, the edges that justify it, and a novelty score. Because the
  seeds combine in noisy-OR, what two topics *share* outranks what either topic merely touches, which
  is where correlations nobody asked for turn up. Free-text seeds resolve through a lexical index and
  declared synonym edges; cache hit rates adapt decay per query shape, while the optional
  `graph_recall_decay` prediction table learns a different carry rate per relation. `GRAPH_SIMILAR`
  answers the sibling question, "what else behaves like this", and `GRAPH_SUGGEST` proposes the facts a
  node probably has because the nodes like it do.
  Names stored under `props.name`/`title` and string aliases/search cues under
  `props.aliases`/`terms` also feed that index, so opaque node ids remain searchable.
  These fields have a separate 20-token budget (up to 16 values per field,
  first 2048 bytes per value); arbitrary properties are not indexed. Existing
  databases need `GRAPH_TERM_INDEX action=rebuild` to index previously stored
  properties. Declared synonym expansion respects edge weight and confidence;
  zero-confidence or zero-weight aliases cannot become active seeds. Related
  words are search cues, not proof of factual identity.
- **Payload caching.** `src/database.go` keeps a bounded cache (defaults: 16k entries ≈64 MB) keyed by
  `<value_size, table_id, entry_id>` so hot payloads never hit disk. Tune it with
  `CHEETAH_PAYLOAD_CACHE_ENTRIES`, `CHEETAH_PAYLOAD_CACHE_MB`, or
  `CHEETAH_PAYLOAD_CACHE_BYTES`, or disable caching entirely by setting any of them to `0`.
- **Resource-aware reducers.** The server detects available CPU cores at startup, samples live
  CPU/I/O pressure, and scales reducer worker pools accordingly so concurrent connections avoid
  exhausting compute or disk bandwidth.
- **Multi-tenant databases.** `src/engine.go` multiplexes logical databases under `cheetah_data/<name>`
  and exposes them over both CLI and TCP, making it easy to isolate experiments or pilot rollouts.
- **Reducer streaming.** Reducers stream inline payloads through a bounded worker pool, overlap disk
  reads with encoding work, and emit cursor tokens so callers can page through arbitrarily large
  namespaces without restarting the command.

## Architecture at a Glance

All server sources live in `src/` (`package main`, import path `cheetahdb/src`). The repository root
holds documentation, `config.example.ini`, `build.sh`, and the two standalone build targets `gold/`
(reference prototype) and `demo/graph-web_nlg/` (benchmark client).

- `src/main.go` boots the TCP listener (`0.0.0.0:4455` by default) plus the local CLI and routes commands
  to database handles returned by `engine.GetDatabase(name)`.
- `src/engine.go` lazily instantiates `Database` structs backed by `cheetah_data/<dbname>` and ensures all
  tables (main keys, values, recycling queues, pair trie) flush cleanly at shutdown.
- `src/database.go` orchestrates CRUD operations:
  - `MainKeysTable` stores compact metadata describing payload size + pointer offsets.
  - `ValuesTable` files hold fixed-width blobs grouped by byte length and table ID so offsets remain
    arithmetic instead of scan-based. Each table reserves new slots from an atomic in-memory
    high-water mark seeded at open, so queued asynchronous writes never hand two inserts the same
    offset.
  - `RecycleTable` files keep tombstoned slots per value size so inserts can reuse space without
    compaction pauses.
  - `PairTable` nodes store child pointers and terminal flags independently, unlocking
    prefix-sharing namespaces such as `ctx:`, `ctxv:`, `prob:`, or `meta:`.
- `src/record_schema.go`, `src/record_table.go` and `src/record_index.go` implement multi-field **record tables**: a
  fixed-byte schema file per table (`records/<name>.schema`) plus rows stored as ordinary payloads
  under a reserved trie prefix, with fields addressable by declared offset and width and optional
  hidden secondary indexes over their typed values.
- `src/server.go` accepts newline-delimited commands (`INSERT`, `READ`, `PAIR_SCAN`, `PAIR_REDUCE`, …)
  over TCP so external adapters can talk to the engine without embedding Go code. `DB_CONFIG`,
  `DB_CREATE`, `DB_LIST`, `DB_EXPORT` and `DB_IMPORT` are answered one level up, by `engineControlCommand` in `src/engine.go`, because they
  address the registry of databases rather than one database.

## Heavy Statistical Workloads

cheetah-db was designed to stage dense statistical datasets such as n-gram probabilities,
continuation metadata, and concept caches:

- Use dedicated namespaces (e.g., `ctx:`, `prob:<order>`, `cont:`, `meta:`) to keep context metadata,
  quantized probability tables, and continuation payloads separated yet streamable.
- Mirror Top-K caches, follow-up penalties, or other heavy slices directly into the trie so cache
  lookups never re-open SQLite or object stores.
- When benchmarking reducers, export `CHEETAHDB_BENCH=1` and run
  `go test -run TestCheetahDBBenchmark -count=1 -v ./src` for reproducible throughput snapshots.
- See [`AGENTS.md`](AGENTS.md) for cache-sizing guidance, launch recipes, and namespace
  troubleshooting notes when you run sustained ingest/eval loops.

## Memory & SSD Guidelines

- Start the server with a payload-cache budget sized for your workload. 64 MB works for small corpora
  while 128–256 MB keeps multi-GB statistical slices in RAM. Increase the byte budget before raising
  the entry count so the cache retains whole payloads.
- Inserts seed the cache and deletes invalidate their slots, so chaining ingest → reduction → decoder
  stages benefits from a single long-lived process. Avoid restarting the server between stages unless
  you want to profile cold starts.
- Pair-trie writers are serialized for the duration of one mutation. Multiple TCP connections can
  issue `PAIR_SET` concurrently without losing acknowledged shared-prefix mappings; reads and scans
  remain concurrent.
- To prime the cache after restarts, issue low-limit `PAIR_SCAN ctx:` passes (following cursors) or
  scripted `READ` loops over the namespaces you are about to benchmark. This shifts the I/O churn
  into RAM, keeping SSD wear predictable.
- When profiling disk I/O, set `CHEETAH_PAYLOAD_CACHE_ENTRIES=0` (or the MB/byte variants) to disable
  caching entirely, then re-enable it immediately afterward for day-to-day runs.

## Building & Running

```bash
bash build.sh              # produces ./cheetah-server (or: go build -o cheetah-server ./src)
./cheetah-server           # interactive CLI + TCP listener
# or launch headless
CHEETAH_HEADLESS=1 ./cheetah-server
```

Environment variables:

- `CHEETAH_DATA_DIR` — root directory for database folders (defaults to `cheetah_data`).
- `CHEETAH_EXPORT_DIR` — where `DB_EXPORT` writes and `DB_IMPORT` reads (defaults to `<data_dir>_exports`).
- `CHEETAH_PAYLOAD_CACHE_ENTRIES` / `_MB` / `_BYTES` — cache tuning knobs.
- `CHEETAH_PACKED_PAIR_NODES` — store many trie nodes per file in newly created databases (default on).
- `CHEETAH_PAIR_NODE_CACHE_MB` — memory for decoded trie nodes, per database (default 64).
- `CHEETAH_SHARDED_KEY_SLOTS` / `CHEETAH_KEY_SLOT_BITS` — opt-in adaptive main-key sharding and its slot width.
- `CHEETAH_GRAPH_CACHE_GLOBAL_CAPACITY` — process-wide association-cache ceiling (default 65,536; `0` means unlimited).
- `CHEETAH_LOG_LEVEL` — set to `3`/`debug` for level 3 traces (command ingress, reducer/trie steps).

- `CHEETAH_PREDICT_DEEPEN` - set to `0` to disable context-matrix deepening in prediction tables (derived layers now scale with context diversity).

Prefer declarative settings? Copy `config.example.ini` to `config.ini` (or point
`CHEETAH_CONFIG_PATH` at a custom file) and edit:

- `[server]` covers `listen_addr`, `data_dir`, `export_dir`, `default_database`, and the process-wide
  `graph_cache_global_capacity`.
- `[database]` sets `pair_index_bytes` (1 or 2), `adaptive_pair_index` (default `true`),
  `packed_pair_nodes` (default `true`), `sharded_key_slots` (default `false`) and `key_slot_bits` (default 12), plus
  payload-cache sizing and the persisted `graph_cache_*` profile.
- `[tuning]` exposes `max_pair_tables` so you can pin the open-file budget,
  `pair_list_max_bytes` (default 4096) — the sorted-list size at which an adaptive node expands into
  a direct-mapped array, which also decides which nodes use a list at all — and the optional
  `pair_list_max_fill_percent` (default 0, off).

Per-database overrides can be forced at runtime via CLI/TCP commands: `DB_CREATE` and `DATABASE`
accept them at creation, `DB_CONFIG <name> key=value …` hot-applies cache fields on an existing
database, and `RESET_DB` rebuilds a trie with recorded geometry. For example,
`DB_CONFIG default payload_cache_entries=0 graph_cache_sample=0.1` disables the payload cache and
retunes association admission without reopening the handle.

Pair geometry is recorded in `pairs/format.dat`; key-slot geometry is recorded in
`main_keys.format.dat`. The markers pin these creation-time choices so editing `config.ini` never
reinterprets existing on-disk data. A key-slot mismatch is refused on open; use
`RESET_DB <name> [pair_bytes=…] [adaptive_pair_index=…] [packed_pair_nodes=…] [sharded_key_slots=…] [key_slot_bits=…]`
to rebuild empty with new settings. Two ways keep the data: `PAIR_PACK` moves a database to shared node
files in place, and `DB_EXPORT` followed by `DB_IMPORT` can change the stride as well (not the key slots).
A `pairs/` directory written before its format marker existed is refused at open with
`incompatible_pair_format_rebuild_required`; rebuild it and re-ingest.

The binary prints `[cheetah_data/default]>` when ready. Use `DATABASE <name>` (CLI) to switch between
logical databases or send the same command over TCP.

### Client libraries

The protocol is plain text over TCP, so any language can speak it with a socket — but the encoding
rules below (a leading `x` meaning hex, `value=` running to end of line, cursors that must travel
back verbatim) are easy to get subtly wrong. `binders/` holds clients that already handle them:

- **Node.js** — [`binders/nodejs/`](binders/nodejs/), dependency-free CommonJS, Node 18+. Pooled
  client, KV/graph helpers, key primitives and a subclassable `CheetahDatabase`. See
  [its README](binders/nodejs/README.md).

  `graph.buildTraversal` builds a bounded, id-anchored edge query from structured
  inputs, including incoming direction and cursors, without constructing a query clause.

```js
const { CheetahPool, kv } = require('./binders/nodejs');
const pool = new CheetahPool({ port: 4455, database: 'app' });
await pool.connect();
await kv.putJson(pool, 'user:42', { name: 'Ada' }, { upsert: true });
```

- **Python** — [`binders/python/`](binders/python/), standard library only, Python 3.10+. The same
  layering for a threaded host: one socket per thread, KV/graph/job/prediction/admin helpers, key
  primitives and a subclassable `CheetahDatabase`. See [its README](binders/python/README.md).

```python
from cheetah_db import CheetahClient, kv

with CheetahClient("127.0.0.1", 4455, database="app") as conn:
    kv.put_json(conn, "user:42", {"name": "Ada"}, upsert=True)
```

## Command Reference

Every command is **one line in, one line out**. A response opens with `SUCCESS` or `ERROR,<reason>`
and continues as comma-separated `key=value` fields; anything list- or record-shaped travels inside a
single `payload=<base64>` field (JSON once decoded), never as extra lines. The CLI and the TCP
listener speak the same vocabulary — only `DATABASE`, `RESET_DB` and `EXIT` are handled by the
front-ends, because they change *which* database the connection is talking to.

A TCP client that would rather not spell numbers as text can send the same commands as **byte-wise
frames**, with the command as a 2-byte index and each value in its own type; the line below is what
the server reconstructs either way. See [Byte-wise protocol](#byte-wise-binary-protocol).

Three argument dialects coexist, which is why a command's family is easier to guess than its syntax:

| Dialect | Used by | Example |
| --- | --- | --- |
| **positional** | the KV and `PAIR_*` families, `LOG_FLUSH`, `FORK_ASSIGN`, job polling | `PAIR_SCAN ctx: 64 x000104` |
| **`key=value` tokens** | every `GRAPH_*` except `GRAPH_QUERY` and the two recall job-polling aliases, every `PREDICT_*` except its two job-polling aliases, every `CLUSTER_*`, the micro-commands (`ALIAS`, `BATCH`, `DEL`, `JOB`, `RECORD`) | `GRAPH_DEGREE id=alice direction=both` |
| **clause language** | `GRAPH_QUERY` only | `MATCH (id='alice')-[:follows]->(*) HOPS 1..2 RETURN paths` |

`FILE_CHECKPOINT` adds a fourth, smaller convention: bare uppercase flags (`DROP_CACHE`,
`CLOSE_HANDLES`, `IDLE=<dur>`). Wherever a command takes a **byte prefix** (`PAIR_*`, `FORK_ASSIGN`)
the text is used raw — write `x<HEX>` for binary, and `*` for "the whole trie / no prefix".

The authoritative inventory is the `ExecuteCommand` switch in [`src/database.go`](src/database.go)
plus the two front-ends and the two tables it consults first — the micro-command registry
([`src/micro_command.go`](src/micro_command.go)) and the alias table
([`src/command_alias.go`](src/command_alias.go)). The overlaps between the families below are being
factored out into composable **micro-commands**, with every current name kept as an alias that
reproduces its old response byte for byte; `JOB` and `DEL` have landed (see
[Micro-commands](#micro-commands--the-canonical-form)), `SCAN`/`GET`/`SET` are still planned in
[`NEXT_STEPS.md`](NEXT_STEPS.md).

### Micro-commands — the canonical form

A micro-command is a verb, a target and `key=value` modifiers; the historical names are aliases over
them, so nothing below replaces anything you already use.

| Micro-command | Absorbs | Notes |
| --- | --- | --- |
| `DEL values key=<n>` | `DELETE` | one value |
| `DEL pairs key=<v>` | `PAIR_DEL` | one name |
| `DEL pairs prefix=<p> [limit=<n>] [payloads=0\|1]` | `PAIR_PURGE` | a namespace; `payloads=0` unlinks the names and leaves the values readable by key — the one thing `PAIR_PURGE` could not say. `prefix=*` is the whole trie |
| `DEL graph node=<id> [cascade=1]` | `GRAPH_NODE_DEL` | a node, optionally with its edges |
| `DEL graph from=<a> to=<b> [type=] [directed=]` | `GRAPH_EDGE_DEL` | one edge |
| `DEL records table=<t> key=<k>` | — | one row of a record table |
| `DEL records table=<t> drop=1` | — | the whole record table: every row, every generation, and the schema |
| `RECORD define \| alter \| compact \| schema \| tables \| set \| get \| scan \| select \| index` | — | multi-field tables, field predicates and opt-in indexes; see [Record tables](#record-tables--one-thing-many-fields) |
| `ALIAS list \| get \| keys \| types \| profile \| digest` | — | the protocol describing itself: the numeric index of every command, and a table's numeric widths. See [Byte-wise protocol](#byte-wise-binary-protocol) |
| `JOB submit <command>` · `JOB submit command=<base64>` | `PAIR_REDUCE_ASYNC`, `PREDICT_INHERIT_ASYNC`, `GRAPH_RECALL_ASYNC` | answers `job=<id>`; only commands registered as bounded are accepted (today `PAIR_REDUCE`, `PREDICT_INHERIT_BATCH`, `BATCH`, `GRAPH_RECALL`, `PAIR_PACK`, `DB_EXPORT`, `DB_IMPORT`), anything else is `ERROR,command_not_submittable` |
| `JOB status id=<job>` | `PAIR_REDUCE_STATUS`, `PREDICT_INHERIT_STATUS`, `GRAPH_RECALL_STATUS` | retrieves a job by its returned id and reports `state=`, `progress=`, `completed=`/`total=`, plus the family's own counters; `available=` appears only for a job that produces results per item |
| `JOB fetch id=<job>` | `PAIR_REDUCE_FETCH`, `PREDICT_INHERIT_FETCH`, `GRAPH_RECALL_FETCH` | retrieves the submitted command's response under `job=<id>` when completed, `PENDING,…` while running, and consumes the job |
| `JOB results id=<job> [from=<n>] [limit=<n>]` | — | the results produced **so far**, without consuming the job: `from=`/`count=`/`next=`/`available=` plus `payload=<base64 json[]>`. Feed `next` back as `from` to page through a long `BATCH` while it runs. Page cap 1 000 |
| `BATCH <COMMAND> items=<base64 json[]> [continue_on_error=1] [results=0] [async=1] [<shared>=<v>…]` | `PAIR_PUT_BATCH`, `GRAPH_EDGE_SET_BATCH`, `PREDICT_INHERIT_BATCH` (all three still work) | **run any command N times in one request** — see [BATCH](#batch--one-command-n-argument-sets) |

Micro-commands take `key=value` only. A binary value is written `x<hex>` exactly as elsewhere, and
must be when it contains spaces — the positional forms survive inside the alias rewriters, which
re-encode for you. `RESET_DB` is deliberately **not** a `DEL` target: it lives in the front-ends
because it changes what the connection is pointing at, not what a database contains.

```text
[cheetah_data/notes]> DEL pairs prefix=ctx: payloads=0
SUCCESS,deleted=2
# the names are gone from the trie; READ on their keys still answers

[cheetah_data/notes]> JOB submit PAIR_REDUCE counts ctx:
SUCCESS,job=reduce_1,kind=reduce,command=PAIR_REDUCE,state=queued,total=0,reducer=counts
[cheetah_data/notes]> JOB status id=reduce_1
SUCCESS,job=reduce_1,kind=reduce,state=completed,progress=100.00,completed=2,total=2,reducer=counts
[cheetah_data/notes]> JOB fetch id=reduce_1
SUCCESS,job=reduce_1,reducer=counts,count=2,items=…
# the same line PAIR_REDUCE would have answered, under the job id
```

### BATCH — one command, N argument sets

```text
BATCH <COMMAND> items=<base64 json[]> [continue_on_error=1] [results=0] [async=1] [<shared>=<v>…]
```

A bulk ingest is bound by the **round trip**, not by the disk: the server sits around a quarter of a
core while the client waits on latency. The first answers to that were one dedicated command per
family — `PAIR_PUT_BATCH`, `GRAPH_EDGE_SET_BATCH`, `PREDICT_INHERIT_BATCH` — each with its own
`items=` parser, counters and response shape. Three names for one idea, and a fourth every time
another command became hot.

`BATCH` is that idea once. It takes **any** command the router can resolve (micro-commands, aliases
and the historical switch alike), builds one line per item and runs them in order. It does not know
what it is executing, so it does not need updating when a new command lands. The three older names
still work and still answer exactly as they did — they are a wire contract — but nothing new should
be added beside them.

**Items** come in three shapes, because the protocol has two dialects and forcing them through one
would make half the commands unreadable:

| Item | Becomes | For |
| --- | --- | --- |
| `"ctx:BERLIN 42"` | `PAIR_SET ctx:BERLIN 42` | a raw argument line — whatever you would have typed |
| `["ctx:BERLIN", 42]` | `PAIR_SET ctx:BERLIN 42` | positional arguments, joined with a space |
| `{"from":"a","to":"b"}` | `GRAPH_EDGE_SET from=a to=b type=knows` | the `key=value` dialect, **over the shared modifiers** |

Any `key=value` on the `BATCH` line that is not one of its own modifiers is *shared*: object items
inherit it and may override it, so `type=knows` is written once instead of ten thousand times. Raw
and positional items carry their own arguments and ignore it. A value may not contain whitespace —
both dialects split on it — so encode it (`x<hex>` or base64) exactly as for a single command.

**It is not a transaction.** Cheetah has none. Items are independent and applied in order, so the
reply is a `SUCCESS` carrying `requested`/`applied`/`failed` (plus `first_error=item_<n>:<reason>`)
rather than a bare `ERROR`. By default it stops at the first failure; `continue_on_error=1` keeps
going. Cap: 10 000 items.

`results=1` (**the default**) returns every item's own response line in `payload=<base64 json[]>`,
positionally aligned with the items — an item that never ran is `null`. `results=0` leaves just the
counters, which is what a caller writing tens of thousands of rows wants. A response line that is not
valid UTF-8 (only `READ` of a binary payload does this) switches the whole array to base64 and says
so in `results_encoding=base64`.

`BATCH` refuses `BATCH` and `JOB` as targets — they would recurse — and `DATABASE`/`RESET_DB`/`EXIT`,
which are front-end scoped and never reach the router at all.

**Detached, and readable while it runs.** `async=1` hands the batch to the job manager and answers
with a `job=<id>` instead of the aggregate; `JOB submit BATCH …` is the same path. From there
`JOB status` measures progress, `JOB results` reads the response lines already produced *without*
consuming the job, and `JOB fetch` closes with the aggregate. That is the whole point of the
detached form: results arrive as they are produced, not at the end.

```text
[cheetah_data/notes]> BATCH PAIR_SET items=WyJjdHg6YSAxIiwiY3R4OmIgMiJd
SUCCESS,command=BATCH,target=PAIR_SET,requested=2,applied=2,failed=0,payload=…

[cheetah_data/notes]> BATCH GRAPH_EDGE_SET type=knows items=<base64 [{"from":"a","to":"b"}, …]>
SUCCESS,command=BATCH,target=GRAPH_EDGE_SET,requested=2,applied=2,failed=0,payload=…

[cheetah_data/notes]> BATCH PAIR_SET async=1 items=<base64 [… 5000 items …]>
SUCCESS,command=BATCH,job=batch_1,kind=batch,state=queued,total=5000,target=PAIR_SET
[cheetah_data/notes]> JOB results id=batch_1 from=0 limit=1000
SUCCESS,job=batch_1,kind=batch,state=running,from=0,count=1000,next=1000,available=1240,total=5000,payload=…
[cheetah_data/notes]> JOB fetch id=batch_1
SUCCESS,job=batch_1,command=BATCH,target=PAIR_SET,requested=5000,applied=5000,failed=0,payload=…
```

Both binders wrap this, and the Node one turns it on by itself: a burst of the same command issued in
one turn of the event loop is folded into a `BATCH` with no change to the calling code. See
[`binders/nodejs/README.md`](binders/nodejs/README.md) and
[`binders/python/README.md`](binders/python/README.md).

#### What each alias runs

An alias is three things: a **rewriter** that translates the historical argument dialect into a micro
call, the **micro-command** itself, and a **formatter** that rebuilds the historical response line
from the micro response's named fields. Below, `r ← MICRO …` is the micro call, `r.field` reads a
field out of its response, and `→` is the line the client receives.

Two rules apply to every alias and are not repeated in each block:

- **an `ERROR` from the micro-command passes through untouched**, because micro error tokens are
  deliberately the same words the old commands used (`not_found`, `already_deleted`,
  `node_not_found`, `edge_not_found`). The only exception is the `job_not_found` /
  `job_manager_unavailable` remap noted in the `JOB` blocks.
- **the old dialect's own validation happens in the rewriter**, before the micro-command runs. That
  is why the wordings below (`missing_key`, `pair_purge_requires_prefix`, …) never reach `DEL` or
  `JOB`. The async submits are the exception: they hand the whole argument list to the submitted
  command, so its errors surface from inside `JOB submit` — still synchronously, still before a job
  id exists.

```text
DELETE <key>
    if <key> is absent          → "ERROR,missing_key"
    if <key> is not a uint64    → "ERROR,invalid_key_format"
    r ← DEL values key=<key>
    → "SUCCESS,key=" + r.key + "_deleted"

PAIR_DEL <name>                          # <name> is the whole rest of the line, spaces included
    v = parse_bytes(<name>)              # plaintext, or x<hex>
    if v is malformed hex       → "ERROR,invalid_hex_value:…"
    if v is empty               → "ERROR,pair_value_cannot_be_empty"
    r ← DEL pairs key=x<hex of v>        # re-encoded: the micro dialect splits on whitespace
    → "SUCCESS,pair_deleted"

PAIR_PURGE <prefix> [<limit>]
    if <prefix> is absent        → "ERROR,pair_purge_requires_prefix"
    if <prefix> is malformed hex → "ERROR,invalid_hex_value:…"
    if <limit> is not an int     → "ERROR,invalid_limit"
    p = (<prefix> == "*") ? "*" : x<hex of parse_bytes(<prefix>)>
    r ← DEL pairs prefix=<p> [limit=<limit>]      # payloads= is left at its default of 1
    → "SUCCESS,purged=" + r.deleted

GRAPH_NODE_DEL id=<id> [cascade=<b>]
    if <id> is empty            → "ERROR,graph_node_del_requires_id"
    r ← DEL graph node=<id> [cascade=<b>]
    → "SUCCESS,node_deleted,id=" + r.node

GRAPH_EDGE_DEL from=<a> to=<b> [type=<t>] [directed=<d>]
    if <a> or <b> is empty      → "ERROR,graph_edge_del_requires_from_and_to"
    r ← DEL graph from=<a> to=<b> [type=<t>] [directed=<d>]
    → "SUCCESS,edge_deleted,id=" + r.edge
```

The three async trios are the same shape over `JOB`. They differ only in which command they submit and
which fields their formatter picks — which is exactly the redundancy the envelope removed:

```text
PAIR_REDUCE_ASYNC <mode> <prefix> [<limit>] [<cursor>]
    if the argument list is empty  → "ERROR,pair_reduce_requires_args"
    r ← JOB submit command=base64("PAIR_REDUCE " + <arguments verbatim>)
      # the rest of the validation happens inside JOB submit, synchronously and before an
      # id exists: ERROR,unknown_reducer_mode, ERROR,invalid_limit, ERROR,invalid_hex_value:…
    → "SUCCESS,reducer=" + r.reducer + ",job=" + r.job + ",state=queued"

PAIR_REDUCE_STATUS <job>
    if <job> is absent             → "ERROR,missing_job_id"
    r ← JOB status id=<job>
    on ERROR: job_not_found        → "ERROR,reduce_job_not_found"
    → "SUCCESS,job=" + r.job + ",state=" + r.state + ",progress=" + r.progress
      # a failed job still answers SUCCESS here, with state=failed — as it always did

PAIR_REDUCE_FETCH <job>
    if <job> is absent             → "ERROR,missing_job_id"
    r ← JOB fetch id=<job>                        # consumes the job, done or failed
    on ERROR: job_not_found        → "ERROR,reduce_job_not_found"
              job_failed:<err>     → passes through
    if r is PENDING → "PENDING,job=,reducer=,state=,progress=,completed=,total="   (values from r)
    → "SUCCESS," + r without its job= field       # byte-identical to the PAIR_REDUCE line

PREDICT_INHERIT_ASYNC table=<t> items=<base64 json[]> [merge=<mode>]
    r ← JOB submit command=base64("PREDICT_INHERIT_BATCH " + <arguments verbatim>)
    → "SUCCESS,table=" + r.table + ",job=" + r.job + ",state=queued,total=" + r.total

PREDICT_INHERIT_STATUS <job>
    if <job> is absent             → "ERROR,missing_job_id"
    r ← JOB status id=<job>
    on ERROR: job_not_found        → "ERROR,predict_inherit_job_not_found"
    if r.state == "failed" and r.error → "ERROR,job_failed:" + r.error
    → "SUCCESS,job=,state=,progress=,completed=,total=,merged=,skipped=,failed="  (values from r)

PREDICT_INHERIT_FETCH <job>
    if <job> is absent             → "ERROR,missing_job_id"
    r ← JOB fetch id=<job>
    on ERROR: job_not_found        → "ERROR,predict_inherit_job_not_found"
    if r is PENDING → "PENDING,job=,state=,progress=,completed=,total=,merged=,skipped=,failed="
    → "SUCCESS,job=,merged=,skipped=,failed=,total="                              (values from r)

GRAPH_RECALL_ASYNC seeds=<t>[,…] [<recall options>]
    r ← JOB submit command=base64("GRAPH_RECALL " + <arguments verbatim>)
    → "SUCCESS,command=GRAPH_RECALL,job=" + r.job + ",state=queued,total=" + r.total + ",budget=" + r.budget
      # without an explicit budget, a detached recall gets the maximum bounded sweep (262144)

GRAPH_RECALL_STATUS <job>
    r ← JOB status id=<job>
    → "SUCCESS,job=,state=,progress=,completed=,total="                           (values from r)

GRAPH_RECALL_FETCH <job>
    r ← JOB fetch id=<job>
    if r is PENDING → "PENDING,job=,state=,progress=,completed=,total="
    → "SUCCESS," + r without its job= field       # the GRAPH_RECALL response
```

Note what the last two blocks say about `JOB status` on a **failed** job: it answers `SUCCESS` with
`state=failed` plus an `error=` field, and each alias decides what that means in its own dialect —
`PAIR_REDUCE_STATUS` kept reporting it as a status, `PREDICT_INHERIT_STATUS` kept turning it into
`ERROR,job_failed:`. `JOB fetch` is the one that errors outright, which is what both old fetches did.

Every alias today resolves to **exactly one** micro call; the rewriter/formatter pair is where the
sequence would grow if a future alias needed several. The pairs live in
[`src/command_alias.go`](src/command_alias.go), and
[`src/command_alias_test.go`](src/command_alias_test.go) pins each rendered line against what the
command answered before the decomposition.

### The layer a command belongs to

Most confusion between two commands disappears once you know which layer each one addresses. There
are two storage layers; everything else is a view over them:

```text
value layer   INSERT / READ / EDIT / DELETE      bytes, addressed by a numeric key
name  layer   PAIR_SET / PAIR_GET / PAIR_DEL …   byte prefixes in a trie → numeric keys
  ├─ views over one walk  PAIR_SCAN (names) · PAIR_SUMMARY (statistics) · PAIR_REDUCE (payloads)
  ├─ graph records        GRAPH_* — nodes/edges/adjacency under reserved \x01..\x05 prefixes
  ├─ record tables        RECORD — declared multi-field rows under the reserved \x06 prefix
  ├─ recall               GRAPH_RECALL / GRAPH_SIMILAR / GRAPH_SUGGEST / GRAPH_TERM_INDEX
  ├─ learned words        GRAPH_WORDS — synonyms and translations, under the reserved \x09 prefix
  └─ association cache    GRAPH_CACHE — what recall learned, under the reserved \x07 prefix
side tables   PREDICT_*                          prediction_<name>.table files, not the trie
control       DATABASE / RESET_DB / DB_CONFIG / DB_CREATE / DB_LIST · CLUSTER_* / FORK_ASSIGN
              DB_EXPORT / DB_IMPORT / PAIR_PACK · SYSTEM_STATS / LOG_FLUSH / FILE_CHECKPOINT
```

A value and a name are independent on purpose: `INSERT` returns a key, `PAIR_SET` binds a name to
it, and either can be removed without the other. That is why there is no single "put" command, and
why four different commands delete four different things.

### Text and Unicode

Commands are UTF-8. Only ASCII spaces separate arguments, so any other space is part of the text. Keys and
payloads are bytes: stored, compared and returned exactly as sent, `GRAPH_QUERY` comparisons included.

Words are handled as text. Free-text seeds and `GRAPH_WORDS` ignore case and the way an accent is encoded
(`ì` as one character, or `i` plus an accent as in macOS file names). A word written without its accents
still finds the accented one, a little lower: `equivoco` finds `equìvoco`, while `schön` and `schon` remain two
words. Names of databases, exports, record tables, record fields and prediction tables may use letters of any script.

For data written by an earlier version:

- `GRAPH_TERM_INDEX action=rebuild` makes nodes already stored reachable without accents.
- Teach accented words again to reach them without accents; repeating a lesson changes nothing else.

Chinese, Japanese and Thai text is not split into words: a run of letters counts as one word.

### Session and database scope

Handled in the front-ends ([`src/main.go`](src/main.go), [`src/server.go`](src/server.go)) rather
than in the dispatcher, for two different reasons: `DATABASE`/`RESET_DB`/`EXIT` mutate per-connection
state, while `DB_CONFIG`/`DB_CREATE`/`DB_LIST`/`DB_EXPORT`/`DB_IMPORT` address the *engine* — the registry of
databases — which a single `Database` handle knows nothing about. The latter five are implemented once in
[`src/engine.go`](src/engine.go) (`engineControlCommand`) and called from both front-ends, so CLI and
TCP cannot drift.

| Command | What it means |
| --- | --- |
| `DB_CONFIG <name> [key=value …]` | Persist settings for an existing database. Payload-cache and graph-cache fields apply immediately when it is loaded; an unloaded database reports them in `on_open=`. `applied=`, `on_open=`, `reopen=` and `reset=` are semicolon-separated action lists (`-` when empty). Trie and key-slot geometry are recorded under `reset=` because their format markers remain authoritative until `RESET_DB`. With no settings, this is a non-mutating settings read. |
| `DB_CREATE <name> [key=value …]` | **Create a new database with settings of its own**, without pointing the connection at it. The `key=value` tokens override, *for this database only*, the `[database]` section the server was started with; they are written to `cheetah_data/<name>/settings.ini` and re-read at every open, so they outlive the process. Refuses an existing name (`ERROR,database_exists:<name>`) — that refusal is the difference from `DATABASE`, which opens-or-creates and would silently adopt a populated directory. Answers with the settings the database was actually created with. |
| `DB_LIST` | Every database directory under `data_dir`, with the settings each one would open with and whether it carries its own `settings.ini` (`ad_hoc_settings`). Reads the disk, not the registry: a database never opened in this process is still listed. Records travel in `payload=<base64 json>`. |
| `DB_EXPORT <name> [file=<file>] [overwrite=1]` | Write the whole database into one compact, checksummed file. See [One-file export and import](#one-file-export-and-import). |
| `DB_IMPORT <name> [file=<file>] [replace=1] [key=value …]` | Rebuild a database from such a file, under a free name or, with `replace=1`, in place of the one that holds it. |
| `DATABASE <name> [key=value …]` | Point **this connection** at another logical database (`cheetah_data/<name>`), creating it on first use. Overrides are remembered for that name and persisted next to its data exactly as with `DB_CREATE`. Accepted fields cover trie geometry, payload-cache budgets and the `graph_cache_*` profile. Trie geometry only bites when the directory is created; use `DB_CONFIG` for later live cache tuning. |
| `RESET_DB [name] [key=value …]` | Close the database, delete `cheetah_data/<name>` on disk, reopen it empty. The only way to adopt new key-slot geometry; for a new trie geometry, exporting and importing keeps the data. Omitting the name resets whichever database the connection currently holds. |
| `EXIT` | CLI only: leave the interactive loop. A TCP client just closes the socket. |

A database name is a single path component: letters, digits, `_`, `-` and `.`, at most 64 characters.
Anything else — a `/`, a `..` — is refused rather than resolved against `data_dir`.

**In context** — a benchmark database is created over the wire with its own geometry and cache
budget, and the settings survive a restart because they live beside the data:

```text
[cheetah_data/default]> DB_CREATE bench pair_bytes=2 payload_cache_mb=256
SUCCESS,database_created=bench,pair_index_bytes=2,adaptive_pair_index=1,packed_pair_nodes=1,pair_list_max_bytes=4096,pair_list_max_fill_percent=0,payload_cache_entries=16384,payload_cache_bytes=268435456,graph_cache_enabled=1,graph_cache_sample=0.25,graph_cache_capacity=65536,graph_cache_half_life=6h0m0s,graph_cache_min_utility=0.05,graph_cache_budget=64,graph_cache_interval=15s,graph_cache_page=256
[cheetah_data/default]> DB_CONFIG bench payload_cache_mb=128 graph_cache_sample=0.5
SUCCESS,database_configured=bench,loaded=1,applied=payload_cache_bytes;graph_cache_sample,on_open=-,reopen=-,reset=-,…
[cheetah_data/default]> DB_CREATE bench
ERROR,database_exists:bench
[cheetah_data/default]> DB_LIST
SUCCESS,count=2,default=default,payload=W3sibmFtZSI6ImJlbmNoIiwicGF0aCI6…
# payload decodes to: [{"name":"bench","path":"cheetah_data/bench","loaded":true,"ad_hoc_settings":true,
#                       "settings":{"pair_index_bytes":2,"payload_cache_bytes":268435456,…}},
#                      {"name":"default",…,"ad_hoc_settings":false,"settings":{"pair_index_bytes":1,…}}]
[cheetah_data/default]> DATABASE bench
SUCCESS,database_changed_to_bench
[cheetah_data/bench]> DATABASE notes payload_cache_entries=0
SUCCESS,database_changed_to_notes
# same overrides, opened-or-created instead of refused; `notes` keeps them too
[cheetah_data/notes]> RESET_DB notes
SUCCESS,database_reset_to_notes
# the overrides were recorded on the name, so the rebuilt directory is the one that adopts them
```

### One-file export and import

`DB_EXPORT` writes the *content* of a database, not its files: the values under their absolute keys, the
pair names, and the small side files (settings, record schemas, prediction tables, numeric profiles).
`DB_IMPORT` rebuilds a database from it, writing each trie node once. The copy therefore starts without
the dead space the original collected. Every absolute key stays the same, so keys a client stored outside
the server remain valid.

```text
[cheetah_data/default]> DB_EXPORT notes
SUCCESS,database_exported=notes,file=notes.cheetah,bytes=6014370,pairs=229050,values=224054,payload_bytes=…,write_pause_ms=367,elapsed_ms=…
[cheetah_data/default]> DB_IMPORT notes_wide file=notes.cheetah pair_bytes=2
SUCCESS,database_imported=notes_wide,file=notes.cheetah,source=notes,pairs=229050,values=224054,payload_bytes=…,elapsed_ms=…
[cheetah_data/default]> JOB submit DB_EXPORT notes file=nightly overwrite=1
SUCCESS,job=db_export_1,kind=db_export,command=DB_EXPORT,state=queued,total=0
```

- **Where the file is.** On the server, in `export_dir`. `file=` is a plain name (default
  `<name>.cheetah`); a path is refused. An existing file needs `overwrite=1`. To move a database to another
  machine, copy that one file into the other server's `export_dir`.
- **One instant.** Writes to the database wait while the export reads it; `write_pause_ms` says how long.
  Reads go on. On a large database use the `JOB` form, so that no client times out waiting for the answer.
- **Import is all or nothing.** The copy is built aside, checked against the totals in the file, and takes
  the name only when it is complete. With `replace=1` the old database serves until then, and connections
  already using that name move to the new one by themselves. A job cannot replace the database it runs in.
- **Settings.** The exported ones travel along, and `key=value` tokens override them, `pair_bytes` and
  `packed_pair_nodes` included. The main-key slots cannot change (`key_slots_cannot_change`), because the
  keys are already assigned.
- **Left out.** `cluster_topology.json` describes the machines around a server, not its data.
- **Damaged files are refused** — `damaged_export_file`, `truncated_export_file`, `not_an_export_file`,
  `unsupported_export_version:<n>` — and leave nothing behind.

Measured on a WebNLG graph of 229,050 names and 224,054 values at `pair_index_bytes = 2`: 64.9 MiB on disk
became a 6.0 MB file in 0.4 s, and the import took 5.9 s for a 54.7 MiB copy.

### Value layer — the bytes

| Command | What it means |
| --- | --- |
| `INSERT:<size> <payload>` | Store `<payload>` in the value table for that byte length and return its **absolute key** (a `main_keys` offset). The declared `<size>` is validated against the payload — it decides which file the bytes land in, so a wrong number is an error, not a hint. Back-to-back equal-size inserts reserve distinct slots before their asynchronous writes are queued. |
| `INSERT <payload>` | The same write with the size inferred from the payload. |
| `READ <abs_key>` | Hydrate the bytes behind a key: one arithmetic `ReadAt` (or a payload-cache hit). Answers `SUCCESS,size=<n>,value=<bytes>`. |
| `EDIT <abs_key> <payload>` | Overwrite the value under an existing key. A length change **relocates** it into the correctly sized value table and recycles the old slot, so the key stays valid. There is no `EDIT:<size>` form — the size always comes from the payload. |
| `DELETE <abs_key>` | Tombstone the value, push its slot onto the recycle stack, invalidate its cache entry. Any pair name still pointing at that key is **not** removed. |

**In context** — staging one context payload, correcting it, and retiring it. Note the key survives an
edit that changes the length, and that a wrong declared size is refused rather than silently accepted:

```text
[cheetah_data/notes]> INSERT:18 ctx:BERLIN|CONTEXT
SUCCESS,key=1
[cheetah_data/notes]> READ 1
SUCCESS,size=18,value=ctx:BERLIN|CONTEXT
[cheetah_data/notes]> EDIT 1 ctx:BERLIN|CONTEXT|v2
SUCCESS,key=1_updated
[cheetah_data/notes]> READ 1
SUCCESS,size=21,value=ctx:BERLIN|CONTEXT|v2
# 18 → 21 bytes: the payload moved to another value table, the key did not change
[cheetah_data/notes]> INSERT:16 ctx:NAXOS|CONTEXT
ERROR,value_size_mismatch (expected 16, got 17)
[cheetah_data/notes]> DELETE 1
SUCCESS,key=1_deleted
[cheetah_data/notes]> READ 1
ERROR,key_not_found (deleted)
```

### Name layer — the pair trie

| Command | What it means |
| --- | --- |
| `PAIR_SET <prefix> <abs_key>` | Bind a byte prefix to a value key. Upserts; the prefix may be any byte string (`x<HEX>` for binary), and a prefix of another prefix is legal — a trie node is terminal and a parent at the same time. Complete mutations are serialized, so concurrent writers sharing ancestors retain every acknowledged binding. |
| `PAIR_SET_HIDDEN <prefix> <abs_key>` | The same binding with the hidden flag set: `PAIR_SCAN`/`PAIR_SUMMARY`/`PAIR_REDUCE` skip it unless they pass `include_hidden=1`. A **visibility bit on one entry**, not a separate namespace. |
| `PAIR_PUT_BATCH items=<base64 json[]> [hidden=1] [keys=1] [continue_on_error=1]` | **Store and bind many pairs in one request.** (The general form is [`BATCH`](#batch--one-command-n-argument-sets); this one stays because it does *two* commands per item — `INSERT` then `PAIR_SET` — which `BATCH` cannot express, and because its response is a wire contract.) Each item is `{"k":"<prefix>","v":"<value>"}`, both fields following the same `x<HEX>` rule as a positional argument. This is `INSERT` + `PAIR_SET` per item as **one request instead of 2N**. Note what that does and does not buy: the server-side work per record is unchanged, so a client that already pipelines its writes sees no throughput gain (measured 0.94× on 2 000 rows against 256-way concurrent single writes). It is worth reaching for when the client cannot pipeline, when the link has latency, or to keep request and parse overhead down — not as a throughput fix. Not a transaction: items are independent and applied in order, so the reply always carries `requested`/`applied`/`failed` (plus `first_error`) rather than a bare `ERROR`. By default it stops at the first bad item; `continue_on_error=1` skips and keeps going. Assigned keys are returned in `payload=` only with `keys=1` — write-once rows do not need them and a large batch should not pay for them. Cap: 10 000 items. |
| `PAIR_GET <prefix>` | Resolve exactly one name to its key. A point lookup, never a scan — a prefix with no terminal of its own answers `ERROR`, even when keys exist beneath it. |
| `PAIR_DEL <prefix>` | Unbind one name. The value it pointed at survives; pair `DELETE` with it to reclaim the bytes. |
| `PAIR_PURGE <prefix\|*> [batch]` | Unbind **and** delete the payloads of every name under a prefix, looping inside the server until the namespace is empty (`batch` sizes each page, default 4096). This is the bulk form of `PAIR_DEL` + `DELETE`, moved server-side so a namespace wipe is seconds instead of thousands of round trips. `*` empties the whole trie. Payloads are deleted in parallel, the trie entries one at a time — the concurrent-purge race that used to fail mid-way or leave entries behind is fixed (`TestPairPurgeSharedAncestors`). Use `RESET_DB` instead when the whole database is disposable: recreating the directory is cheaper than walking it. |

**In context** — a name is bound, resolved, and hidden from ordinary sweeps. `PAIR_GET` is a point
lookup, so the parent prefix answers `not_found` even though keys live beneath it:

```text
[cheetah_data/notes]> PAIR_SET ctx:BERLIN 1
SUCCESS,pair_set
[cheetah_data/notes]> PAIR_GET ctx:BERLIN
SUCCESS,key=1
[cheetah_data/notes]> PAIR_GET ctx:
ERROR,not_found
[cheetah_data/notes]> PAIR_SET_HIDDEN ctx:_wip 4
SUCCESS,pair_set_hidden
[cheetah_data/notes]> PAIR_SCAN ctx: 8
SUCCESS,count=1,items=6374783a4245524c494e:1
[cheetah_data/notes]> PAIR_SCAN ctx: 8 * include_hidden=1
SUCCESS,count=2,items=6374783a4245524c494e:1;6374783a5f776970:4
# `*` in the cursor position means "from the beginning"; the hidden entry only shows on request
[cheetah_data/notes]> PAIR_DEL ctx:_wip
SUCCESS,pair_deleted
```

### Reading a namespace — one walk, three payload contracts

The first three descend the same subtree and differ only in what they are willing to pay for; the
last three are the async envelope around `PAIR_REDUCE`.

| Command | What it means |
| --- | --- |
| `PAIR_SCAN <prefix> [limit] [cursor] [include_hidden=1]` | **The names.** An ordered page of `<hex_prefix>:<abs_key>` items plus `next_cursor` when more remain. Pages are complete, strictly increasing and resumable: exactly `limit` items until the last one. |
| `PAIR_SUMMARY <prefix> [depth] [branch_limit] [include_hidden=1]` | **The shape, without hydrating a byte.** Terminal count, total/min/max payload bytes, min/max key, max depth, and per-branch fan-out counts down to `depth` (capped at `branch_limit`, default 32). The "how much is under here, and where is it dense?" probe you run *before* committing to a scan. |
| `PAIR_REDUCE <mode> <prefix> [limit] [cursor] [include_hidden=1]` | **The bytes, already processed.** The same page as `PAIR_SCAN`, with each payload hydrated and pushed through a registered reducer, returned inline as base64 — so a client never issues one `READ` per row. Modes: `counts`/`count`/`probabilities`/`probs`/`backoffs`/`continuations`/`continuation` (payload pass-through) and `degree`/`triangle`/`pagerank_seed` (graph adjacency statistics). New modes are registered in [`src/reducers.go`](src/reducers.go), not added to the dispatcher. |
| `PAIR_REDUCE_ASYNC <mode> <prefix> [limit] [cursor]` | The identical request, detached: returns a `job=<id>` immediately instead of blocking on a long sweep. Jobs are in-memory and do not survive a restart. |
| `PAIR_REDUCE_STATUS <job_id>` | How far that job has got — state, progress percent, completed/total. No results. |
| `PAIR_REDUCE_FETCH <job_id>` | `PENDING,…,progress=…` while it runs, then **exactly** the synchronous `PAIR_REDUCE` response, `next_cursor` included. |

**In context** — five city contexts are staged under `ctx:`. The same namespace is then read three
ways, and once asynchronously:

```text
[cheetah_data/notes]> PAIR_SCAN ctx: 3
SUCCESS,count=3,next_cursor=x6374783a4d554e494348,items=6374783a4245524c494e:1;6374783a4c4953424f4e:5;6374783a4d554e494348:7
[cheetah_data/notes]> PAIR_SCAN ctx: 3 x6374783a4d554e494348
SUCCESS,count=2,items=6374783a5041524953:4;6374783a504f52544f:6
# no next_cursor on the second page: the namespace is exhausted

[cheetah_data/notes]> PAIR_SUMMARY ctx: 1 8
SUCCESS,command=PAIR_SUMMARY,count=5,total_payload_bytes=91,min_payload_bytes=17,max_payload_bytes=21,min_key=1,max_key=7,max_depth=6,self_terminal=0,branch_count=4,branches=50:2;42:1;4c:1;4d:1
# 5 names, 91 bytes of payload, and no byte of it was read; branch 50 ("P") holds 2 of them

[cheetah_data/notes]> PAIR_REDUCE counts ctx: 2
SUCCESS,reducer=counts,count=2,next_cursor=x6374783a4c4953424f4e,items=6374783a4245524c494e:1:Y3R4OkJFUkxJTnxDT05URVhUfHYy;6374783a4c4953424f4e:5:Y3R4OkxJU0JPTnxDT05URVhU
# same items as PAIR_SCAN plus a third field per row: the payload, base64, no READ needed

[cheetah_data/notes]> PAIR_REDUCE_ASYNC counts ctx: 4096
SUCCESS,reducer=counts,job=reduce_1,state=queued
[cheetah_data/notes]> PAIR_REDUCE_STATUS reduce_1
SUCCESS,job=reduce_1,state=running,progress=0.00
[cheetah_data/notes]> PAIR_REDUCE_FETCH reduce_1
SUCCESS,reducer=counts,count=5,items=6374783a4245524c494e:1:Y3R4OkJFUkxJTnxDT05URVhUfHYy;…
```

### Record tables — one thing, many fields

A pair name maps to exactly one payload, so describing one thing with several quantities used to mean
several names: `cnt:berlin`, `prob:berlin`, `meta:berlin` — three trie entries, three payloads, three
round-trips, and nothing keeping them consistent with each other. A **record table** declares those
quantities once as fixed-width fields and stores them side by side in a single row.

Rows are ordinary payloads under the reserved `\x06rr:` prefix, so they inherit the payload cache,
slot recycling and paged scanning unchanged; what the table adds is a declared shape. Optional
secondary-index candidates live hidden under `\x08ri:` and are always checked against the live row,
so they are derived acceleration data rather than another source of truth. The schema itself is a
fixed-byte file, `records/<table>.schema` inside the database directory.

| Command | What it means |
| --- | --- |
| `RECORD define table=<t> fields=<spec> [if_not_exists=1]` | Create the table. `<spec>` is `name:type[:bytes]` items separated by commas — `cnt:uint:4,prob:float:4,label:string:12`. Refuses an existing table unless `if_not_exists=1`, which answers with the stored schema and `created=0`. |
| `RECORD alter table=<t> [add=<spec>] [drop=<name,…>] [compact=1]` | **Add or remove fields on a live table.** Neither touches a single row (see below); `compact=1` chains the rewrite when you want the space back immediately. |
| `RECORD compact table=<t>` | Reclaim the bytes dropped fields left behind: offsets are reassigned with no holes and every row is rewritten. Reports `rewritten=<rows>` and the new `width`/`dead_bytes`/`generation`. |
| `RECORD schema table=<t> [rows=1]` | The shape: field count, row width, dead bytes, generation, and the full field list (name/type/bytes/offset/indexed) in `payload=`. `rows=1` adds the live row count — opt-in because counting walks the whole subtree, and describing a table should not cost what reading it does. |
| `RECORD tables` | Every record table in this database with its schema, in `payload=`. |
| `RECORD set table=<t> key=<k> <field>=<value> …` | Upsert a row, writing **only the fields named** — the others keep the bytes they had. Answers `created=1` the first time, `written=<n>`, and the row's absolute key. |
| `RECORD get table=<t> key=<k> [fields=<name,…>]` | One row as a JSON object in `payload=`. `fields=` projects; a field the row predates reads `null`. |
| `RECORD scan table=<t> [prefix=<p>] [limit=<n>] [cursor=<c>] [fields=<name,…>]` | A page of rows — `{"key":"x<hex>","abs_key":<n>,"fields":{…}}` — with `next_cursor` when more remain. `prefix=` filters on the row key, exactly like `PAIR_SCAN` on a namespace. |
| `RECORD select table=<t> field=<f> [op=eq\|ne\|lt\|lte\|gt\|gte] value=<v> [prefix=<p>] [limit=<n>] [budget=<n>] [cursor=<c>] [fields=<name,…>]` | Evaluate a typed field predicate inside the server. `budget=` bounds candidates examined (default 4,096; maximum 262,144), `limit=` bounds matches returned (default 500; maximum 10,000), and the response reports both `scanned=` and `indexed=`. `RECORD reduce` and `RECORD where` are equivalent target spellings. |
| `RECORD index table=<t> [field=<f>] action=create\|rebuild\|drop\|list` | Opt one field into or out of its hidden secondary index, rebuild it from authoritative rows, or list indexed fields. Creating an index scans the live generation once; indexed writes maintain one extra derived entry per value. |
| `DEL records table=<t> key=<k>` | Delete one row (name *and* payload). |
| `DEL records table=<t> drop=1` | Delete the table: every row and secondary index of every generation, then the schema file. |

**Types and byte widths.** The width is per field and part of the declaration, because it is what
keeps a row's addressing arithmetic:

| Type | Widths | Wire form | Notes |
| --- | --- | --- | --- |
| `uint` | 1–8 (default 8) | decimal | big-endian; out-of-range is `ERROR,value_out_of_range:<field>` |
| `int` | 1–8 (default 8) | decimal | two's complement, big-endian |
| `float` | 4 or 8 (default 8) | decimal | 4 bytes is IEEE single — `0.9` reads back as `0.8999999761581421` |
| `bool` | 1 | `1`/`0`/`true`/`false`/`yes`/`no` | |
| `bytes` | 1–4096, **required** | `x<hex>` | zero-padded to the width and returned padded: a fixed field has no length of its own |
| `string` | 1–4096, **required** | text, or `x<hex>` when it contains spaces | NUL-padded; trailing NULs are trimmed on read |

Field names are lowercase `[a-z][a-z0-9_]*`, at most 48 characters, and may not be one of the
command's own modifiers (`table`, `key`, `fields`, `prefix`, `limit`, `cursor`, `add`, `drop`,
`type`, `bytes`, `width`, `name`, `id`, …) — in `RECORD set` a field *is* an argument, so the two
must stay distinguishable. That is checked at `define`/`alter` time, not on writes.

**What changing the schema does to existing rows.** This is the part worth internalising:

- **`add=` never rewrites a row.** A new field is appended at the current row width, so no existing
  field moves. Rows written earlier are *shorter* than the new width and read `null` for the new
  field — not `0`, which would be a value nobody wrote. The next `RECORD set` on that row rewrites it
  at full width, and the field becomes real.
- **`drop=` never rewrites a row either.** The field disappears from the schema and its bytes stay
  where they are, as dead space; the surviving fields keep their offsets and every stored row stays
  readable. `width` therefore does not shrink on a drop — `dead_bytes` grows.
- **`compact` is the only operation that touches rows**, which is why it is explicit. It copies every
  row into the next generation under a new key prefix and only then swaps in the new schema, so an
  interrupted compaction leaves the old layout intact rather than a half-converted table. Rows that
  were still short stay short: what a row never had stays `null`. Enabled indexes are rebuilt into
  the new generation before the same schema commit point.

**Selection and indexes.** Without an index, `RECORD select` walks row-key order and decodes only the
predicate field in-process; rows never cross the wire unless they match. With an index, equality
narrows directly to one encoded value and range predicates walk sortable value order (then row key).
Both paths obey the same `budget=`/`limit=`/`next_cursor` contract. Indexes are opt-in because every
indexed field adds a derived write on row changes; use them for repeated predicates, and keep the
server-side unindexed reducer for occasional analytical passes.

**In context** — one row per n-gram context instead of three namespaces, then a field added, one
dropped, and the space reclaimed:

```text
[cheetah_data/notes]> RECORD define table=ngram fields=cnt:uint:4,prob:float:4,label:string:12
SUCCESS,table=ngram,fields=3,width=20,dead_bytes=0,generation=1,created=1
[cheetah_data/notes]> RECORD set table=ngram key=berlin cnt=42 prob=0.25 label=city
SUCCESS,table=ngram,key=x6265726c696e,created=1,written=3,abs_key=1
[cheetah_data/notes]> RECORD set table=ngram key=berlin cnt=43
SUCCESS,table=ngram,key=x6265726c696e,created=0,written=1,abs_key=1
# one field written; prob and label keep their bytes
[cheetah_data/notes]> RECORD get table=ngram key=berlin
SUCCESS,table=ngram,key=x6265726c696e,abs_key=1,fields=3,payload=eyJjbnQiOjQzLCJsYWJlbCI6ImNpdHkiLCJwcm9iIjowLjI1fQ==
# payload decodes to: {"cnt":43,"label":"city","prob":0.25}

[cheetah_data/notes]> RECORD alter table=ngram add=novelty:float:4 drop=label
SUCCESS,table=ngram,fields=3,width=24,dead_bytes=12,generation=1,added=1,dropped=1
[cheetah_data/notes]> RECORD get table=ngram key=berlin
SUCCESS,…,payload=eyJjbnQiOjQzLCJub3ZlbHR5IjpudWxsLCJwcm9iIjowLjI1fQ==
# payload decodes to: {"cnt":43,"novelty":null,"prob":0.25}
# the row predates `novelty`, and `label`'s 12 bytes are still there — as dead space, not as a field

[cheetah_data/notes]> RECORD compact table=ngram
SUCCESS,table=ngram,fields=3,width=12,dead_bytes=0,generation=2,rewritten=1
[cheetah_data/notes]> RECORD scan table=ngram limit=8
SUCCESS,table=ngram,count=1,payload=W3sia2V5IjoieDYyNjU3MjZjNjk2ZSIsImFic19rZXkiOjMsImZpZWxkcyI6…
# payload decodes to: [{"key":"x6265726c696e","abs_key":3,"fields":{"cnt":43,"novelty":null,"prob":0.25}}]
[cheetah_data/notes]> RECORD select table=ngram field=cnt op=gt value=40 budget=256 fields=cnt,prob
SUCCESS,table=ngram,field=cnt,op=gt,indexed=0,scanned=1,count=1,payload=…
[cheetah_data/notes]> RECORD index table=ngram field=cnt action=create
SUCCESS,table=ngram,field=cnt,action=create,changed=1,indexed=1,entries=1
[cheetah_data/notes]> RECORD select table=ngram field=cnt op=eq value=43
SUCCESS,table=ngram,field=cnt,op=eq,indexed=1,scanned=1,count=1,payload=…
[cheetah_data/notes]> DEL records table=ngram key=berlin
SUCCESS,deleted=1,table=ngram,key=x6265726c696e
```

### Graph — writing what is the case

Full grammar in [Graph Command Language](#graph-command-language).

| Command | What it means |
| --- | --- |
| `GRAPH_NODE_SET id=<id> [labels=…] [props=…] [references=<base64-json[]>]` | Upsert an **entity**. `labels` are the kinds it belongs to (filterable, valueless); `props` are descriptive attributes you will not query on their own; `references` are bounded complete sentences with `id`, `text`, optional `source`, and `ordinal`. Omitting a field keeps the stored one; `references=-` clears the sentence list; `created_at` survives. |
| `GRAPH_NODE_DEL id=<id> [cascade=1]` | Forget the entity. Without `cascade=1` its incident edges are left dangling — pass it whenever you mean "and everything that was said about it". |
| `GRAPH_EDGE_SET from= to= [type=] [weight=] [directed=] [confidence=] [modality=] [ambiguity=] [props=] [autocreate=0]` | Upsert a **relation**, identified by the tuple `(from, to, type, directed)`. `weight` is traversal strength (cost `1/weight`); `confidence`/`modality` are how sure the claim is; `ambiguity` names the group of mutually exclusive readings it belongs to. Missing endpoint nodes are stubbed out unless `autocreate=0`. |
| `GRAPH_EDGE_SET_BATCH items=<base64 json[]> [continue_on_error=1] [type=] [directed=] [weight=] [props=]` | The same upsert for many edges in one round-trip, with the top-level tokens acting as per-item defaults. Reports `requested/applied/created/updated/failed`. Kept for its response contract; `BATCH GRAPH_EDGE_SET type=… items=[…]` is the general form and reports `applied`/`failed` only. |
| `GRAPH_EDGE_DEL from= to= [type=] [directed=]` | **Forget** the relation. Different from writing `confidence=ruled_out`, which keeps it on record as excluded and still answerable. |
| `GRAPH_AMBIGUITY_SET from= group= options=<id>[=<share>][,…] [type=] [normalize=0]` | Write a whole set of **mutually exclusive readings** at once and normalize their shares to sum to 1. A group stores the alternatives and their probability shares; query-time `OR` selects alternatives without storing their exclusivity. |
| `GRAPH_AMBIGUITY_RESOLVE from= group= winner= [drop=1]` | Collapse the set: the winner becomes `certain`, the others `ruled_out` (or are deleted with `drop=1`), and the group dissolves. |

**In context** — *"Marco's cat Luna is a siamese and may be sterile; they both live in Berlin."* One
hedged edge, one batch for the rest, and an alternative set for what is genuinely unknown:

```text
[cheetah_data/notes]> GRAPH_NODE_SET id=cat:luna labels=animal,cat props={"name":"Luna","sex":"female"}
SUCCESS,node_set,id=cat:luna
[cheetah_data/notes]> GRAPH_EDGE_SET from=person:marco to=cat:luna type=owns weight=1.0
SUCCESS,edge_set,id=MXxwZXJzb246bWFyY298b3duc3xjYXQ6bHVuYQ
[cheetah_data/notes]> GRAPH_EDGE_SET from=cat:luna to=condition:sterile type=has_condition confidence=possible
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfY29uZGl0aW9ufGNvbmRpdGlvbjpzdGVyaWxl
# no such node as condition:sterile yet — the edge stubs it out (autocreate=0 would refuse instead)

[cheetah_data/notes]> GRAPH_EDGE_SET_BATCH items=<base64 of [{"from":"cat:luna","to":"city:berlin","type":"lives_in","weight":1.0}, …4 rows]> continue_on_error=1
SUCCESS,requested=4,applied=4,created=4,updated=0,failed=0
[cheetah_data/notes]> GRAPH_EDGE_SET_BATCH items=<base64 of [{"to":"city:berlin","type":"lives_in"}]> continue_on_error=1
SUCCESS,requested=1,applied=0,created=0,updated=0,failed=1,payload=<base64>
# payload decodes to: [{"index":0,"error":"graph_edge_set_requires_from_and_to"}]

# "he moved to Lisbon — or was it Berlin? I think Berlin."
[cheetah_data/notes]> GRAPH_AMBIGUITY_SET from=person:marco type=lives_in group=where_marco options=city:berlin=0.7,city:lisbon
SUCCESS,ambiguity_set,group=where_marco,options=2,confidence_sum=1.0000
# the undeclared alternative takes the remaining 0.3 — one command, both readings on record

[cheetah_data/notes]> GRAPH_EDGE_DEL from=cat:luna to=condition:sterile type=has_condition
SUCCESS,edge_deleted,id=MXxjYXQ6bHVuYXxoYXNfY29uZGl0aW9ufGNvbmRpdGlvbjpzdGVyaWxl
[cheetah_data/notes]> GRAPH_NODE_DEL id=cat:temp cascade=1
SUCCESS,node_deleted,id=cat:temp
```

### Graph — calling it back

Four of these read the *same* adjacency index — `GRAPH_NEIGHBORS`, `GRAPH_DEGREE`,
`GRAPH_NEIGHBOR_TYPES` and `GRAPH_QUERY` — and differ only in how much of it they hydrate.

| Command | What it means |
| --- | --- |
| `GRAPH_NODE_GET id=<id>` | One node record. `ERROR,node_not_found` is an answer — "nothing recorded" — not a failure. |
| `GRAPH_NODE_GET ids=<id>,<id>,…` | **Many node records in one round trip** (at most 256 distinct ids). Hydrates a neighbour list without one command per node; absent ids are listed, not an error. |
| `GRAPH_EDGE_GET from= to= [type=] [directed=]` | One edge record, addressed by its identifying tuple. |
| `GRAPH_NEIGHBORS id= [direction=out\|in\|both] [type=] [limit=] [cursor=]` | **A page of edge records** around a node. The plain adjacency read, cursor-resumable. |
| `GRAPH_DEGREE id= [direction=] [type=] [weighted=1]` | **How many** (and how heavy), as a number. No records are read — the cheapest "how much do I know about X?". |
| `GRAPH_NEIGHBOR_TYPES id= [direction=] [limit=] [cursor=] [weighted=1]` | **Which relations, and how many of each** — a compact `[{type,count,weighted}]` histogram without hydrating a single edge. The fast probe before deciding what to hydrate. |
| `GRAPH_AMBIGUITY_GET from= group= [direction=] [limit=]` | One alternative group read back, strongest reading first, with `confidence_sum` and `top`. |
| `GRAPH_QUERY MATCH … [JOIN/INCLUDE/EXCLUDE …] [WHERE …] [GROUP BY …] [RETURN …] [LIMIT …]` | An ID-anchored walk with boolean predicates, endpoint joins, relationship filters, grouping and field projection. `HOPS`, `BRANCH_LIMIT`, `COST_LIMIT` and `BUDGET` bound execution. Returns `edges`, `nodes`, `paths`, `count`, `rows` or `groups`. |

**In context** — *"What do you know about Luna?"*, asked cheaply first and hydrated only where it
pays. Each of these reads the same `adj/out` index:

```text
[cheetah_data/notes]> GRAPH_DEGREE id=cat:luna direction=both type=* weighted=1
SUCCESS,id=cat:luna,direction=both,type=*,degree=4,weighted_degree=4.000000
# one number, zero records read: "there are four things on file"

[cheetah_data/notes]> GRAPH_NEIGHBOR_TYPES id=cat:luna direction=out limit=16 weighted=1
SUCCESS,count=3,next_cursor=*,payload=<base64>
# payload decodes to: [{"type":"has_breed","count":1,"weighted":1},{"type":"has_condition","count":1,"weighted":1},{"type":"lives_in","count":1,"weighted":1}]
# now you know a has_condition edge exists — before paying to read it

[cheetah_data/notes]> GRAPH_QUERY MATCH (id='cat:luna')-[:*]->(*) RETURN paths LIMIT 8
SUCCESS,return=paths,matches=3,next_cursor=*,payload=<base64>
# payload decodes to: [{"from":"cat:luna","type":"has_breed","to":"breed:siamese","weight":1},
#                      {"from":"cat:luna","type":"has_condition","to":"condition:sterile","weight":1},
#                      {"from":"cat:luna","type":"lives_in","to":"city:berlin","weight":1}]

[cheetah_data/notes]> GRAPH_QUERY MATCH (id='cat:luna')-[:has_condition]->(*) WHERE edge.modality >= 'probable' RETURN count
SUCCESS,return=count,matches=0,next_cursor=*
# the sterility is only `possible`, so nothing here is assertable — matches=0 means "not worth
# stating", never "false"

[cheetah_data/notes]> GRAPH_QUERY MATCH (id='city:berlin')<-[:lives_in]-(*) RETURN nodes LIMIT 8
SUCCESS,return=nodes,matches=4,next_cursor=*,payload=<base64>
# payload decodes to: ["cat:luna","cat:mia","city:berlin","person:marco"]
# reverse question, anchor still on the left; `nodes` includes the anchor itself

[cheetah_data/notes]> GRAPH_QUERY MATCH (*)-[:owns]->(id='cat:luna') RETURN edges LIMIT 8
ERROR,graph_query_parse_failed:left_node_must_be_anchored_by_id
# flip the arrow instead, or read GRAPH_NEIGHBORS id=cat:luna direction=in type=owns
```

### Graph — associative recall

| Command | What it means |
| --- | --- |
| `GRAPH_RECALL seeds=<t>[,…] [precision=] [hops=] [min_sources=] [direction=] [type=] [decay=] [expand=] [phrases=0\|1] [references=0\|1] [reference_limit=] [limit=] [branch_limit=] [budget=] [cache=on\|off\|serve] [cache_limit=]` | **The question you don't know how to ask.** Spreads activation from every seed at once and returns everything they co-activate, ranked, each hit carrying the seeds that reached it, its conceptual distance, the evidence path and a novelty score. Seeds may be free text. `min_sources=2` narrows it to convergences — what several seeds *share*. `references=1` hydrates bounded provenance. `decay=` is the base rate; cache evidence and the optional relation model adapt it without changing that caller input. |
| `GRAPH_RECALL_ASYNC seeds=<t>[,…] [<recall options>]` | The same recall detached under a `graph_recall_<n>` job id. Without an explicit `budget=`, it uses the maximum bounded sweep (262 144) instead of the synchronous default (4 096). |
| `GRAPH_RECALL_STATUS <job_id>` | Retrieves that recall by id and reports state/progress. The equivalent generic form is `JOB status id=<job_id>`. |
| `GRAPH_RECALL_FETCH <job_id>` | `PENDING` while it runs, then the `GRAPH_RECALL` response; consumes the job. `JOB fetch id=<job_id>` keeps `job=` on the terminal response for correlation. |
| `GRAPH_SIMILAR id=<id> [by=context\|lexical\|all] [limit=] [precision=]` | **"What else behaves like this?"** — nodes with the same neighbours (distributional) or the same words in their id (lexical). No edge between them is required. |
| `GRAPH_SUGGEST id=<id> [type=] [direction=] [limit=] [peers=] [precision=]` | **"What is probably true of this and not written?"** — links its similar nodes have and it lacks, with a score and who supports them. Nothing is written. |
| `GRAPH_TERM_INDEX [action=stats\|rebuild\|drop] [limit=] [cursor=]` | Maintenance of the derived `\x05gt:` lexical index that free-text seeds resolve through. Token document frequencies give rare words more weight than generic ones; a bounded trigram + edit-distance fallback repairs misspellings. It is never authoritative: exact ids and synonym edges keep working without it, and `rebuild` is resumable through `next_cursor`. |
| `GRAPH_WORDS learn\|get\|stats\|compare …` | **What words mean the same.** Teaches concepts, groups of words in any language (`river`, `fiume`, `río`); a free-text seed then also resolves to the nodes that say another word of its concept. Unlike `synonym` edges, which join two nodes, this joins spellings. `compare` scores how much two texts say the same. Forget with `DEL graph_words`. [Learned words](#learned-words-synonyms-and-translations). |
| `GRAPH_CACHE stats\|config\|get\|links\|common\|put\|prune …` | **What recall learned.** A cache of *parallel, implicit tables* under `\x07gc:` holding the shortcuts and the convergences that earlier recalls paid for. It is never authoritative — erasing it changes no answer, only how long one takes. See [Association cache](#association-cache--what-recall-learned). |

**In context** — the conversation has been touching Luna and Marco, and nobody has asked a question
yet. Recall answers what a query cannot be written for:

```text
[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 limit=4
SUCCESS,command=GRAPH_RECALL,seeds=2,resolved=3,visited=7,expanded=7,hydrated=16,references=0,count=4,bridges=4,truncated=0,precision=0.100,decay=0.55,cache_decay=1,decay_relations=0,decay_profile=-,cache=miss,cache_injected=0,cache_links=<n>,cache_common=4,payload=<base64>
# payload decodes to {"seeds":[{"term":"cat:luna","matches":[{"id":"cat:luna","score":1,"match":"exact"},
#                                                            {"id":"cat:mia","score":0.445381,"match":"lexical"}]}, …],
#  "associations":[
#   {"id":"city:berlin","score":0.72325,"novelty":0.361625,"distance":1,"source_count":2,"bridge":true,
#    "sources":[{"seed":"cat:luna","activation":0.55,"hops":1},{"seed":"person:marco","activation":0.385,"hops":1}],
#    "via":[{"from":"cat:luna","type":"lives_in","to":"city:berlin","weight":1,"confidence":1,"modality":"certain"}]},
#   {"id":"color:aquamarine","score":0.686125,…,"source_count":2,"bridge":true,…},
#   {"id":"city:lisbon","score":0.240776,…,"via":[{…,"confidence":0.3,"modality":"unlikely"}]}]}
# note the last one: Lisbon scores low precisely because that edge is only `unlikely` — belief is
# part of the ranking, not a separate filter. `resolved=3` is 2 seeds, one of which also matched
# cat:mia lexically.

[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=3 precision=0.05 min_sources=2 limit=4
SUCCESS,command=GRAPH_RECALL,seeds=2,resolved=3,visited=7,expanded=7,hydrated=16,references=0,count=4,bridges=4,truncated=0,precision=0.050,decay=0.55,cache_decay=1,decay_relations=0,decay_profile=-,cache=miss,cache_injected=0,cache_links=<n>,cache_common=4,payload=<base64>
# the "what do these two have to do with each other?" view: only nodes both seeds reach

[cheetah_data/notes]> GRAPH_RECALL seeds=berlin hops=1 precision=0.1 limit=4
SUCCESS,command=GRAPH_RECALL,seeds=1,resolved=1,visited=4,expanded=1,hydrated=3,references=0,count=3,bridges=0,truncated=0,precision=0.100,decay=0.55,cache_decay=1,decay_relations=0,decay_profile=-,cache=miss,cache_injected=0,cache_links=<n>,cache_common=0,payload=<base64>
# "seeds":[{"term":"berlin","matches":[{"id":"city:berlin","score":0.495,"match":"lexical"}]}]
# a bare word, not an id — resolved through the term index, and it says so

[cheetah_data/notes]> GRAPH_RECALL seeds=berln hops=1 limit=4
SUCCESS,command=GRAPH_RECALL,…,payload=<base64>
# "matches":[{"id":"city:berlin","score":…,"match":"fuzzy"}]
# a one-edit misspelling uses the bounded trigram vocabulary; unrelated words still remain unresolved

[cheetah_data/notes]> GRAPH_RECALL_ASYNC seeds=cat:luna,person:marco hops=4 precision=0.02 cache=off
SUCCESS,command=GRAPH_RECALL,job=graph_recall_1,state=queued,total=262144,budget=262144
[cheetah_data/notes]> JOB status id=graph_recall_1
SUCCESS,job=graph_recall_1,kind=graph_recall,state=running,progress=…,completed=…,total=262144,seeds=2,budget=262144
[cheetah_data/notes]> JOB fetch id=graph_recall_1
SUCCESS,job=graph_recall_1,command=GRAPH_RECALL,…,payload=<base64>
# the returned id works with generic JOB status/fetch as well as GRAPH_RECALL_STATUS/FETCH

[cheetah_data/notes]> GRAPH_SIMILAR id=cat:luna limit=3
SUCCESS,command=GRAPH_SIMILAR,id=cat:luna,count=3,truncated=0,payload=<base64>
# payload decodes to: [{"id":"cat:mia","score":0.789888,"context":0.698814,"lexical":0.302385,
#                       "shared_count":2,"shared":["breed:siamese","city:berlin"]}, …]
# luna and mia are never linked to each other; they are similar because of where they both point

[cheetah_data/notes]> GRAPH_TERM_INDEX action=stats
SUCCESS,command=GRAPH_TERM_INDEX,action=stats,enabled=1,entries=14,weighted=1,nodes=7,tokens=12,trigrams=64
[cheetah_data/notes]> GRAPH_TERM_INDEX action=rebuild limit=4096
SUCCESS,command=GRAPH_TERM_INDEX,action=rebuild,nodes=7,terms=14,next_cursor=*
# next_cursor=* means the whole graph fitted in one slice; otherwise pass the token back
```

`cache_links=<n>` is written `<n>` on purpose: admission is **sampled**, so the number of shortcuts
a given run writes back is genuinely not fixed — that is the mechanism, not an omission. See below.

<a id="association-cache--what-recall-learned"></a>
### Association cache — what recall learned

The expensive part of recall is not reading a node. It is **comparing many things to find what they
share** — and doing it again from scratch the next time. `GRAPH_RECALL` therefore learns: every run
offers what it discovered to a set of *parallel, implicit tables* under the reserved `\x07gc:`
prefix, and every later run reads them back for nothing.

Two things get remembered, because there are two different questions:

- a **shortcut** `l/<from>/<to>` — "starting here you reach there, this strongly". A link that had
  cost three hops to find costs zero the next time, and the spread restarts from it with its budget
  intact. The key is directed: spreading activation is not symmetric, and `l/<from>/` being a prefix
  is what makes a node's shortcuts a single scan rather than a search. It stores the strength of the
  path alone, not how well the seed matched its starting node.
- a **convergence** `q/<signature>` — what a whole seed set has in common. This is the memo of the
  comparison itself, for the case where no single input is expensive but comparing all of them is.

**It trains itself; it does not just fill up.** Four mechanisms, and the third does not work without
the first two:

1. **Sampled admission.** A pair never seen before is written only *with a probability*, raised by how
   strong the association is, by how far apart the two nodes were (an adjacent neighbour is no
   shortcut — the graph already finds it) and by how well that *kind* of query has been paying off.
   A one-off association almost never gets stored; a recurring one gets a fresh roll every recall and
   is admitted nearly for certain. You test at random what might matter instead of keeping everything.
2. **Recurrence.** Each row counts `observations` (times the fact was rediscovered) and `hits` (times
   the row actually answered) **separately**. Their ratio is the usage probability — the direct
   measure of whether that row is earning its place, and the thing that distinguishes a row written
   often and read never from one that pays for itself. Only a path through real edges counts as a
   rediscovery: a shortcut confirmed by nothing but itself stops being reinforced and decays.
3. **Continuous pruning and compression.** A background maintainer decays utility over time, drops
   what falls below threshold, and halves the survivors' counters on every completed lap, so the
   numbers stay small and comparable and an old, famous row cannot outrank a new, useful one forever.
   It paces itself on free CPU and memory and skips its turn when the machine is busy.
4. **Query-shape decay feedback.** The same 64 query classes turn their smoothed hit rate into a
   quantized multiplier around recall's base `decay`: 0.75–1.25 in 0.05 steps. Fewer than 32 samples
   stays neutral, and `cache=off` forces this factor to exactly 1. Quantization lets useful feedback
   enter convergence signatures without creating a new cache key for every lookup.

Capacity has two levels. Each database keeps its hot-configurable `graph_cache_capacity`; the engine
also shares one `graph_cache_global_capacity` across every loaded database (default 65,536). A new
row reserves both slots before it is written, so two databases racing cannot cross the process
ceiling; reinforcement costs no new slot, and delete/prune returns it. Startup remains lazy: a
reopened database reconciles its contribution through the same paged census its maintainer already
performs rather than blocking the open on a full scan.

**None of this needs a command.** The maintainer runs on its own; `GRAPH_CACHE prune` exists for an
operator or a test that wants the result *now*.

| Command | What it means |
| --- | --- |
| `GRAPH_CACHE stats [recount=1]` | Counters, hit rate, current epoch and live configuration, plus `global_entries`, `global_capacity`, and loaded `global_databases`. Each query-class row in `payload=` includes its current `decay_factor`. The background maintainer resynchronises the entry estimate after every complete lap (including after a reopen); `recount=1` pays for a full walk immediately and additionally reports the link/query split. |
| `GRAPH_CACHE config [enabled=] [sample=] [capacity=] [half_life=] [min_utility=] [budget=] [interval=] [page=]` | Steers the training live and persists the resulting profile in this database's `settings.ini`; a reopen restores it. The same fields are accepted with a `graph_cache_` prefix by `DB_CONFIG`. |
| `GRAPH_CACHE get from=<id> to=<id>` / `signature=<sig>` | One row, with both recurrence counters, its usage probability and its current utility. |
| `GRAPH_CACHE links id=<id> [limit=]` | Every shortcut known from a node. |
| `GRAPH_CACHE common seeds=<a,b,…> [<recall options>]` | The memorised answer to "what do these have in common?", without redoing the comparison. Takes the same options as `GRAPH_RECALL` because a convergence found at three hops is not the answer to the same question at one. |
| `GRAPH_CACHE put from=<id> to=<id> [score=] [distance=] [sources=]` | Teach a shortcut directly, **bypassing the sampling but not either capacity ceiling** (`ERROR,graph_cache_capacity_reached` when full). This is the hook for a client that already paid an expensive comparison *outside* the graph — two descriptors, two colour fields, two image signatures — and wants the next search to start from the answer. |
| `GRAPH_CACHE prune [limit=] [min_utility=] [age=1]` | Force a sweep. `min_utility=` applies to this pass only and is restored afterwards. |
| `DEL graph_cache [scope=links\|queries\|all] [limit=]` | Erase it. Erasure goes through `DEL` because `DEL` is the protocol's only erasure verb. |

On `GRAPH_RECALL`, `cache=on` (the default) feeds the cache, injects its shortcuts and enables the
query-shape decay factor; `cache=off` disables all three cache effects and fixes `cache_decay=1`;
`cache=serve` will additionally answer a repeated comparison from the stored convergence, when the
graph has not been written since. Relation-specific decay remains independent of this switch.

```text
[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1
SUCCESS,command=GRAPH_RECALL,…,cache=miss,cache_injected=0,cache_links=7,cache_common=2,payload=<base64>
# first run: nothing to reuse. It wrote back 7 shortcuts and the 2 convergences it found.

[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1
SUCCESS,command=GRAPH_RECALL,…,cache=miss,cache_injected=7,cache_links=9,cache_common=4,payload=<base64>
# same query again: those 7 shortcuts came back for free — `via` marks those hops "cached":true —
# and reaching further found 2 more convergences that the first run's budget had not.
# The write-back counts climb like this only because admission was forced on for a reproducible
# example; under the default sampling they start lower and rise as associations recur.

[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 cache=serve
SUCCESS,command=GRAPH_RECALL,…,cache=hit,cache_injected=0,cache_links=0,cache_common=0,payload=<base64>
# the comparison itself was reused. Associations carry "cached":true and no `via` path, which is
# why serving is opt-in while recording and injecting are not — those never change the shape of
# an answer, only what it manages to reach.

[cheetah_data/notes]> GRAPH_CACHE stats recount=1
SUCCESS,entries=11,lookups=7,hits=5,misses=2,stale=0,admitted=11,rejected=0,reinforced=18,pruned=0,
        aged=0,sweeps=0,skipped=0,hit_rate=0.714286,epoch=39,global_entries=11,
        global_capacity=65536,global_databases=1,links=10,queries=1,enabled=1,…
[cheetah_data/notes]> GRAPH_CACHE get from=cat:luna to=country:germany
SUCCESS,score=0.302495,distance=2,sources=2,observations=3,hits=2,usage=0.4,utility=1.7088…,…
# usage=0.4 — two reads for three rediscoveries. A row near 0 is one the maintainer will drop.

[cheetah_data/notes]> GRAPH_EDGE_SET from=person:marco to=city:hamburg type=visited
SUCCESS,command=GRAPH_EDGE_SET,edge=…
[cheetah_data/notes]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 cache=serve
SUCCESS,command=GRAPH_RECALL,…,cache=miss,…
# the graph moved, so the stored comparison no longer answers. Shortcuts survive — they are only
# hints, and a wrong hint costs a wasted branch, never a wrong answer — but a memoised comparison
# is a claim about a state of the graph, so it expires with it.
```

### Prediction tables

A separate store (`prediction_<name>.table`), addressed by prefix, with `table=<name>` selecting
which one (omitted = the unnamed default, which is why responses read `table=`). Prefixes **and**
every value in `value=`, `target=`, `sources=`, `negatives=` follow the same decoding rule as pair
keys: plaintext, or `x<hex>` for binary — a bare hex string is taken literally, so `negatives=646f67`
adds a value spelled `646f67` rather than `dog`. Context matrices and window specs cross the wire as
base64-encoded JSON. Values come back **hex-encoded** in `items=<hex>:<prob>`.

Failures in this family used to answer the bare reason (`inherit_sources_missing`) with no `ERROR,`
prefix. They no longer do: `ExecuteCommand` normalizes any response that opens with neither
`SUCCESS`, `ERROR` nor `PENDING` into `ERROR,<reason>`, so classifying on the prefix is safe here as
everywhere else.

| Command | What it means |
| --- | --- |
| `PREDICT_SET key= value= prob= [weights=] [table=]` | Declare a candidate value for a prefix with its probability and optional context weights. The write path. |
| `PREDICT_QUERY key= [keys=] [ctx=] [windows=] [key_windows=] [merge=avg\|sum\|max] [table=]` | Evaluate one or many prefixes and merge their probability windows under the current backend. The read path. |
| `PREDICT_TRAIN key= target= [ctx=] [lr=] [negatives=<value>[,…]] [table=]` | Move the stored weights toward a target through the forward/backward loop, optionally down-weighting the listed negatives. **Persistent learning.** |
| `PREDICT_CTX key= ctx= [mode=bias\|scale] [strength=] [table=]` | Apply a context adjustment **immediately, without training** — a nudge to this query, not a lesson. |
| `PREDICT_INHERIT key= target= sources=<value>[,…] [merge=] [table=]` | Seed a new value by merging existing ones — how a composite token starts life with its parts' context weights. Every source must already exist under `key`, or the command answers `inherit_sources_missing`. |
| `PREDICT_INHERIT_BATCH items=<base64 json> [key=] [merge=] [table=]` | The same merge for many targets in one call. Kept for its response contract and because it is submittable as a job; [`BATCH`](#batch--one-command-n-argument-sets) is the general form. |
| `PREDICT_INHERIT_ASYNC items=<base64 json> [key=] [merge=] [table=]` | The same batch, detached: returns `job=<id>`. |
| `PREDICT_INHERIT_STATUS <job_id>` | Progress of that job — merged/skipped/failed counters. |
| `PREDICT_INHERIT_FETCH <job_id>` | `PENDING` while it runs, then the batch results. |
| `PREDICT_BACKEND [mode=cpu\|gpu] [table=]` | Read or switch which merger a table uses. The "gpu" path is `webgpu-simulated` — CPU fan-out, not a real WebGPU binding. |
| `PREDICT_BENCH samples= window= [table=]` | Compare the two mergers on this host, so the choice above is measured rather than assumed. |

One prediction table has an optional server-side convention. In `table=graph_recall_decay`, use an
edge type as `key=` and the exact outcomes `carry` and `stop` as values:

```text
PREDICT_SET table=graph_recall_decay key=has_breed value=carry prob=0.9
PREDICT_SET table=graph_recall_decay key=has_breed value=stop prob=0.1
PREDICT_SET table=graph_recall_decay key=mentioned_near value=carry prob=0.1
PREDICT_SET table=graph_recall_decay key=mentioned_near value=stop prob=0.9
```

Recall reads the two base scores with no context, applies a two-way softmax and maps the carry
probability to a 0.5–1.5 multiplier. It never creates this table merely by reading it: an absent
table, relation, or either outcome is neutral. `PREDICT_TRAIN` can refine the same rows. The stable
relation profile digest and the quantized cache factor are both part of a convergence signature, so
`cache=serve` cannot reuse an answer learned under an older decay model. Every `GRAPH_RECALL`
response reports the caller's base `decay`, `cache_decay`, the number of modeled
`decay_relations`, and `decay_profile` (or `-` when neutral).

**In context** — three candidate continuations for the prefix `ctx:the`, then one round of learning
and one composite token seeded from its parts:

```text
[cheetah_data/notes]> PREDICT_SET key=ctx:the value=cat prob=0.6
SUCCESS,table=,prediction_values=1
[cheetah_data/notes]> PREDICT_SET key=ctx:the value=kitten prob=0.25
SUCCESS,table=,prediction_values=2
[cheetah_data/notes]> PREDICT_SET key=ctx:the value=dog prob=0.15
SUCCESS,table=,prediction_values=3
[cheetah_data/notes]> PREDICT_QUERY key=ctx:the
SUCCESS,count=3,backend=cpu,table=,items=636174:0.4269;6b697474656e:0.3009;646f67:0.2722
# items are <hex value>:<merged probability> — 636174 is "cat"

[cheetah_data/notes]> PREDICT_TRAIN key=ctx:the target=cat lr=0.05 negatives=dog
SUCCESS,table=,prediction_values=3,lr=0.0500
[cheetah_data/notes]> PREDICT_QUERY key=ctx:the
SUCCESS,count=3,backend=cpu,table=,items=636174:0.4344;6b697474656e:0.3007;646f67:0.2649
# cat up, dog down, and the change persisted — contrast PREDICT_CTX, which biases nothing on disk

[cheetah_data/notes]> PREDICT_INHERIT key=ctx:the target=feline sources=cat,kitten merge=avg
SUCCESS,table=,prediction_values=4,merged_sources=2
[cheetah_data/notes]> PREDICT_QUERY key=ctx:the
SUCCESS,count=4,backend=cpu,table=,items=636174:0.3191;66656c696e65:0.2655;6b697474656e:0.2209;646f67:0.1946
# "feline" was never trained: it arrived with the averaged context weights of cat and kitten

[cheetah_data/notes]> PREDICT_INHERIT key=ctx:the target=x sources=nosuchvalue
ERROR,inherit_sources_missing
# the prefix is added at the dispatcher boundary, so this family classifies like the others

[cheetah_data/notes]> PREDICT_BACKEND mode=gpu
SUCCESS,table=,backend=webgpu-simulated
[cheetah_data/notes]> PREDICT_BENCH samples=64 window=8
SUCCESS,table=,samples=64,window=8,bench=webgpu-simulated=12.75µs|cpu=1.167µs
# at this size the simulated backend is 10x slower — which is the point of having the command
```

### Cluster placement

Placement metadata only: the server does not route your commands for you.

| Command | What it means |
| --- | --- |
| `CLUSTER_UPDATE replication=<n> <nodeID>=host:port/weight …` (or `json=<base64>`) | Register the topology — who exists, where, and how many replicas a fork wants. Persisted to `cluster_topology.json`. |
| `CLUSTER_STATUS` | The whole picture: node list, replication factor, last update, assignment count. |
| `FORK_ASSIGN <prefix\|*>` | **One** placement: which `fork_id` a prefix hashes to and which nodes own it. The read that `CLUSTER_MOVE` overrides. |
| `CLUSTER_MOVE prefix=<bytes>\|fork=<id> node=<nodeID>` | Force a fork onto a node, build its transfer payload and gossip it to peers. Note the override lives in memory: it is **not** persisted across a restart (see [`NEXT_STEPS.md`](NEXT_STEPS.md)). |
| `CLUSTER_GOSSIP json=<base64>` | The inbound peer channel — heartbeats and `fork_move` messages. Machine-to-machine; do not drive it by hand, and only enable clustering among trusted nodes (the protocol is unauthenticated). |

**In context** — two nodes are registered, the `ctx:` shard is looked up, then pinned:

```text
[cheetah_data/notes]> CLUSTER_STATUS
SUCCESS,cluster_nodes=0,replication=1,updated=0001-01-01T00:00:00Z,nodes=,assignments=0
# the zero time means no topology has ever been registered

[cheetah_data/notes]> CLUSTER_UPDATE replication=2 nodeA=10.0.0.1:4455/2 nodeB=10.0.0.2:4455/1
SUCCESS,cluster_nodes=2,replication=2
[cheetah_data/notes]> CLUSTER_STATUS
SUCCESS,cluster_nodes=2,replication=2,updated=2026-07-22T22:01:21Z,nodes=nodeA@10.0.0.1:4455(cap=2)|nodeB@10.0.0.2:4455(cap=1),assignments=0

[cheetah_data/notes]> FORK_ASSIGN ctx:
SUCCESS,fork_id=45471590a920dbcc,nodes=nodeA|nodeB
# the prefix hashes to one fork; replication=2 puts it on both nodes

[cheetah_data/notes]> CLUSTER_MOVE prefix=ctx: node=nodeB
SUCCESS,fork_id=45471590a920dbcc,node=nodeB
[cheetah_data/notes]> FORK_ASSIGN ctx:
SUCCESS,fork_id=45471590a920dbcc,nodes=nodeB
# the override holds — until the process restarts, when the ring answers nodeA|nodeB again
```

### Server operations

| Command | What it means |
| --- | --- |
| `SYSTEM_STATS` | Live gauges: logical cores, GOMAXPROCS, goroutines, CPU percentages, per-second disk I/O deltas, payload-cache entries/bytes/hits/misses/evictions and an advisory bypass threshold. A cheap heartbeat between ingest and reduce loops. |
| `LOG_FLUSH [limit]` | Recent history: dump **and clear** the in-memory log ring (default depth 256). Entries come back as `payload=<base64>` decoding to a JSON array of strings — the response is still one line. |
| `PAIR_PACK` | Move the trie nodes of the current database from one file each into shared files, in place, while it keeps serving. Writes pause only briefly (`write_pause_ms`), and an interrupted run is settled at the next open. It frees no dead space: `DB_EXPORT` + `DB_IMPORT` does. Answers `converted=0` when the nodes are already shared. Also `JOB submit PAIR_PACK`. |
| `FILE_CHECKPOINT [IDLE=<dur>] [DROP_CACHE] [CLOSE_HANDLES]` | Force the managed-file layer to act now: flush dirty sectors, optionally drop cached sectors and release idle file handles mid-run. The manual form of what shutdown does. |

**In context** — between an ingest stage and a reduce stage, check the machine, settle the files, and
read what the server logged:

```text
[cheetah_data/notes]> SYSTEM_STATS
SUCCESS,command=SYSTEM_STATS,timestamp=2026-07-22T22:01:21Z,logical_cores=8,gomaxprocs=8,goroutines=70,mem_alloc_bytes=2467088,mem_sys_bytes=13977864,process_cpu_pct=0.82,process_cpu_supported=1,system_cpu_pct=NA,system_cpu_supported=0,io_supported=0,recommended_workers=1:1;32:8;256:8;4096:8,payload_cache_enabled=1,payload_cache_entries=65,…
# `NA` + `_supported=0` is how a platform-unavailable metric reports (system CPU and /proc IO on
# macOS); `recommended_workers` is queue-depth → worker-count advice you can size a client on

[cheetah_data/notes]> FILE_CHECKPOINT
SUCCESS,file_checkpoint_flushed=0
# nothing was dirty
[cheetah_data/notes]> FILE_CHECKPOINT IDLE=0s CLOSE_HANDLES
SUCCESS,file_checkpoint_flushed=135
# IDLE=0s means "every handle counts as idle", so all 135 were released

[cheetah_data/notes]> LOG_FLUSH 3
SUCCESS,count=3,payload=<base64>
# payload decodes to: ["2026/07/23 00:01:20.234948 [INFO] Loaded database: scratch",
#                      "2026/07/23 00:01:20.239303 [INFO] Reset database: scratch",
#                      "2026/07/23 00:01:20.239869 [INFO] Loaded database: scratch"]
# the ring is now empty: LOG_FLUSH returns and clears in one step

[cheetah_data/notes]> NOPE arg
ERROR,unknown_command
```

### Telling the look-alikes apart

The command set grew feature by feature, so several names describe the same walk at a different
price. The distinctions that actually matter:

- **`DELETE` vs `PAIR_DEL` vs `PAIR_PURGE` vs `RESET_DB`** — four erasures at four scopes: one
  value, one name, a whole namespace (names *and* values), the whole database (including its pinned
  trie geometry). Deleting a value never removes the names pointing at it, and vice versa. The first
  three are now one verb with the scope written out — `DEL values key=` / `DEL pairs key=` /
  `DEL pairs prefix=` — which is the form to reach for when the distinction is what keeps biting.
- **`PAIR_GET` vs `READ`** — resolution vs hydration. `PAIR_GET` turns a name into a key;
  `READ` turns a key into bytes. Two calls, deliberately: a name can be re-pointed without touching
  the payload.
- **`PAIR_SCAN` vs `PAIR_SUMMARY` vs `PAIR_REDUCE`** — one walk, three contracts: names,
  statistics-without-hydration, hydrated-and-reduced payloads. Choosing wrongly costs an order of
  magnitude, not correctness.
- **`PAIR_SET` vs `PAIR_SET_HIDDEN`** — one flag bit on one entry, not a second namespace. Every
  reader can opt back in with `include_hidden=1`.
- **`PAIR_SET` vs `RECORD set` vs `GRAPH_NODE_SET`** — one name → one payload, one key → several
  declared fixed-width fields, one entity → labels, free-form props and its relations. Reach for a
  record table when the same key would otherwise be repeated under several namespaces; reach for the
  graph when what matters is what the thing is *connected to*.
- **`RECORD alter drop=` vs `RECORD compact`** — retiring a field vs reclaiming its bytes. The first
  is a schema edit that no row notices; the second is the rewrite, and the only one that costs
  anything.
- **synchronous vs `_ASYNC` + `_STATUS`/`_FETCH`** — identical work, different envelope. Both
  families (`PAIR_REDUCE_*`, `PREDICT_INHERIT_*`) now run on the single `JOB` envelope and keep their
  own response fields only in their alias formatters, so a job id, a progress percentage and a
  fetch-consumes-the-job contract mean the same thing in both.
- **`GRAPH_NEIGHBORS` vs `GRAPH_DEGREE` vs `GRAPH_NEIGHBOR_TYPES` vs `GRAPH_QUERY … RETURN`** — one
  adjacency scan at four hydration levels: edge records, a count, a per-type histogram, and records
  filtered by predicates over several hops. `GRAPH_QUERY … RETURN count` and `GRAPH_DEGREE` answer
  the same question for a single unfiltered hop.
- **`GRAPH_QUERY` vs `GRAPH_RECALL`** — a question you can already phrase (anchored, exact, bounded)
  vs one you cannot (seeded, ranked, evidence-carrying).
- **`GRAPH_RECALL` vs `GRAPH_SIMILAR`** — what is *around* these terms vs what *behaves like* this
  node.
- **`GRAPH_SIMILAR` vs `GRAPH_SUGGEST`** — the nodes like this one vs the facts they have and it lacks.
- **`GRAPH_EDGE_DEL` vs `confidence=ruled_out`** — forgetting vs recording an exclusion. Only the
  second keeps *"weren't you saying light blue?"* answerable.
- **`GRAPH_EDGE_SET` vs `GRAPH_EDGE_SET_BATCH` vs `GRAPH_AMBIGUITY_SET`** — one edge, many
  independent edges, one set of edges that are *alternatives to each other*.
- **`PREDICT_TRAIN` vs `PREDICT_CTX`** — a lesson that persists vs a bias applied to the next query.
- **`CLUSTER_STATUS` vs `FORK_ASSIGN`** — the whole map vs the owners of one prefix.
- **`SYSTEM_STATS` vs `LOG_FLUSH`** — live gauges vs recent history (and `LOG_FLUSH` is destructive:
  it clears what it returns).
- **`PAIR_PACK` vs `DB_EXPORT` + `DB_IMPORT`** — same database, nodes moved into shared files, dead space
  kept, vs a rebuilt copy: compact, portable, and free to change the trie stride.
- **`RESET_DB` vs `PAIR_PURGE *`** — recreate the directory empty, which adopts new trie
  overrides, vs empty the trie in place, which keeps the format pinned in `pairs/format.dat`.

### Response and paging notes

- `PAIR_SCAN` replies carry `items=<hex_prefix>:<abs_key>;…` plus `next_cursor=<token>` when more
  pages remain; reissue `PAIR_SCAN <prefix> <limit> <token>` to continue. Cursor continuation is
  **positional** — there is no `CURSOR` keyword outside `GRAPH_QUERY`.
- `PAIR_REDUCE` returns the same items with an extra `:<base64>` field per row, so counters and
  probabilities arrive already hydrated. `PAIR_REDUCE_FETCH` answers
  `PENDING,…,progress=<percent>,completed=<n>,total=<n>` while the job runs — enough for a client to
  emit keep-alive logs — and then mirrors the synchronous response exactly, `next_cursor` included.
- Graph storage occupies four isolated namespaces (`node`, `edge`, `adj/out`, `adj/in`) plus the
  `graph/idx/` property index, so node/edge writes never force a full graph scan and
  `GRAPH_NEIGHBORS`/`GRAPH_QUERY` always execute as prefix scans over an adjacency index. The full
  `GRAPH_QUERY` grammar — patterns, predicates, `HOPS`/`BRANCH_LIMIT`/`COST_LIMIT`, `RETURN` modes —
  is in [Pattern queries](#pattern-queries--graph_query).
- `RECORD scan` and `RECORD select` page the same way with named arguments instead of positional ones —
  `limit=`/`cursor=`, the cursor being the `x<hex>` token the previous page returned — and each row
  arrives already decoded into its declared fields. Selection additionally bounds examined candidates
  with `budget=` and reports whether an optional field index served the page.
- Every paging command uses the same convention: `next_cursor=*` (or absent) means the scan is
  exhausted, and `*` as an *input* cursor or prefix means "start from the beginning / no prefix".

## Byte-wise (binary) protocol

The text protocol describes everything as a string: `42` costs two bytes, `0.25` four, a 32-byte key
sixty-four in hex, and the command name itself anywhere from four to twenty-three. Over TCP a client
can instead speak the **binary protocol**, where the command is a 2-byte index and every value
travels in its own type — unsigned, signed, floating point, bytes, boolean, or an enumeration id.

It is the same protocol, not a second one. A request frame is decoded into the *canonical command
line* and routed exactly as if it had arrived as text; the answer line is re-encoded into a response
frame. Nothing about a command changes, no command has to opt in, and a command added tomorrow is
reachable in binary the day it exists. The CLI is unaffected — it stays text.

### Turning it on

A binary connection is declared by its **first byte**: frames begin with `0xC7`, which no text
command can start with, so the server picks the mode without any prior negotiation. The first frame
must be a handshake:

```text
0xC7  0x01  <u32be length>  <version> <uint_bytes> <int_bytes> <float_bytes> <flags>
```

A width of `0` means "the server's default" (8 for all three), so a client with an opinion about
floats alone does not have to state one about integers. The server answers with an **ack** carrying
the effective widths, the index `epoch` and `digest`, and — in full — the command index and the
argument-key dictionary. Those two tables arrive here rather than on request because a response
names its fields by index: a client that did not yet have the dictionary could not read even the
answer to `ALIAS keys`.

### Frames

```text
0xC7  <u8 type>  <u32be body length>  <body>          type: 1 handshake · 2 ack · 3 request · 4 response

request body    u8 flags            bit0: command sent by name · bit1: a ":<suffix>" follows
                u16be | name        the command index, or a length-prefixed name
                [suffix]            the ":16" of INSERT:16
                u16be argc
                arguments:
                  u8 key mode       0 positional · 1 indexed (u16be) · 2 inline (length + name)
                  u8 type tag       high nibble the type, low nibble the byte width
                  value

response body   u8 status           0 other · 1 SUCCESS · 2 ERROR · 3 PENDING
                u16be field count
                fields               the same key/type/value triples
```

| Type | Tag | Value bytes | Renders as |
| --- | --- | --- | --- |
| string | `0x0` | `u32be` length + UTF-8 | the text itself |
| bytes | `0x1` | `u32be` length + raw | `x<hex>` — the escape every binary key should use |
| uint | `0x2` | *width* bytes, big-endian | decimal |
| int | `0x3` | *width* bytes, two's complement | decimal |
| float | `0x4` | 4 or 8 bytes, IEEE-754 | shortest round-trip decimal |
| bool | `0x5` | 1 byte | `1` / `0` |
| enum | `0x6` | `u8` family + `u16be` id | the name behind the id (family 1 = commands, 2 = argument keys) |
| null | `0x7` | none | the argument disappears — how an optional modifier stays in a client's struct |

The **canonical line remains the contract**, and its limits still apply: a `key=value` value may not
contain whitespace, and a frame that would produce one is refused rather than silently truncated.
The `bytes` type is the way out, and in binary it costs nothing extra. The one relaxation is the
*last* positional argument, which may contain spaces because in the text line it is the rest of the
line — which is exactly what `INSERT`, `EDIT` and `PAIR_SET` treat it as.

### Where a number's width comes from

An integer on the wire does not say how wide it is. Four sources answer that, most specific first:

1. **the type tag** — an explicit width of 1…8, which always wins and never depends on anything else;
2. **the table's profile** — "this table uses 4-byte integers", declared with `ALIAS profile` and
   *persisted per database*, so two processes writing the same table encode it the same way;
3. **the session defaults** — negotiated in the handshake, valid for the connection;
4. **the server defaults** — 8, 8, 8.

The table profile applies to the arguments that come **after** `table=` in the same frame: arguments
are decoded in order, and the table is not known before it has been read. Put `table=` first. An
explicit width in the tag is the only thing that never depends on that ordering.

### `ALIAS` — asking what the numbers mean

Two things a client cannot derive on its own: the command index, which changes whenever a command or
an alias is added or removed, and a table's numeric widths, which belong to the database. Both are
readable, and both come with a digest so a cached copy is checked in sixteen characters:

| Command | What it answers |
| --- | --- |
| `ALIAS list [from=] [limit=] [kind=]` | the whole index as `payload=<base64 json>` of `{id,name,kind}`, plus `epoch=`/`digest=`/`total=`. `kind` is `micro`, `alias`, `builtin`, `engine` or `frontend` — descriptive; every kind is callable the same way |
| `ALIAS get name=<COMMAND>` · `ALIAS get id=<n>` | one entry, resolved either way |
| `ALIAS keys [from=] [limit=]` | the argument-key dictionary, same shape. Missing from it is not an error — an unknown key simply travels spelled out, so the dictionary is a compression and never a restriction |
| `ALIAS types` | the value types with their numbers, the enum families, the key modes and the server's default widths |
| `ALIAS profile table=<t>` | the **resolved** widths (what the server will actually use) alongside the declared ones, `declared_*` being `0` where the table says nothing |
| `ALIAS profile table=<t> [uint=<n>] [int=<n>] [float=<n>]` | declare them. `uint`/`int` are 1…8 bytes, `float` is 4 or 8 — the same rules a record-table field obeys |
| `ALIAS profile table=<t> reset=1` | drop the declaration |
| `ALIAS profile` | every declared profile |
| `ALIAS digest` | just the identity: `epoch=`, `digest=`, `keys_digest=`, and the two counts |

The index ids are **not** a stable wire contract the way response field names are — they are derived
from the server's command inventory, which is exactly what makes adding or removing an alias free.
The digest is what a client verifies them against, and the handshake ack hands it over for nothing.

```text
[cheetah_data/notes]> ALIAS digest
SUCCESS,version=1,epoch=1,digest=4f2b9c1ad8e73056,commands=62,keys_digest=91c4de07a5b3f218,keys=81
[cheetah_data/notes]> ALIAS get name=RECORD
SUCCESS,id=57,name=RECORD,kind=micro,digest=4f2b9c1ad8e73056
[cheetah_data/notes]> ALIAS profile table=ngram uint=4 float=4
SUCCESS,table=ngram,uint=4,int=8,float=4,declared=1,declared_uint=4,declared_int=0,declared_float=4,updated=1
# int was never declared, so it reads as the default 8 rather than as a zero
```

Both binders speak it: `new CheetahClient({binary: true})` in Node, `CheetahClient(..., binary=True)`
in Python. Because the frames are a transcoding of the same lines, every command layer above the
socket — `kv`, `graph`, `records`, `predict`, `admin`, `CheetahDatabase` — works unchanged.

## Command Walkthroughs

The CLI and TCP listener both speak newline-delimited commands, so anything you can type by hand can
be scripted from tests or adapters. A quick ingestion session looks like:

```text
[cheetah_data/default]> INSERT:5 HELLO
SUCCESS,key=1
[cheetah_data/default]> READ 1
SUCCESS,size=5,value=HELLO
[cheetah_data/default]> EDIT 1 HELLO
SUCCESS,key=1_updated
[cheetah_data/default]> DELETE 1
SUCCESS,key=1_deleted
```

- `INSERT:<declared_size>` validates that the payload length matches the colon-suffix (or infers it
  when omitted), writes the bytes into the size-partitioned value table, and returns the absolute
  key (`mainKeys` offset). `READ`, `EDIT`, and `DELETE` operate on that numeric key and either reuse
  cache hits or fall back to deterministic `ReadAt` offsets inside the same value table file.
- Pair namespaces bind human-readable prefixes to absolute keys. For ASCII prefixes you can type
  them directly; binary prefixes use `x<hex>` (the same helper that `PAIR_SCAN` and `PAIR_REDUCE`
  emit). Example:

  ```text
  [cheetah_data/default]> INSERT:18 ctx:BERLIN|CONTEXT
  SUCCESS,key=42
  [cheetah_data/default]> PAIR_SET ctx:BERLIN 42
  SUCCESS,pair_set
  [cheetah_data/default]> PAIR_GET ctx:BERLIN
  SUCCESS,key=42
  ```

- `PAIR_SCAN` walks the trie in lexical order. Limits and cursors keep the scan resumable:

  ```text
  [cheetah_data/default]> PAIR_SCAN ctx: 2
  SUCCESS,count=2,next_cursor=x000104,items=6378743a4245524c494e:42;6378743a4e41584f53:77
  [cheetah_data/default]> PAIR_SCAN ctx: 2 x000104
  SUCCESS,count=2,items=6378743a4e45574f524c4c:81;6378743a5041524953:96
  ```

  Here each `items` entry is `<hex_prefix>:<abs_key>`. Passing `*` as the prefix or cursor makes the
  server start from the root or continue from “wherever you left off,” respectively.
- `PAIR_REDUCE` stays in the same namespace but executes a Go reducer before streaming rows back. A
  counts example (base64 payload contains packed counters so the client can decode without `READ`):

  ```text
  [cheetah_data/default]> PAIR_REDUCE counts ctx: 1
  SUCCESS,reducer=counts,count=1,next_cursor=x0000af,items=6378743a4245524c494e:42:AAEAAAABAAAD
  ```

  Reducers control the payload schema; if you extend `src/commands.go` with a new reducer you only need
  to document how to decode its base64 block.
- `PAIR_PURGE <prefix> [page_size]` wipes every pair entry beneath the prefix and deletes the backing
  payload keys inside Go. Use `PAIR_PURGE ctx:` (or `*` to nuke the entire trie) when you need a hot
  reset before an ingest run—each batch clears up to 4096 entries so the purge finishes in seconds
  instead of hours of TCP round-trips.
- `RESET_DB [name]` closes the target database, deletes `cheetah_data/<name>` on disk, and reopens it
  empty so hot-path clients can wipe everything (pairs, value tables, metadata) with a single command.
  Omitting the name resets whichever database is currently selected on the connection/CLI prompt.
- `SYSTEM_STATS` is a cheap heartbeat: call it between ingest/reduce loops to track CPU, memory, and
  fd counts without spawning `top`. Because `src/database.go` formats it in CSV-like key/value pairs, it
  can be parsed by shell scripts (`awk -F,`) or structured log scrapers.

- **Prediction tables & context matrices.** The database can now host multiple prediction tables
  (stored as fixed-byte `prediction_<name>.table` files alongside the trie; JSON only appears on the
  CLI for request/response payloads) and expose GPU-style probability merges:

  - `PREDICT_SET key=<prefix> value=<bytes> prob=<0-1> [weights=<base64 json>] [table=name]` stores a
    candidate value for the given prefix. Context weights use the `ContextWeight` JSON schema defined
    in [`src/prediction_table.go`](src/prediction_table.go) (encode the JSON blob, then pass it as base64).
  - `PREDICT_QUERY key=<prefix> [keys=a,b,c] [ctx=<base64 json>] [windows=<base64 json>]
    [key_windows=<base64 json>] [merge=avg|sum|max] [table=name]` evaluates one or many prefixes and
    merges their probability windows. `ctx` may be a base64-encoded JSON array (`[[...], ...]`) or an
    object like `{"rows":[[...]],"weights":[...]}` where weights scale each row. `keys=` lets you
    query several prefixes at once, while `key_windows=` accepts a base64 array of
    `{ "key": "<hex>", "windows": [[...], ...] }` objects for per-prefix window overrides. Responses
    include the backend name (`cpu` or the simulated `webgpu-simulated` merger).
  - `PREDICT_TRAIN key=<prefix> target=<bytes> [ctx=<base64 json>] [lr=0.01] [table=name]
    [negatives=<value>,...]` adjusts stored weights via the forward/backward loop (optionally
    down-weighting bad predictions listed in `negatives=`). The table now persists normalized window
    hints from every training/adversarial context and blends them into queries automatically when no
    `windows=` payload is supplied. `PREDICT_CTX key=<prefix> ctx=<base64 json> [mode=bias|scale]
    [strength=1] [table=name]` applies an immediate context bias without retraining.
  - `PREDICT_INHERIT key=<prefix> target=<bytes> sources=<value>,... [merge=avg|sum|max] [table=name]`
    merges existing prediction values into a new target (for example, to seed composite/merged
    tokens with inherited context weights).
  - `PREDICT_INHERIT_BATCH items=<base64 json> [key=<prefix>] [merge=avg|sum|max] [table=name]`
    processes multiple inherit requests in one call. The JSON payload is an array of
    `{ "key": "…", "target": "…", "sources": ["…", ...], "merge": "avg" }` objects.
  - `PREDICT_INHERIT_ASYNC items=<base64 json> [key=<prefix>] [merge=avg|sum|max] [table=name]`
    queues a batch job and returns a `job` token for later polling.
  - `PREDICT_INHERIT_STATUS <job_id>` reports job progress (merged/skipped/failed counts).
  - `PREDICT_INHERIT_FETCH <job_id>` returns batch results once the job completes (or `PENDING` while running).
  - `PREDICT_BACKEND [mode=cpu|gpu] [table=name]` toggles the probability merger per table, and
    `PREDICT_BENCH samples=<n> window=<len> [table=name]` compares CPU vs accelerated merges on the
    current host.

  All prediction commands accept plaintext prefixes or the `x<hex>` form — and so does every
  *value* they take (`value=`, `target=`, `sources=`, `negatives=`, and the same fields inside an
  `items=` payload), so a bare hex string is stored literally rather than decoded. Context matrices
  and window specs must be base64-encoded JSON so CLI input stays newline-safe. Values are returned
  hex-encoded in `items=<hex>:<prob>`.

- **Cluster coordination.** Multi-node deployments can now tell cheetah where each fork lives. Set
  `CHEETAH_NODE_ID=<id>` on every server, then use:
  - `CLUSTER_UPDATE replication=<n> nodeA=host:port/weight ...` (or `json=<base64>`) to register the
    topology,
  - `CLUSTER_STATUS` to view assignments,
  - `FORK_ASSIGN <prefix|*>` to see which nodes own a shard, and
  - `CLUSTER_MOVE prefix=<bytes>|fork=<id> node=<nodeID>` to override placement (broadcast to peers via
    `CLUSTER_GOSSIP json=<payload>`). Overrides persist next to `cluster_topology.json`, so restarts
    keep the new mapping.

## Graph Command Language

cheetah-db stores a labeled **property graph** next to the KV/pair data and drives it with the same
newline-delimited protocol. The surface splits cleanly into **setting** information (nodes, edges,
properties) and **calling** it back (point reads, adjacency, degree, and pattern queries). Graph
records are just opaque byte keys to the trie: they live under four reserved control-byte namespaces —
`\x01gn:` (nodes), `\x02ge:` (edges), `\x03go:` (out-adjacency), `\x04gi:` (in-adjacency) — plus a
`graph/idx/` property index, so node/edge writes never trigger a full graph scan and adjacency reads
are always prefix scans.

### Data model

- **Node** — `{ id, labels[], props{}, created_at, updated_at }`. `id` is any non-empty string; the
  server only trims it (it does **not** sanitize or add suffixes — any such convention lives in the
  client). `labels` is stored as a deduplicated, sorted set; `props` is a free-form JSON object.
- **Edge** — `{ id, from, to, type, directed, weight, confidence, modality, ambiguity, props{},
  created_at, updated_at }`. An edge is uniquely identified by the tuple `(from, to, type, directed)`;
  setting the same tuple again **upserts** it. `weight` defaults to `1.0` and `directed` defaults to
  `1` (true).
- **Belief fields** — `confidence` (0–1), `modality` (a word from an ordered scale) and `ambiguity`
  (the group of mutually exclusive alternatives this edge belongs to) are optional and describe *how
  sure* the edge is, as opposed to `weight`, which is traversal strength. They are omitted from the
  record when never declared, and an edge that declares nothing counts as `certain`. See
  [Uncertainty and ambiguity](#uncertainty-and-ambiguity).
- **Properties** cross the wire as JSON — inline for simple values (`props={"since":2020}`) or
  base64-encoded JSON (`props=<base64>`) when the blob would contain spaces/newlines. Values may be
  strings, numbers, or booleans; `edge.props.*` values are additionally mirrored into a secondary
  index for fast `WHERE` filtering.
- **Record payloads** — every command that returns records answers `...,payload=<base64>`, where the
  base64 decodes to the JSON record (or a JSON array of records). This keeps each response on one line
  for line-oriented clients.

### Setting information

| Command | Purpose |
| --- | --- |
| `GRAPH_NODE_SET id=<id> [labels=a,b] [props=<json\|base64>] [references=<base64-json[]>]` | Upsert a node (preserves `created_at`; keeps existing labels/props/references when omitted). References are complete sentence objects `{id,text,source?,ordinal?}`; missing ids are SHA-256-derived, and `references=-` clears them. |
| `GRAPH_EDGE_SET from=<id> to=<id> [type=<t>] [weight=<f>] [directed=0\|1] [props=<json\|base64>] [autocreate=0\|1]` | Upsert one edge plus its adjacency/index entries. Missing endpoint nodes are auto-created unless `autocreate=0`. |
| `GRAPH_EDGE_SET_BATCH items=<base64 json[]> [continue_on_error=0\|1] [type=…] [directed=…] [weight=…] [props=…]` | Bulk upsert in one round-trip; top-level `type/directed/weight/props` act as per-item defaults. |
| `GRAPH_NODE_DEL id=<id> [cascade=1]` | Delete a node; `cascade=1` also removes its incident edges. |
| `GRAPH_EDGE_DEL from=<id> to=<id> [type=<t>] [directed=0\|1]` | Delete the edge addressed by the tuple. |
| `GRAPH_AMBIGUITY_SET from=<id> group=<g> options=<id>[=<share>][,…] [type=<t>] [normalize=0\|1]` | Write a whole set of mutually exclusive alternatives, shares normalized to sum 1. |
| `GRAPH_AMBIGUITY_RESOLVE from=<id> group=<g> winner=<id> [drop=0\|1]` | Collapse the set: winner becomes `certain`, the others `ruled_out` (or deleted). |

```text
[cheetah_data/graphlang]> GRAPH_NODE_SET id=alice labels=person,user props={"city":"berlin","age":30}
SUCCESS,node_set,id=alice
[cheetah_data/graphlang]> GRAPH_EDGE_SET from=alice to=bob type=follows weight=0.9 props={"since":2020} directed=1
SUCCESS,edge_set,id=MXxhbGljZXxmb2xsb3dzfGJvYg
[cheetah_data/graphlang]> GRAPH_EDGE_SET_BATCH items=<base64 of [{"from":"alice","to":"carol","type":"follows","weight":0.4}, …]> continue_on_error=1
SUCCESS,requested=2,applied=2,created=2,updated=0,failed=0
```

`GRAPH_EDGE_SET` returns the opaque edge `id`; the batch form reports
`requested/applied/created/updated/failed`, adding a base64 `payload=` array of `{index,error}`
objects when some rows fail under `continue_on_error=1`. Edge upserts also stub out any `from`/`to`
node that does not exist yet (disable with `autocreate=0`).

### Calling information

| Command | Returns |
| --- | --- |
| `GRAPH_NODE_GET id=<id>` | `payload=` the node record (or `ERROR,node_not_found`). |
| `GRAPH_NODE_GET ids=<id>,<id>,…` | `count` (records found), `missing`, and `payload=` `{"nodes":[records in request order, repeats once],"missing":[ids]}`; more than 256 distinct ids → `ERROR,graph_node_get_too_many_ids,max=256`. |
| `GRAPH_EDGE_GET from=<id> to=<id> [type=<t>] [directed=0\|1]` | `payload=` the edge record (or `ERROR,edge_not_found`). |
| `GRAPH_NEIGHBORS id=<id> [direction=out\|in\|both] [type=<t\|*>] [limit=<n>] [cursor=<tok>]` | `count`, `next_cursor`, and `payload=` an array of edge records. |
| `GRAPH_DEGREE id=<id> [direction=out\|in\|both] [type=<t\|*>] [weighted=0\|1]` | `degree` (plus `weighted_degree` when `weighted=1`). |
| `GRAPH_NEIGHBOR_TYPES id=<id> [direction=out\|in\|both] [limit=<n>] [cursor=<tok>] [weighted=0\|1]` | `payload=` a compact relation histogram `[{type,count,weighted}]`. |
| `GRAPH_AMBIGUITY_GET from=<id> group=<g> [direction=out\|in] [limit=<n>]` | `count`, `confidence_sum`, `top`, `top_modality`, and `payload=` the alternatives, strongest first. |
| `GRAPH_RECALL seeds=<t>[,…] [precision=…] [hops=…] [min_sources=…] [references=0\|1] [reference_limit=…] […]` | `resolved`, `visited`, `expanded`, `references`, `count`, `bridges`, `truncated`, base `decay`, adaptive `cache_decay`, `decay_relations`, `decay_profile`, and `payload=` the resolved seeds plus the ranked associations. With `references=1`, each association may include complete stored sentences and episodic source payloads. See [associative recall](#associative-recall--graph_recall-graph_similar). |
| `GRAPH_RECALL_ASYNC <same arguments>` / `GRAPH_RECALL_STATUS <job_id>` / `GRAPH_RECALL_FETCH <job_id>` | Submit, retrieve progress by id, then consume the final recall response. Generic `JOB status id=` / `JOB fetch id=` accept the same `graph_recall_<n>` id; the generic terminal response retains `job=`. |
| `GRAPH_SIMILAR id=<id> [by=context\|lexical\|all] [limit=<n>]` | `count`, `truncated`, and `payload=` `[{id,score,context,lexical,shared_count,shared,labels}]`. |
| `GRAPH_SUGGEST id=<id> [type=\|types=<t,…>] [direction=out\|in\|both] [limit=<n>] [peers=<n>] [precision=] [branch_limit=] [budget=]` | `count`, `peers` (similar nodes that voted), `truncated`, and `payload=` `[{type,direction,id,score,support,peers,existing,labels}]`. |
| `GRAPH_TERM_INDEX [action=stats\|rebuild\|drop] [limit=<n>] [cursor=<tok>]` | `entries`/`enabled` plus `weighted`, indexed `nodes`, distinct `tokens`, and `trigrams` (stats); `nodes`+`terms`+`next_cursor` (rebuild); `removed` (drop). |
| `GRAPH_WORDS learn concept=<id> words=<a,b,…> [weight=<n>] [mode=set\|add]` / `learn items=<base64 json[]> [mode=] [continue_on_error=0\|1]` | `requested`, `applied`, `words`, `failed`, and `payload=` `[{index,error}]` when some failed. |
| `GRAPH_WORDS get word=<w> [limit=<n>]` / `get concept=<id>` / `stats` | `payload=` `{word,concepts:[{concept,weight}],associates:[{word,strength,indexed}]}` or `{concept,words:[{word,weight}]}`; `concepts`+`words` counts (stats). `ERROR,not_found` for the unknown. |
| `GRAPH_WORDS compare text=<t> with=<base64 json[]>` | `count`, `payload=` `[{index,score,covers,covered}]`, one per text (1 to 256 texts of 1 to 512 words). |
| `DEL graph_words word=<w>` / `concept=<id>` / `all=1` | `deleted` (concepts for `all=1`). |

```text
[cheetah_data/graphlang]> GRAPH_NODE_GET id=alice
SUCCESS,id=alice,payload=<base64>
# payload decodes to: {"id":"alice","labels":["person","user"],"props":{"age":30,"city":"berlin"},"created_at":…,"updated_at":…}

[cheetah_data/graphlang]> GRAPH_NEIGHBORS id=alice direction=out type=* limit=8
SUCCESS,count=2,next_cursor=*,payload=<base64>
# payload decodes to: [{"from":"alice","to":"carol","type":"follows","weight":0.4,…}, {"from":"alice","to":"bob","type":"follows","weight":0.9,"props":{"since":2020},…}]

[cheetah_data/graphlang]> GRAPH_DEGREE id=alice direction=out type=* weighted=1
SUCCESS,id=alice,direction=out,type=*,degree=2,weighted_degree=1.300000

[cheetah_data/graphlang]> GRAPH_NEIGHBOR_TYPES id=alice direction=out limit=16 weighted=1
SUCCESS,count=1,next_cursor=*,payload=<base64>
# payload decodes to: [{"type":"follows","count":2,"weighted":1.3}]
```

Defaults: `direction=out`, `type=*` (all types), `limit=128` (max 2048). `next_cursor=*` means the
scan is exhausted (and, as an input cursor, `*` means "start from the beginning"); pass a returned
token back as `cursor=<tok>` to page. `direction=both` merges both sides and does not accept a cursor.
`GRAPH_NEIGHBOR_TYPES` is the fast path for feature extraction — it aggregates a per-relation histogram
without hydrating edge payloads.

### Pattern queries — `GRAPH_QUERY`

```text
GRAPH_QUERY MATCH (<left>)-[:<type|*>]->(<right>)     # outgoing adjacency
GRAPH_QUERY MATCH (<left>)<-[:<type|*>]-(<right>)     # incoming adjacency
  [JOIN (<endpoint>)-[:<type|*>]->(<target>) ...]
  [INCLUDE (<endpoint>)-[:<type|*>]->(<target>) ...]
  [EXCLUDE (<endpoint>)-[:<type|*>]->(<target>) ...]
  [WHERE <expression>]
  [HOPS <max> | <min>..<max>]       # default 1..1, max 16
  [BRANCH_LIMIT <n>]                # multihop fan-out cap (default 128)
  [COST_LIMIT <float>]              # accumulated cost, each hop costs 1/weight
  [BUDGET <n>]                      # default 16384, max 1048576 work units
  [CACHE auto | off]                # default auto, relationship existence checks
  [GROUP BY <field>[,<field>...]]
  [RETURN edges | nodes | paths | count | rows | groups]
  [RETURN [DISTINCT] <field> [AS <alias>][,...]]
  [RETURN COUNT(* | [DISTINCT] <field>) [AS <alias>][,...]]
  [RETURN MIN(<field>) | MAX(<field>) [AS <alias>][,...]]
  [INCLUDE FIELDS <path>[,<path>...]]
  [EXCLUDE FIELDS <path>[,<path>...]]
  [LIMIT <n>]                       # default 128, max 2048
  [CURSOR <token>]
```

- **Node patterns** are `*`, `id='value'`, `label='value'`, or both assignments separated by a comma.
  The **left node must have an ID**. Both arrows anchor on the left: outgoing uses `adj/out`, incoming
  uses `adj/in`. Predicates stay edge-oriented: `from` and `to` mean the record's endpoints, even on
  an incoming walk. Type and target ID together narrow the trie prefix to that exact pair.
- **WHERE** supports `= != <> < <= > >=`, `IN (...)`, `NOT IN (...)`, `IS NULL`, `IS NOT NULL`,
  parentheses and `NOT` / `AND` / `OR` (in that precedence order). Fields are `from.id`, `to.id`,
  `from.label`, `to.label`, `from.props.<path>`, `to.props.<path>`, `edge.id`, `edge.type`,
  `edge.directed`, `edge.weight`, `edge.confidence`, `edge.modality`, `edge.ambiguity`, and
  `edge.props.<path>`. Property names retain their case. Numbers compare numerically; quoted strings
  support bytewise lexical ordering. Labels support equality, inequality and membership. Booleans
  support equality and membership. Missing properties and JSON null satisfy `IS NULL`; for legacy
  compatibility a missing property also satisfies `!=` / `<>`. Other comparisons with missing fields,
  including `NOT IN`, are false. This is a boolean graph filter, not SQL three-valued null logic.
  `edge.confidence` accepts a number or scale word (`>= possible` is `>= 0.5`); modality ordering uses
  its scale rank. Strings accept doubled quotes (`'O''Reilly'`) or backslash escapes. Keep the command
  on one line; spaces inside quoted strings are preserved.
- **Bound comparisons** use an explicit `@` on the right: `from.id != @join1.to.id` or
  `edge.props.score >= @join1.edge.props.score`. Both operands must be bound scalar fields;
  unknown joins are parse errors. Numbers, strings and booleans retain their JSON types, with no
  string/number coercion; different types compare unequal and have no ordering. Booleans allow
  only equality/inequality. Missing/null operands make the comparison false, including `!=`.
  Existing bare RHS text remains a literal: `from.id != join1.to.id` does **not** compare fields.
- **JOIN** is an inner join from a bound endpoint, with one output row per matching adjacent edge.
  Its source is `(from)`, `(to)`, `(join1.from)`, `(join1.to)`, etc. Joins are numbered by their
  occurrence, starting at 1; `join1.edge.weight` and `join1.to.props.city` address joined fields in
  WHERE / GROUP BY. A later join can start at an earlier join's endpoint. Both arrows work.
  JOIN patterns must follow their dependencies; other clauses can appear in any order.
- **INCLUDE / EXCLUDE relationship patterns** are existence / nonexistence filters. They use the
  same bound endpoints and arrows as JOIN, stop at the first match, and do not multiply rows.
- **GROUP BY** streams all matching joined rows into at most 2,048 groups, with at most 1 MiB of
  encoded group keys. Keys must be scalars; absent values form a null group, and numbers, strings
  and booleans remain distinct. `RETURN groups` is implied and returns
  `{key:{"field":value,...},count,weight_sum,weight_min,weight_max,weight_avg}`. Weight aggregates
  refer to the base MATCH edge, once per joined row. Groups are sorted deterministically by their
  encoded typed keys; LIMIT applies **after** aggregation. Exceeding a work/group bound returns an
  error, never an incomplete aggregate.
- **RETURN** defaults to `edges`. `nodes` returns sorted unique endpoints of base edges; `paths`
  returns compact `{from,type,to,weight}` views; `count` returns only `matches=`. `rows` returns
  `{edge:<base edge>,join1:<joined edge>,...}`. With JOIN, `edges` / `paths` repeat the base edge per
  joined row, and `count` counts joined rows. LIMIT bounds matched rows for these modes.
- **Answer projection** uses the same bound fields as WHERE: `RETURN join1.from.id AS value`,
  or `RETURN to.id AS id,to.props.name AS name`. It returns `return=values` and a JSON array of
  objects keyed by the alias (the field name when omitted). Missing properties become JSON null.
  This hydrates selected endpoint properties and selects answer variables from any join.
- **Global DISTINCT** uses `RETURN DISTINCT <field> AS <alias>[,...]`. It deduplicates entire
  projected objects across the complete logical input, then sorts their encoded JSON keys and pages
  the results. State is bounded to 65,536 distinct objects and 8 MiB of encoded keys; overflow or
  insufficient BUDGET returns an error. Each distinct page recomputes this bounded set; it does not
  retain server-side state between requests. DISTINCT precedes LIMIT, so duplicates on later input
  pages cannot reappear as new answers.
- **Exact aggregates** use `RETURN COUNT(*) AS value`, `COUNT(field)`, `COUNT(DISTINCT field)`,
  `MIN(field)` and `MAX(field)`, with optional aliases and several aggregates separated by commas.
  They return `return=aggregate,matches=1` and one JSON object in the payload array. They consume
  **all** filtered joined rows before producing a result; LIMIT never truncates aggregate input.
  COUNT(field) skips missing/null values; COUNT(DISTINCT field) keeps JSON types distinct and shares
  the distinct entry/byte ceilings across all aggregates. MIN/MAX accept uniformly numeric or
  uniformly string values, skip missing/null fields, and reject mixed/composite/boolean values.
  Empty input produces COUNT 0 and MIN/MAX null. String ordering is bytewise; numbers are JSON
  float64 values. These operators do not implement RDF datatypes, numeric promotion or temporal
  comparison. Keep RDF term identity and typed extrema/join-back in the converter until its import
  contract defines them. These aggregate expressions cannot be mixed with ordinary fields or
  GROUP BY; the existing `RETURN groups` contract stays unchanged.
- **INCLUDE FIELDS / EXCLUDE FIELDS** project the JSON objects of `edges`, `paths` or `rows`.
  Paths follow the returned JSON: `to,props.name` for edges, `edge.to,join1.props.name` for rows.
  Exclusions apply after inclusions; absent paths are omitted. Projection never changes stored data.
- **Bounds and paging:** JOIN, relationship filters, GROUP BY and field projection currently require
  `HOPS 1`; plain queries retain bounded multihop traversal. A work unit charges an adjacency page
  seek, an examined adjacency row, a node hydration, or a matched single-hop row. Work is bounded
  across every nested join/filter. Multihop also caps its frontier at 4,096 states. Retained row JSON
  is capped at 8 MiB, node memoization at 64 records, query text at 64 KiB, associations at 8,
  selected/group/projected fields at 32, IN lists at 128 and expression nesting at 32.
  Pages shrink under memory pressure. At each multihop expansion, parallel edges to the same
  next node use one branch slot and the lowest-cost continuation wins. On the final hop, a
  known relationship type and destination ID allow a direct lookup in either direction.
  Ordinary single-hop queries, including relationship filters and projections, preserve cursors.
  JOIN and answer projection return `complete=true|false` plus `next_cursor`. Pass a nonterminal
  token back with CURSOR until `complete=true` / `next_cursor=*`; joined cursors preserve every
  nested adjacency position. One extra matching row distinguishes a full last page from a limit
  stop. Tokens are opaque, authenticated, capped at 24 KiB decoded and valid only for the same
  query and open database handle. LIMIT, BUDGET and CACHE may change between pages. Graph writes,
  reopen/reset or a changed query invalidate them; a detected write during execution returns an
  error. This is an invalidation guard, not a concurrent snapshot: use a quiescent graph for exact
  multi-request evaluation. GROUP BY / aggregate expressions and multihop do not accept cursors;
  aggregation fails explicitly when its full input cannot fit the work/state bounds.
- **SSD access and caching:** the executor streams adjacency trie prefixes and decodes one edge at
  a time. It does not materialize graph-wide property candidate sets. The existing `graph/idx/`
  property index remains maintained for compatibility. WHERE filters run on the anchored
  adjacency stream. Two bounded in-memory tables reuse complete small neighbourhoods and edge
  addresses across requests. They start empty on open, recheck current payloads and preserve
  query budgets and cursor order. They operate independently of the learned association cache.
  Repeated expensive INCLUDE/EXCLUDE checks can memoize a yes/no result in the
  existing hidden `\x07gc:q/` cache. A fixed 64-slot recent-history table gates admission: a first
  observation writes nothing, cheap checks stay uncached, and recurring expensive checks are
  sampled according to the existing class bias. Entries share graph-cache local/global ceilings,
  epoch invalidation, hit counters, aging and background pruning; negative results invalidate on
  graph writes too. `CACHE off`, `graph_cache_enabled=0`, `GRAPH_CACHE stats/prune` and
  `DEL graph_cache scope=queries` apply to these memos. No new storage format or eager cache table.

```text
GRAPH_QUERY MATCH (id='alice')-[:knows]->(*) JOIN (to)-[:works_at]->(*) WHERE join1.to.id != 'closed' AND (edge.weight > 0.5 OR to.props.role IN ('lead','owner')) RETURN rows INCLUDE FIELDS edge.to,join1.to LIMIT 32

GRAPH_QUERY MATCH (id='alice')-[:knows]->(*) INCLUDE (to)-[:works_at]->(id='acme') EXCLUDE (to)-[:blocked]->(id='alice') RETURN edges INCLUDE FIELDS to,props EXCLUDE FIELDS props.private

GRAPH_QUERY MATCH (id='alice')-[:knows]->(*) JOIN (to)-[:works_at]->(*) GROUP BY join1.to.id RETURN groups BUDGET 65536 LIMIT 16

GRAPH_QUERY MATCH (id='alice')-[:knows]->(*) JOIN (to)-[:works_at]->(*) WHERE from.id != @join1.to.id RETURN DISTINCT join1.to.id AS value LIMIT 32

GRAPH_QUERY MATCH (id='alice')-[:knows]->(*) JOIN (to)-[:works_at]->(*) RETURN COUNT(DISTINCT join1.to.id) AS value BUDGET 65536
```

```text
[cheetah_data/graphlang]> GRAPH_QUERY MATCH (id='alice')-[:follows]->(*) WHERE edge.weight >= 0.5 RETURN edges LIMIT 8
SUCCESS,return=edges,matches=1,next_cursor=*,payload=<base64>
# payload decodes to: [{"from":"alice","to":"bob","type":"follows","weight":0.9,"props":{"since":2020},…}]

[cheetah_data/graphlang]> GRAPH_QUERY MATCH (id='alice')-[:*]->(*) RETURN nodes LIMIT 8
SUCCESS,return=nodes,matches=3,next_cursor=*,payload=<base64>
# payload decodes to: ["alice","bob","carol"]

[cheetah_data/graphlang]> GRAPH_QUERY MATCH (id='alice')-[:*]->(id='carol') HOPS 1..2 BRANCH_LIMIT 32 COST_LIMIT 5 RETURN paths LIMIT 8
SUCCESS,return=paths,matches=2,next_cursor=*,payload=<base64>
# payload decodes to: [{"from":"alice","type":"follows","to":"carol","weight":0.4},{"from":"bob","type":"likes","to":"carol","weight":0.7}]
```

### Associative recall — `GRAPH_RECALL`, `GRAPH_SIMILAR`

`GRAPH_QUERY` answers a question you already know how to ask. `GRAPH_RECALL` answers the one you
don't: give it the terms a conversation is touching and it spreads activation from all of them at
once, returning everything they co-activate — ranked, with the evidence for each item — so the model
can choose what to open next.

```text
GRAPH_RECALL seeds=<term>[,<term>…]     # free text or node ids; base64:<list> when a term has spaces
  [precision=<0..1|word>]   # cut-off, default 0.25; accepts scale words (`probable` = 0.75)
  [hops=<n>]                # default 3, max 6
  [min_sources=<n>]         # 2 = only what several seeds reach: the convergence view
  [direction=out|in|both]   # default both — association is not directional
  [type=<t>[,…]]            # restrict the relations that carry activation
  [decay=<0..1>]            # base activation kept per hop, default 0.55; feedback adapts it
  [expand=exact|lexical|learned|synonyms|all]   # how seeds resolve, default all
  [phrases=0|1]             # 1 = the seeds are the consecutive words of one text, default 0
  [synonym_types=<t>[,…]|-] # default synonym,alias,same_as,aka,abbreviation,acronym
  [references=0|1]           # hydrate complete sentence evidence, default 0
  [reference_limit=<n>]      # global sentence cap for this recall, default 32, max 256
  [limit=<n>] [branch_limit=<n>] [budget=<n>] [include_seeds=0|1] [seed_limit=<n>]

GRAPH_RECALL_ASYNC <the same arguments> # returns job=graph_recall_<n>
GRAPH_RECALL_STATUS <job_id>            # or JOB status id=<job_id>
GRAPH_RECALL_FETCH <job_id>             # or JOB fetch id=<job_id>
```

The synchronous call defaults to a 4 096-unit hydration budget so an interactive round trip stays
bounded. The async form validates before allocating an id, then defaults to the safe maximum of
262 144 and reports progress through that id. An explicit `budget=` is honored in both forms. Jobs
are process-local, and a successful fetch consumes the id.

Scoring, in one line each:

- **Activation** leaves a seed at its resolution score (1.0 for an exact id) and is multiplied at each
  ordinary edge by `base decay × cache factor × relation factor × weight × confidence`. The cache
  factor is 0.75–1.25 from that query shape's prior hit rate; a modeled relation is 0.5–1.5 from
  `graph_recall_decay`; missing evidence is neutral. Thus a `possible` edge still carries half of
  what a plain one does, and `precision` remains a belief threshold as much as a distance one. It
  gates seed resolution too: a free-text seed must overlap a node's words by at least `precision`.
  Declared synonym types keep their fixed synonym decay.
- **Hubs** pass on less. A node reached along the way that has more than 8 links forwards its
  activation multiplied by `sqrt(8 / links)`: being connected to something everything is connected to
  says little about either end. A seed is never damped, whatever its degree — asking about a hub is a
  legitimate question — so at `hops=1` a score is exactly seed × decay × edge.
- **Free-text seeds** may be whole sentences. A node's score is the rarity-weighted share of its own
  words the text covers; words of the text the node does not have count for a tenth, because a
  sentence names several things and the node that matches one of them well should not pay for the rest.
- **Learned words** count for their `strength`: a node that says `river` answers the seed `fiume` with
  the score `river` would give, times how much the two words mean the same. If some node says `fiume`
  too, that strength counts to the fourth power.
- **Convergence** combines the seeds in noisy-OR (`1 − Π(1 − aᵢ)`): a node two seeds each reach at
  0.55 scores **0.7975**, above either of their own direct neighbours. `bridge=true` marks it.
- **Several routes** from one seed to the same node confirm it: past one hop, the score adds a quarter
  of what the other routes bring. `sources[].activation` stays that of the best route.
- **`distance`** is conceptual depth: crossing a synonym edge costs a hop but no distance, because an
  alias is not a different subject. The per-source `hops` still counts the real steps.
- **`novelty` = score × distance/(distance+1) × sources/seeds** — high for a far node that several
  seeds reach, ~0 for the obvious neighbour of one seed. Sort by it to read the surprises first.

```text
[cheetah_data/default]> GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 limit=8
SUCCESS,command=GRAPH_RECALL,seeds=2,resolved=2,visited=8,expanded=5,hydrated=11,references=0,count=6,bridges=3,truncated=0,precision=0.100,decay=0.55,cache_decay=1,decay_relations=0,decay_profile=-,payload=<base64>
# payload decodes to {"seeds":[…],"associations":[
#   {"id":"city:berlin","score":0.7975,"novelty":0.39875,"distance":1,"source_count":2,"bridge":true,
#    "sources":[{"seed":"cat:luna","activation":0.55,"hops":1},{"seed":"person:marco","activation":0.55,"hops":1}],
#    "via":[{"from":"cat:luna","type":"lives_in","to":"city:berlin","weight":1,"confidence":1,"modality":"certain"}]},
#   {"id":"country:germany","score":0.513494,"novelty":0.342329,"distance":2,"source_count":2,"bridge":true,…},
#   {"id":"breed:siamese","score":0.55,"novelty":0.1375,"distance":1,"source_count":1,…}, …]}

[cheetah_data/default]> GRAPH_RECALL seeds=cat:luna,person:marco hops=3 precision=0.05 min_sources=2
SUCCESS,command=GRAPH_RECALL,seeds=2,resolved=2,visited=8,expanded=8,hydrated=14,references=0,count=5,bridges=5,truncated=0,precision=0.050,decay=0.55,cache_decay=1,decay_relations=0,decay_profile=-,payload=<base64>
# only what more than one seed reaches — the "what do these two have to do with each other?" question
```

References keep recall grounded in complete language instead of returning only token matches. Store
them directly on a node (base64 is mandatory because sentences contain spaces), or attach an
episodic payload key to an edge as `props.src`; recall can return both in one bounded payload:

```text
[cheetah_data/default]> GRAPH_NODE_SET id=module:parser labels=module references=<base64 of [{"id":"parser-contract","text":"The parser rejects non-finite values before applying configuration.","source":"design-contract","ordinal":1}]>
SUCCESS,node_set,id=module:parser
[cheetah_data/default]> GRAPH_RECALL seeds=task:validation hops=1 references=1 reference_limit=8
SUCCESS,command=GRAPH_RECALL,…,references=2,…,payload=<base64>
# the module:parser association may contain the stored design-contract sentence plus the verbatim
# episode named by the evidence edge's props.src. Reference text also feeds the derived term index,
# so free-text seeds can resolve through whole remembered sentences.
```

A seed does not have to be an id. Free text resolves through the lexical index (`berlin` →
`city:berlin`) and then through declared synonym edges. Overlap is IDF-weighted: a rare token pulls
harder than a generic one even when the generic token's candidate scan reaches its cap. When an exact
token has no candidates, bounded trigram lookup proposes vocabulary words and an edit-distance gate
rejects unrelated ones. Every match says which route it took (`lexical`, `fuzzy`, or `synonym`):

```text
[cheetah_data/default]> GRAPH_RECALL seeds=berlin hops=1 precision=0.1
SUCCESS,command=GRAPH_RECALL,seeds=1,resolved=2,visited=5,expanded=2,hydrated=5,references=0,count=3,…,payload=<base64>
# "seeds":[{"term":"berlin","matches":[{"id":"city:berlin","score":0.495,"match":"lexical"},
#                                      {"id":"city:berlino","score":0.47025,"match":"synonym"}]}]

[cheetah_data/default]> GRAPH_RECALL seeds=berln hops=1
SUCCESS,command=GRAPH_RECALL,…,payload=<base64>
# "matches":[{"id":"city:berlin","score":…,"match":"fuzzy"}]
```

`GRAPH_SIMILAR` is the other half: not "what is connected to X" but "what else behaves like X",
scored on shared neighbours (`context`) and shared id words (`lexical`), with the shared contexts
listed as evidence. A shared neighbour counts more the fewer nodes it has around it, and half as much
when the two reach it through different relations: being *born in* Italy and being *located in* Italy
are different contexts. Additional shared relationship types in the same direction strengthen
a match. The context score still requires a shared neighbour. Use `direction=out` for nodes that
point to a common target, `direction=in` for nodes with a common source, or `direction=both`
(the default) to compare both sides.

```text
# cat:luna and cat:mia are both siamese and both live in Berlin; no edge joins them
[cheetah_data/default]> GRAPH_SIMILAR id=cat:luna limit=8
SUCCESS,command=GRAPH_SIMILAR,id=cat:luna,count=1,truncated=0,payload=<base64>
# payload decodes to: [{"id":"cat:mia","score":1,"context":1,"lexical":0.293896,
#                       "shared_count":2,"shared":["breed:siamese","city:berlin"]}]
# context=1: identical neighbourhoods. lexical=0.294: `cat` out of {cat,luna,mia}, weighted by rarity
```

`GRAPH_SUGGEST` goes one step further and answers "what is probably true of X that nobody wrote". The
nodes most similar to X (32 by default, `peers=`) vote with their own links, and every link they have
and X lacks comes back as a proposal:

```text
[cheetah_data/default]> GRAPH_SUGGEST id=cat:luna type=owned_by
SUCCESS,command=GRAPH_SUGGEST,id=cat:luna,count=1,peers=1,truncated=0,payload=<base64>
# payload decodes to: [{"type":"owned_by","direction":"out","id":"person:anna","score":0.777778,
#                       "support":1,"peers":["cat:mia"]}]
```

`score` combines similarity, weight and confidence of every supporter; `support` counts them and `peers`
names the strongest five. `existing` says how many links of that relation X already has, which for a
relation with one value (a birthplace) means the proposal contradicts a known fact. `type=` and
`direction=` (default `out`) choose what is proposed, not who counts as similar. A proposal is a guess:
to keep one, write it with `GRAPH_EDGE_SET … confidence=`.

Free-text seeds need the lexical index, which is maintained automatically on node writes. Candidate
rows from revisions before frequency metadata remain exact-searchable and report `weighted=0`; a
rebuild adds their counts and typo vocabulary, publishing `weighted=1` only after the last page.
Databases written with `CHEETAH_GRAPH_TERM_INDEX=0` likewise need a rebuild. It is resumable, so a
large graph is walked in bounded slices:

```text
[cheetah_data/default]> GRAPH_TERM_INDEX action=stats
SUCCESS,command=GRAPH_TERM_INDEX,action=stats,enabled=1,entries=12,weighted=1,nodes=6,tokens=8,trigrams=31
[cheetah_data/default]> GRAPH_TERM_INDEX action=rebuild limit=4096
SUCCESS,command=GRAPH_TERM_INDEX,action=rebuild,nodes=6,terms=12,next_cursor=*
# next_cursor != * means there is more: pass it back as cursor=<token>
```

#### Learned words: synonyms and translations

The lexical index compares letters, so `fiume` never finds a node that says `river`. `GRAPH_WORDS`
teaches the missing link. A *concept* is a group of words that mean one thing, in any language:

```text
[cheetah_data/default]> GRAPH_NODE_SET id=river:elva
SUCCESS,node_set,id=river:elva
[cheetah_data/default]> GRAPH_WORDS learn concept=river-n words=river,fiume,río
SUCCESS,requested=1,applied=1,words=3,failed=0
[cheetah_data/default]> GRAPH_RECALL seeds=fiume hops=1 include_seeds=1
# payload seeds: [{"term":"fiume","matches":[{"id":"river:elva","score":0.495,"match":"learned","word":"river"}]}]
```

Many concepts travel in one call, with a weight where one sense is more common than another:

```text
GRAPH_WORDS learn items=<base64 of [{"concept":"02084071-n","words":["dog",{"word":"cane","weight":2}]}]>
```

- **How much two words mean the same** is their `strength`: the square root of the cosine between their
  concepts. Words that share every sense get 1; `bank` and `shore` get less, because `bank` has other
  senses. So teach a word's other senses too, even if no node uses them. A match reports `strength` when it
  is below 1 (a repaired misspelling has one as well).
- **Phrases** of up to four words are one word here, and win over their parts: with `guinea pig` learned, it
  does not look for pigs. A client that splits its text into one seed per word passes `phrases=1`.
- **A lesson only adds**, and repeating it changes nothing. `mode=add` instead sums the weights, for a client
  that learns from observations. `DEL graph_words` forgets a word, a concept or everything.
- **Senses you leave out** still matter. `{"word":"bank","other":3}` as an item says that the senses not
  taught weigh 3 together, so `bank` stays a weak association without teaching them.
- **Texts can be compared** with the same words. Each word looks for itself or its best stand-in in the
  other text: `covers` is how much of the first text the second one repeats, `covered` the reverse, `score`
  their mean. `{"word":"the","importance":0.15}` makes a grammatical word count little. Word order and
  negation are not seen: "the dog bites the man" and "the man bites the dog" score 1.

  ```text
  GRAPH_WORDS compare text="the river" with=<base64 of ["il fiume","the bank"]>
  ```
- **Nothing is inferred.** Plurals and conjugations are separate words until they are taught. The words
  survive a term-index rebuild and travel with `DB_EXPORT`.

Both commands are bounded by `branch_limit` (neighbours read per node and direction) and `budget`
(edges hydrated in total). Hitting either ends the walk and reports `truncated=1` — a partial answer
that says so, never a stall. Recall follows the strongest activations first, so what a small budget
leaves out is the weak end of the answer, and a node reached by several seeds is read and charged
once. Exact ids and synonym edges keep working without the index; only
free-text matching depends on it.

Graph statistics can also stream through the reducer language: `PAIR_REDUCE degree|triangle|pagerank_seed <adj-hex-prefix>`
runs directly over the `adj/out`/`adj/in` namespaces without hydrating edges. For the authoritative
argument grammar of every command above, the source of truth is the `handleGraph*` dispatch in
[`src/graph.go`](src/graph.go) (routed from `ExecuteCommand` in [`src/database.go`](src/database.go)) — this section
documents that behavior, not a separate spec. A runnable, end-to-end example of the whole language
(ingest → concurrent stress → exact graph validation → held-out sentence recall over TCP) lives in
[`demo/graph-web_nlg/`](demo/graph-web_nlg/README.md). For worked examples of turning natural-language
sentences into these commands (and back into answers), see
[Sentences → Graph → Answers](#sentences--graph--answers-llm-recipes).

## Sentences → Graph → Answers (LLM Recipes)

The graph language is meant to be driven by a model, in two directions:

- **Writing** — a *statement* becomes nodes and edges (`GRAPH_NODE_SET` / `GRAPH_EDGE_SET`).
- **Reading** — a *question or wish* becomes an **intent** plus a query plan
  (`GRAPH_NODE_GET` / `GRAPH_NEIGHBORS` / `GRAPH_NEIGHBOR_TYPES` / `GRAPH_QUERY`).

Every transcript below was captured from a fresh database; long `payload=` blobs are abbreviated and
shown decoded on the following comment line.

### The mapping contract

| Sentence part | Graph object | Rationale |
| --- | --- | --- |
| Entity — "my cat", "Acme" | node, id `type:slug` | ids are opaque bytes; a `type:` prefix keeps namespaces scannable |
| Kind / class — "is a cat", "a person" | `labels=animal,cat` | labels filter (`label='person'`), they never carry values |
| Attribute you will never query on its own — "named Luna", "female" | `props={...}` on the node | cheap to read back with the node, no extra hop |
| Attribute you *will* query or join — "siamese", "cute", "gluten-free" | its own node + a typed edge | reachable from both ends: "which of my pets are sweet?" starts at `trait:sweet` |
| Relation — "owns", "works at", "reports to" | edge `type=` (snake_case verb) | edge types are the traversal alphabet; keep them few and stable |
| Hedge — "may be", "I think", "probably" | `confidence=possible` (a number or a word) | keeps the edge *type* stable, so one query shape finds certain and uncertain facts |
| Disjunction — "either A or B, I forget" | `GRAPH_AMBIGUITY_SET … group=<g> options=A,B` | see [uncertainty and ambiguity](#uncertainty-and-ambiguity); a group stores the alternatives and their probability shares |
| Time / provenance — "since 2019", "she told me" | edge `props` (`since`, `source`) | indexed for `WHERE edge.props.<k> = <v>` equality |
| Wish / question — "I would like…" | `intent:` node + `wants` / `about` edges | the question itself becomes a fact you can answer, revisit, and close |

Rule of thumb: **if a later question could start from it, it is a node.** Everything else is a prop.

### Writing a sentence

> *"My cat is a female siamese, very cute and sweet. But she may be sterile."*

```text
[cheetah_data/default]> GRAPH_NODE_SET id=person:owner labels=person props={"role":"speaker"}
SUCCESS,node_set,id=person:owner
[cheetah_data/default]> GRAPH_NODE_SET id=cat:luna labels=animal,cat props={"name":"Luna","sex":"female"}
SUCCESS,node_set,id=cat:luna
[cheetah_data/default]> GRAPH_NODE_SET id=breed:siamese labels=breed
SUCCESS,node_set,id=breed:siamese
[cheetah_data/default]> GRAPH_NODE_SET id=trait:cute labels=trait
SUCCESS,node_set,id=trait:cute
[cheetah_data/default]> GRAPH_NODE_SET id=trait:sweet labels=trait
SUCCESS,node_set,id=trait:sweet
[cheetah_data/default]> GRAPH_NODE_SET id=condition:sterile labels=condition,fertility
SUCCESS,node_set,id=condition:sterile
[cheetah_data/default]> GRAPH_EDGE_SET from=person:owner to=cat:luna type=owns weight=1.0
SUCCESS,edge_set,id=MXxwZXJzb246b3duZXJ8b3duc3xjYXQ6bHVuYQ
[cheetah_data/default]> GRAPH_EDGE_SET from=cat:luna to=breed:siamese type=has_breed weight=1.0 props={"source":"owner_statement"}
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfYnJlZWR8YnJlZWQ6c2lhbWVzZQ
[cheetah_data/default]> GRAPH_EDGE_SET from=cat:luna to=trait:cute type=has_trait weight=0.9 props={"intensity":"very"}
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfdHJhaXR8dHJhaXQ6Y3V0ZQ
[cheetah_data/default]> GRAPH_EDGE_SET from=cat:luna to=trait:sweet type=has_trait weight=0.9
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfdHJhaXR8dHJhaXQ6c3dlZXQ
[cheetah_data/default]> GRAPH_EDGE_SET from=cat:luna to=condition:sterile type=has_condition confidence=possible props={"src":"1"}
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfY29uZGl0aW9ufGNvbmRpdGlvbjpzdGVyaWxl
```

Read it back — the node carries the descriptive facts, the relation histogram carries the shape:

```text
[cheetah_data/default]> GRAPH_NODE_GET id=cat:luna
SUCCESS,id=cat:luna,payload=<base64>
# decodes to: {"id":"cat:luna","labels":["animal","cat"],"props":{"name":"Luna","sex":"female"},"created_at":…,"updated_at":…}

[cheetah_data/default]> GRAPH_NEIGHBOR_TYPES id=cat:luna direction=out limit=16 weighted=1
SUCCESS,count=3,next_cursor=*,payload=<base64>
# decodes to: [{"type":"has_trait","count":2,"weighted":1.8},{"type":"has_breed","count":1,"weighted":1},{"type":"has_condition","count":1,"weighted":0.4}]
```

Why it is modeled this way:

- **"may be sterile" is not a new edge type.** It is `has_condition` with `confidence=possible`. A
  hedge-specific type (`may_have_condition`) would force every later query to know the whole family of
  names; a declared confidence keeps one query shape and lets `WHERE edge.modality >= 'probable'`
  separate what is assertable from what is not.
- **Traits and breeds are nodes, not props**, so the reverse question ("which of my animals are
  sweet?") is a prefix scan from `trait:sweet` instead of a full scan of every node's props.
- **The speaker is a node too** (`person:owner`), so possessives ("my cat") resolve to an edge rather
  than being lost.
- **`GRAPH_NODE_SET` upserts**: re-asserting the same sentence later keeps `created_at`, and omitting
  `labels=`/`props=` preserves the stored ones instead of blanking them.

### Reading a sentence

> *"I would like to have a litter for my cat."*

**Step 1 — record the intent.** A wish is a fact about the speaker; storing it makes the answer
revisitable and lets a later turn ask "what was I trying to do?".

```text
[cheetah_data/default]> GRAPH_NODE_SET id=intent:breed_litter labels=intent props={"goal":"litter","status":"open"}
SUCCESS,node_set,id=intent:breed_litter
[cheetah_data/default]> GRAPH_EDGE_SET from=person:owner to=intent:breed_litter type=wants weight=0.8
SUCCESS,edge_set,id=MXxwZXJzb246b3duZXJ8d2FudHN8aW50ZW50OmJyZWVkX2xpdHRlcg
[cheetah_data/default]> GRAPH_EDGE_SET from=intent:breed_litter to=cat:luna type=about weight=1.0
SUCCESS,edge_set,id=MXxpbnRlbnQ6YnJlZWRfbGl0dGVyfGFib3V0fGNhdDpsdW5h
```

**Step 2 — resolve the anchor.** "my cat" → the `owns` edge out of `person:owner`, i.e. `cat:luna`.
Every retrieval starts from an ID-anchored node.

**Step 3 — ask what is known, cheaply first.** `GRAPH_NEIGHBOR_TYPES` (above) is a histogram, not a
hydration: it tells the model *that* a `has_condition` edge exists before paying to read it.

**Step 4 — test the blockers the intent implies.** "Litter" needs a fertile female, so query
fertility, filtering out facts too weak to act on:

```text
[cheetah_data/default]> GRAPH_QUERY MATCH (id='cat:luna')-[:has_condition]->(*) WHERE edge.weight >= 0.3 RETURN edges LIMIT 8
SUCCESS,return=edges,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"id":"MXxjYXQ6bHVuYXxoYXNfY29uZGl0aW9ufGNvbmRpdGlvbjpzdGVyaWxl","from":"cat:luna","to":"condition:sterile","type":"has_condition","directed":true,"weight":0.4,"props":{"modality":"possible","verified":false},…}]

[cheetah_data/default]> GRAPH_QUERY MATCH (id='cat:luna')-[:has_condition]->(*) WHERE edge.props.verified = false RETURN paths LIMIT 8
SUCCESS,return=paths,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"cat:luna","type":"has_condition","to":"condition:sterile","weight":0.4}]

[cheetah_data/default]> GRAPH_NEIGHBORS id=cat:luna direction=in type=owns limit=8
SUCCESS,count=1,next_cursor=*,payload=<base64>
# decodes to: [{"id":"MXxwZXJzb246b3duZXJ8b3duc3xjYXQ6bHVuYQ","from":"person:owner","to":"cat:luna","type":"owns",…}]
```

**Step 5 — answer from rows, then write back the conclusion.** Every clause of the reply is backed by
a returned row: *Luna is a female siamese (node props + `has_breed`), so a litter is biologically on
the table; the one blocker on record is a **possible, unverified** sterility (confidence 0.4), so the
next step is a vet fertility check.* That conclusion belongs in the graph:

```text
[cheetah_data/default]> GRAPH_NODE_SET id=action:vet_fertility_check labels=action props={"priority":"high"}
SUCCESS,node_set,id=action:vet_fertility_check
[cheetah_data/default]> GRAPH_EDGE_SET from=intent:breed_litter to=condition:sterile type=blocked_by weight=0.4
SUCCESS,edge_set,id=MXxpbnRlbnQ6YnJlZWRfbGl0dGVyfGJsb2NrZWRfYnl8Y29uZGl0aW9uOnN0ZXJpbGU
[cheetah_data/default]> GRAPH_EDGE_SET from=intent:breed_litter to=action:vet_fertility_check type=requires weight=0.9
SUCCESS,edge_set,id=MXxpbnRlbnQ6YnJlZWRfbGl0dGVyfHJlcXVpcmVzfGFjdGlvbjp2ZXRfZmVydGlsaXR5X2NoZWNr
[cheetah_data/default]> GRAPH_QUERY MATCH (id='intent:breed_litter')-[:*]->(*) RETURN paths LIMIT 8
SUCCESS,return=paths,matches=3,next_cursor=*,payload=<base64>
# decodes to: [{"from":"intent:breed_litter","type":"about","to":"cat:luna","weight":1},
#              {"from":"intent:breed_litter","type":"blocked_by","to":"condition:sterile","weight":0.4},
#              {"from":"intent:breed_litter","type":"requires","to":"action:vet_fertility_check","weight":0.9}]
```

The intent node is now a small plan: what it is about, what blocks it, what would unblock it. When the
vet answers, flip `verified` on the `has_condition` edge (upsert) and set the intent's `status`.

### Two more pairs

> **Write:** *"Marco joined Acme's Berlin office in 2019 and reports to Elena; Elena reports to Dana."*

```text
[cheetah_data/default]> GRAPH_NODE_SET id=person:marco labels=person props={"name":"Marco"}
SUCCESS,node_set,id=person:marco
[cheetah_data/default]> GRAPH_NODE_SET id=person:elena labels=person props={"name":"Elena"}
SUCCESS,node_set,id=person:elena
[cheetah_data/default]> GRAPH_NODE_SET id=person:dana labels=person props={"name":"Dana","title":"cfo"}
SUCCESS,node_set,id=person:dana
[cheetah_data/default]> GRAPH_NODE_SET id=org:acme labels=org
SUCCESS,node_set,id=org:acme
[cheetah_data/default]> GRAPH_NODE_SET id=city:berlin labels=city,place
SUCCESS,node_set,id=city:berlin
[cheetah_data/default]> GRAPH_EDGE_SET from=person:marco to=org:acme type=works_at weight=1.0 props={"since":2019,"office":"berlin"}
SUCCESS,edge_set,id=MXxwZXJzb246bWFyY298d29ya3NfYXR8b3JnOmFjbWU
[cheetah_data/default]> GRAPH_EDGE_SET from=person:marco to=person:elena type=reports_to weight=1.0
SUCCESS,edge_set,id=MXxwZXJzb246bWFyY298cmVwb3J0c190b3xwZXJzb246ZWxlbmE
[cheetah_data/default]> GRAPH_EDGE_SET from=person:elena to=person:dana type=reports_to weight=1.0
SUCCESS,edge_set,id=MXxwZXJzb246ZWxlbmF8cmVwb3J0c190b3xwZXJzb246ZGFuYQ
[cheetah_data/default]> GRAPH_EDGE_SET from=org:acme to=city:berlin type=located_in weight=1.0
SUCCESS,edge_set,id=MXxvcmc6YWNtZXxsb2NhdGVkX2lufGNpdHk6YmVybGlu
```

> **Read:** *"Who ends up approving Marco's expense report?"* → intent = walk the reporting chain
> upward, so the shape is multi-hop over one edge type:

```text
[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:reports_to]->(*) HOPS 1..3 RETURN paths LIMIT 16
SUCCESS,return=paths,matches=2,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","type":"reports_to","to":"person:elena","weight":1},
#              {"from":"person:elena","type":"reports_to","to":"person:dana","weight":1}]
```

> **Read:** *"Who works in the Berlin office?"* → the fact lives on the edge, so filter on edge props
> (served by the `graph/idx/` secondary index), or turn the question around and scan in-edges:

```text
[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:works_at]->(*) WHERE edge.props.office = 'berlin' RETURN edges LIMIT 8
SUCCESS,return=edges,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","to":"org:acme","type":"works_at","weight":1,"props":{"office":"berlin","since":2019},…}]

[cheetah_data/default]> GRAPH_NEIGHBORS id=org:acme direction=in type=works_at limit=8
SUCCESS,count=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","to":"org:acme","type":"works_at","weight":1,"props":{"office":"berlin","since":2019},…}]
```

> "How is Marco connected at all?" is the open-ended version — wildcard type, bounded fan-out:

```text
[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:*]->(*) HOPS 1..2 BRANCH_LIMIT 8 COST_LIMIT 5 RETURN paths LIMIT 16
SUCCESS,return=paths,matches=4,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","type":"reports_to","to":"person:elena","weight":1},
#              {"from":"person:marco","type":"works_at","to":"org:acme","weight":1},
#              {"from":"org:acme","type":"located_in","to":"city:berlin","weight":1},
#              {"from":"person:elena","type":"reports_to","to":"person:dana","weight":1}]
```

> **Write:** *"My friend Sara Q. moved to Lisbon in 2025 and is strictly gluten-free — she's celiac."*
> Props containing spaces must be base64-encoded JSON (see the failure modes below):

```text
[cheetah_data/default]> GRAPH_NODE_SET id=person:sara labels=friend,person props=eyJuYW1lIjoiU2FyYSBRIiwibm90ZSI6Im1ldCBpbiAyMDE5In0=
SUCCESS,node_set,id=person:sara
[cheetah_data/default]> GRAPH_NODE_SET id=city:lisbon labels=city,place
SUCCESS,node_set,id=city:lisbon
[cheetah_data/default]> GRAPH_NODE_SET id=diet:gluten_free labels=constraint,diet
SUCCESS,node_set,id=diet:gluten_free
[cheetah_data/default]> GRAPH_EDGE_SET from=person:sara to=city:lisbon type=lives_in weight=1.0 props={"since":2025}
SUCCESS,edge_set,id=MXxwZXJzb246c2FyYXxsaXZlc19pbnxjaXR5Omxpc2Jvbg
[cheetah_data/default]> GRAPH_EDGE_SET from=person:sara to=diet:gluten_free type=follows_diet weight=1.0 props=eyJzdHJpY3QiOnRydWUsInJlYXNvbiI6ImNlbGlhYyBkaXNlYXNlIn0=
SUCCESS,edge_set,id=MXxwZXJzb246c2FyYXxmb2xsb3dzX2RpZXR8ZGlldDpnbHV0ZW5fZnJlZQ
```

> **Read:** *"Where should we have dinner when I visit Sara?"* → intent = collect the constraints that
> bind a plan (place + diet) in one wildcard hop, then check strictness and who else shares it:

```text
[cheetah_data/default]> GRAPH_NODE_SET id=intent:plan_dinner labels=intent props={"with":"person:sara","status":"open"}
SUCCESS,node_set,id=intent:plan_dinner
[cheetah_data/default]> GRAPH_EDGE_SET from=intent:plan_dinner to=person:sara type=about weight=1.0
SUCCESS,edge_set,id=MXxpbnRlbnQ6cGxhbl9kaW5uZXJ8YWJvdXR8cGVyc29uOnNhcmE
[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:sara')-[:*]->(*) RETURN paths LIMIT 8
SUCCESS,return=paths,matches=2,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:sara","type":"follows_diet","to":"diet:gluten_free","weight":1},
#              {"from":"person:sara","type":"lives_in","to":"city:lisbon","weight":1}]

[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:sara')-[:follows_diet]->(*) WHERE edge.props.strict = true RETURN edges LIMIT 4
SUCCESS,return=edges,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:sara","to":"diet:gluten_free","type":"follows_diet","weight":1,"props":{"reason":"celiac disease","strict":true},…}]

[cheetah_data/default]> GRAPH_NEIGHBORS id=diet:gluten_free direction=in type=follows_diet limit=8
SUCCESS,count=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:sara","to":"diet:gluten_free","type":"follows_diet","weight":1,"props":{"reason":"celiac disease","strict":true},…}]
```

Answer: *Lisbon, and it must be strictly gluten-free (celiac) — not a preference.*

### Uncertainty and ambiguity

Not everything you are told is certain, and not everything is unambiguous. The engine carries both
first-class on an edge, in **numbers and in words**:

| Field | Written as | Meaning |
| --- | --- | --- |
| `confidence=` | a number `0..1` **or** a scale word | how sure the fact is |
| `modality=` | a scale word | the same thing said in language |
| `ambiguity=` | a group id | this edge is one of several mutually exclusive readings |

`weight` stays what it was — traversal strength, and cost `1/weight` — so a belief no longer has to
borrow it. `props` still carry provenance (`src`, `source`, `as_of`).

The scale is ordered, and each word is an anchor on the 0–1 line:

| Word | Confidence | Accepted aliases |
| --- | --- | --- |
| `ruled_out` | 0.00 | `impossible`, `excluded`, `false`, `no` |
| `unlikely` | 0.25 | `improbable`, `doubtful`, `rare` |
| `possible` | 0.50 | `maybe`, `perhaps`, `uncertain`, `unverified` |
| `probable` | 0.75 | `likely`, `presumably`, `expected` |
| `certain` | 1.00 | `sure`, `asserted`, `definite`, `confirmed`, `verified`, `yes`, `true` |

Give either one and the server derives the other — a number is labelled with its nearest word, a word
is stored with its anchor value:

```text
[cheetah_data/default]> GRAPH_EDGE_SET from=cat:luna to=condition:sterile type=has_condition weight=1.0 confidence=possible props={"src":"1"}
SUCCESS,edge_set,id=MXxjYXQ6bHVuYXxoYXNfY29uZGl0aW9ufGNvbmRpdGlvbjpzdGVyaWxl
[cheetah_data/default]> GRAPH_EDGE_GET from=cat:luna to=condition:sterile type=has_condition
SUCCESS,id=…,payload=<base64>
# decodes to: {"from":"cat:luna","to":"condition:sterile","type":"has_condition","weight":1,
#              "confidence":0.5,"modality":"possible","props":{"src":"1"},…}

[cheetah_data/default]> GRAPH_EDGE_SET from=person:marco to=org:acme type=works_at confidence=0.8
SUCCESS,edge_set,id=MXxwZXJzb246bWFyY298d29ya3NfYXR8b3JnOmFjbWU
# stored as: "confidence":0.8,"modality":"probable"   ← 0.8 is nearest to the 0.75 anchor

[cheetah_data/default]> GRAPH_EDGE_SET from=person:marco to=person:elena type=reports_to modality=likely
SUCCESS,edge_set,id=MXxwZXJzb246bWFyY298cmVwb3J0c190b3xwZXJzb246ZWxlbmE
# stored as: "confidence":0.75,"modality":"probable"  ← the alias canonicalizes
```

Rules worth knowing:

- **Undeclared means certain.** An edge with no `confidence`/`modality` stores neither and reads as
  `certain` (1.0) in every predicate. Asserting without qualification is asserting.
- **A belief survives a partial upsert.** Unlike `weight` — which defaults back to `1.0` when
  omitted — `confidence`, `modality` and `ambiguity` are *preserved* when you do not mention them, so
  re-asserting an edge to change a prop cannot silently promote a hedge. Pass `confidence=-` to clear
  the belief on purpose.
- **A deliberate mismatch is allowed.** Give both and both are stored as given
  (`confidence=0.9 modality=possible`); give one and the other is derived.

### Ambiguity: enumerating the readings

> *"Marco likes either the color light blue or aquamarine, I don't remember."*

One command writes the whole alternative set, tags each edge with the group, and normalizes the
shares to sum to 1:

```text
[cheetah_data/default]> GRAPH_AMBIGUITY_SET from=person:marco type=likes group=fav_color options=color:light_blue,color:aquamarine
SUCCESS,ambiguity_set,group=fav_color,options=2,confidence_sum=1.0000

[cheetah_data/default]> GRAPH_AMBIGUITY_GET from=person:marco group=fav_color
SUCCESS,group=fav_color,count=2,confidence_sum=1.0000,top=color:aquamarine,top_modality=possible,payload=<base64>
# decodes to: [{"from":"person:marco","to":"color:aquamarine","type":"likes","confidence":0.5,"modality":"possible","ambiguity":"fav_color",…},
#              {"from":"person:marco","to":"color:light_blue","type":"likes","confidence":0.5,"modality":"possible","ambiguity":"fav_color",…}]
```

`options=` takes an optional share per alternative — a number or a scale word after `=`. Undeclared
alternatives are filled in two readings, chosen by what you did declare:

```text
# probability reading: declared shares are ≤ 1 and sum to ≤ 1, so the rest splits the leftover
[cheetah_data/default]> GRAPH_AMBIGUITY_SET from=person:sara type=lives_in group=where_sara options=city:lisbon=0.7,city:porto
SUCCESS,ambiguity_set,group=where_sara,options=2,confidence_sum=1.0000
[cheetah_data/default]> GRAPH_AMBIGUITY_GET from=person:sara group=where_sara
SUCCESS,group=where_sara,count=2,confidence_sum=1.0000,top=city:lisbon,top_modality=probable,payload=<base64>
# decodes to: [{"to":"city:lisbon","confidence":0.7,"modality":"probable",…},
#              {"to":"city:porto","confidence":0.3,"modality":"unlikely",…}]

# relative reading: a share above 1 (or a sum above 1) means "three to one"
#   options=city:lisbon=3,city:porto=1   → 0.75 / 0.25
```

Pass `normalize=0` to store the shares untouched (each must then be within 0–1).

Because the scale is ordered, the words are a filter — and so is the number, interchangeably:

```text
[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:likes]->(*) WHERE edge.modality >= 'probable' RETURN count
SUCCESS,return=count,matches=0,next_cursor=*
# → nothing here is worth asserting yet

[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:*]->(*) WHERE edge.ambiguity = 'fav_color' RETURN paths LIMIT 8
SUCCESS,return=paths,matches=2,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","type":"likes","to":"color:aquamarine","weight":1},
#              {"from":"person:marco","type":"likes","to":"color:light_blue","weight":1}]
```

When the answer arrives, resolve the group in one command — the winner becomes `certain`, the others
`ruled_out`, and the group dissolves:

```text
[cheetah_data/default]> GRAPH_AMBIGUITY_RESOLVE from=person:marco group=fav_color winner=color:aquamarine
SUCCESS,ambiguity_resolved,group=fav_color,winner=color:aquamarine,ruled_out=1,dropped=0

[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:likes]->(*) WHERE edge.modality >= 'probable' RETURN paths LIMIT 8
SUCCESS,return=paths,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","type":"likes","to":"color:aquamarine","weight":1}]

[cheetah_data/default]> GRAPH_QUERY MATCH (id='person:marco')-[:likes]->(*) WHERE edge.modality = 'ruled_out' RETURN paths LIMIT 8
SUCCESS,return=paths,matches=1,next_cursor=*,payload=<base64>
# decodes to: [{"from":"person:marco","type":"likes","to":"color:light_blue","weight":1}]

[cheetah_data/default]> GRAPH_AMBIGUITY_GET from=person:marco group=fav_color
ERROR,ambiguity_group_not_found,group=fav_color
```

The same query that returned nothing while the memory was ambiguous now returns exactly one answer,
and the discarded reading is still on record as *excluded* rather than forgotten — so *"weren't you
saying light blue?"* remains answerable. Use `drop=1` to delete the losers instead of ruling them
out.

The rest of the vocabulary still lives in `props`, because it is provenance rather than belief:

| The sentence says… | Encoding |
| --- | --- |
| plain assertion — "Marco works at Acme" | nothing to declare; the edge is `certain` |
| hedge — "may be", "I think", "probably" | `confidence=possible` / `confidence=probable` |
| disjunction — "either A or B" | `GRAPH_AMBIGUITY_SET … group=<g> options=A,B` |
| hearsay — "Elena told me Marco hates red" | `confidence=probable props={"source":"elena"}` |
| staleness — "as of 2024", "back then" | `props={"as_of":2024}`, re-asserted with a new confidence when confirmed |
| negation — "Marco doesn't like red" | an explicit `dislikes` edge — never a missing edge, which is indistinguishable from ignorance |
| retraction — "actually, not that" | `confidence=ruled_out`, or `GRAPH_EDGE_DEL` to forget entirely |

Where the query language stops, and what to do about it:

- **Boolean filtering and stored ambiguity have separate roles.** WHERE supports `OR`, `NOT` and
  parentheses (see [`graph_query_expr.go`](src/graph_query_expr.go)). An `edge.ambiguity` equality
  retrieves a stored set of alternatives and their probability shares; a boolean expression selects
  edges for the current query without storing or normalizing an ambiguity group.
- **Exclusivity is enforced at write time, not as an invariant.** `GRAPH_AMBIGUITY_SET` and
  `GRAPH_AMBIGUITY_RESOLVE` keep a group normalized, but a later plain `GRAPH_EDGE_SET` on one member
  can unbalance it — rewrite the group through `GRAPH_AMBIGUITY_SET` rather than editing members.
- **Groups are anchored.** `GRAPH_AMBIGUITY_GET`/`_RESOLVE` scan one node's adjacency, so a group
  spans the alternatives leaving (or entering) a single node. There is no global "all open groups"
  index; link them from a stable node if you need to enumerate them.
- **Confidence is stored rounded to six decimals** after normalization, so payloads stay readable.
- **No validity intervals.** `as_of`/`since` props are a convention; the engine does no temporal
  reasoning.
- **Absence never means false.** `ERROR,node_not_found` and `matches=0` mean *nothing is recorded* —
  a model must report that, not infer a negative.

### Choosing the retrieval command

| The sentence asks… | Use | Notes |
| --- | --- | --- |
| "What do you know about X?" | `GRAPH_NODE_GET` then `GRAPH_NEIGHBOR_TYPES` | histogram first, hydrate only the relation types that matter |
| "What is X's R?" (one hop, known relation) | `GRAPH_NEIGHBORS id=X type=R` | plain adjacency page, cursor-resumable |
| "Who R's X?" (reverse) | `GRAPH_NEIGHBORS id=X direction=in type=R`, or `MATCH (id='X')<-[:R]-(*)` | in-adjacency is its own index; keep X on the left and flip the arrow |
| "Is that certain?" | `… WHERE edge.weight >= 0.8` | `matches=0` means "nothing I'd assert", not "false" |
| "…but only the ones where <condition>" | `GRAPH_QUERY … WHERE …` | `edge.props.<k>` predicates filter an anchored adjacency stream; `edge.weight >= n` filters by weight |
| "Who is behind/above/downstream of X?" | `GRAPH_QUERY … HOPS 1..n RETURN paths` | bound with `BRANCH_LIMIT` + `COST_LIMIT`; `paths` is the compact form |
| "Is X connected to Y at all?" | `GRAPH_QUERY MATCH (id='X')-[:*]->(id='Y') HOPS 1..n RETURN count` | `count` checks matching edges without returning their payloads |
| "How much do you know about X?" | `GRAPH_DEGREE id=X direction=both weighted=1` | adjacency count and sum of verified edge weights |
| "What comes to mind around X, Y, Z?" (no known relation) | `GRAPH_RECALL seeds=X,Y,Z` | the associative path: free-text seeds allowed, every hit carries its evidence |
| "What do X and Y have to do with each other?" | `GRAPH_RECALL seeds=X,Y min_sources=2` | only what both reach; sort the result by `novelty` for the non-obvious ones |
| "What else is like X?" | `GRAPH_SIMILAR id=X` | same neighbours or same words — no edge between them required |
| "What is missing about X?" | `GRAPH_SUGGEST id=X` | facts of the nodes like X, scored; propose them, do not assert them |
| "What do you remember overall?" | `PAIR_SUMMARY x01676e3a` / `PAIR_SCAN x01676e3a <limit>` | `x01676e3a` is the hex form of the reserved node namespace `\x01gn:` |

Note on `RETURN nodes`: it returns the sorted unique ids of *all* endpoints of the matched edges,
which includes the anchor node itself — drop it client-side if you only want the far side.

Inventorying the stored nodes goes through the trie directly, since graph records are ordinary pair
keys — `\x01gn:` followed by the base64url-encoded node id:

```text
[cheetah_data/default]> PAIR_SCAN x01676e3a 4
SUCCESS,count=4,next_cursor=x01676e3a59326c306554707361584e69623234,items=01676e3a593239755a476c30615739754f6e4e305a584a70624755:6;01676e3a593246304f6d7831626d45:2;01676e3a59326c30655470695a584a73615734:44;01676e3a59326c306554707361584e69623234:60
# item 2: hex 01676e3a593246304f6d7831626d45 → "\x01gn:" + "Y2F0Omx1bmE" → node id "cat:luna", payload key 2

[cheetah_data/default]> PAIR_SUMMARY x01676e3a 1 8
SUCCESS,command=PAIR_SUMMARY,count=17,total_payload_bytes=2542,min_payload_bytes=120,max_payload_bytes=182,min_key=1,max_key=71,max_depth=35,self_terminal=0,branch_count=6,branches=59:6;63:5;61:2;64:2;5a:1;62:1
# count is the number of stored nodes; the *_payload_bytes totals shift by a few bytes between runs
# because every node record embeds RFC3339Nano timestamps of varying length
```

### Failure modes an extractor must not hit

```text
[cheetah_data/default]> GRAPH_NODE_SET id=cat sitter labels=person
SUCCESS,node_set,id=cat
# arguments are whitespace-split key=value tokens: "sitter" was dropped and a node named "cat" was created

[cheetah_data/default]> GRAPH_NODE_SET id=person:sara props={"name":"Sara Q"}
ERROR,invalid_props:unexpected end of JSON input
# the space inside the JSON ended the token; base64-encode props that contain spaces

[cheetah_data/default]> GRAPH_QUERY MATCH (*)-[:owns]->(id='cat:luna') RETURN edges LIMIT 8
ERROR,graph_query_parse_failed:left_node_must_be_anchored_by_id

[cheetah_data/default]> GRAPH_NODE_GET id=cat:pepper
ERROR,node_not_found
```

- **Ids, labels and edge types may not contain spaces.** They are parsed as whitespace-separated
  `key=value` tokens, so `id=cat sitter` silently truncates to `cat` — slugify (`cat:sitter`,
  `person:sara`) and keep the human form in `props` (base64) instead.
- **Any `props=` value containing a space must be base64-encoded JSON.** Inline JSON is only safe when
  it has no spaces at all (`{"since":2019,"office":"berlin"}` is fine).
- **The left node of `MATCH` must be ID-anchored** — `MATCH (*)-[:owns]->(id='cat:luna')` is rejected.
  Reverse questions ("who owns Luna?") keep the anchor on the left and flip the arrow instead:
  `MATCH (id='cat:luna')<-[:owns]-(*)`, or read the in-adjacency directly with
  `GRAPH_NEIGHBORS id=cat:luna direction=in type=owns`.
- **`ERROR,node_not_found` is an answer, not a failure.** A model must say "I have nothing on
  cat:pepper" rather than inventing an edge; never fabricate a node id to make a query succeed.
- **Responses are one line.** Decode `payload=` from base64 into JSON before reasoning over it, and
  page with `next_cursor` (`*` means exhausted) instead of raising `limit` without bound.

### Drop-in prompt skeleton

```text
You turn user statements into cheetah-db graph commands, and user questions into graph queries.
Emit only commands, one per line, no prose.

WRITING a statement:
  1. Node per entity: id = "<type>:<slug>", lowercase, no spaces (person:, cat:, org:, city:,
     trait:, condition:, diet:, action:, intent:).
  2. labels = the kinds it belongs to (comma-separated, no spaces).
  3. props = descriptive attributes as compact JSON, no spaces; base64-encode the JSON if any
     value contains a space.
  4. Edge per relation: type = snake_case verb (owns, works_at, reports_to, has_trait,
     has_condition, lives_in, follows_diet).
  5. confidence= is your certainty: omit it for a flat assertion, or pass a word
     (ruled_out|unlikely|possible|probable|certain) or a number 0..1 for anything hedged.
     Keep provenance in props: {"src":"<episode key>","source":"<who said it>"}.
  6. "either A or B": one GRAPH_AMBIGUITY_SET with every reading in options= (add =<share> when
     you lean one way). Never collapse a disjunction into one guess, never drop it for lack of
     certainty, and resolve it with GRAPH_AMBIGUITY_RESOLVE when the answer arrives.
  7. Negation is an explicit edge (dislikes, or props {"negated":true}) — a missing edge means
     "unknown", not "false". Hearsay carries props {"source":"<who>"} and a lower weight.
  8. Never invent a relation the sentence does not state. Re-assert known nodes freely: writes upsert.

READING a question or a wish:
  1. Create intent:<goal> and link it: <speaker> -[:wants]-> intent, intent -[:about]-> <subject>.
  2. Resolve the anchor node id from the sentence (possessives resolve through the speaker's edges).
  3. Cheapest sufficient probe first: GRAPH_NODE_GET / GRAPH_NEIGHBOR_TYPES / GRAPH_DEGREE.
  4. Then the targeted read: GRAPH_NEIGHBORS (one hop, direction=in for reverse) or
     GRAPH_QUERY (boolean predicates, HOPS 1..n; single-hop JOIN, INCLUDE/EXCLUDE, GROUP BY, field projection).
  5. Answer only from returned rows; report weight/modality as uncertainty in the wording.
  6. Write the conclusion back: intent -[:blocked_by]-> …, intent -[:requires]-> action:….
```

Intent *scoring* (ranking several candidate intents for one sentence) is a natural fit for the
`PREDICT_*` tables described above: store each candidate under a `PREDICT_SET key=<intent-prefix>`
and let `PREDICT_QUERY` merge the context windows instead of hard-coding a classifier.

For the system around these recipes — episodic/semantic/procedural memory tiers, the teach and recall
loops, a six-turn session where the assistant learns a fact mid-conversation, online intent routing
with `PREDICT_TRAIN`, consolidation and forgetting, and the adapter contract — see
[`studies/GRAPH_LLM.md`](studies/GRAPH_LLM.md).

## Streaming Helpers

- `PAIR_SCAN <prefix> [limit]` favors namespace exhaustiveness: `PAIR_SCAN ctx: 100` walks the first
  100 contexts alphabetically, while `PAIR_SCAN * 0` streams the entire trie.
- Client adapters typically alternate `PAIR_SCAN` with `READ` to hydrate payloads; keep a cache of
  `<value_size, table_id, entry_id>` tuples nearby when building custom adapters.

## Reducer Hooks

- `PAIR_REDUCE counts ctx:` aggregates follower counts directly inside Go and emits the packed
  payloads inline, allowing MKNS-style reducers or other statistical aggregators to run without SQL.
- Custom reducers can be registered in Go via the reducer registry (see `src/reducers.go`). Each reducer
  receives the pair-trie iterator and can emit any payload format; clients decode the base64 payload
  per reducer contract.

## Operational Notes

- Prefer `screen` or `tmux` for long-lived sessions. Launch commands with explicit timeouts (≤30 min
  unless otherwise justified) so stalled reducers cannot block future sessions.
- TCP keep-alives are configurable via `[server] keepalive_seconds` (or `CHEETAH_TCP_KEEPALIVE_SECONDS`).
  Increase this window for WAN clients so idle sockets survive long reducer sweeps; set to `0` to rely on OS defaults.
- `CHEETAH_HEADLESS=1` disables the interactive CLI while keeping the TCP listener up. When running in
  WSL or remote shells, pair it with `screen -dmS cheetahdb ...` and monitor `screen -ls` /
  `screen -wipe` before rebuilding.
- Rotate logs under `var/eval_logs/`—benchmark helpers emit files such as
  `cheetah_db_benchmark_<timestamp>.log` so you can diff throughput across cache sizes or reducer
  tweaks.

For the agent-facing operational map (file ownership, contracts, config/env reference, and known
gaps), see [`AGENTS.md`](AGENTS.md) in this directory.

## Tree Indexing & Algorithmic Logic

cheetah-db’s performance hinges on a deterministic, trie-backed index that treats every namespace or
key prefix as a path through fixed-size `PairTable` nodes. Each node has fixed-span children (one raw
byte per hop by default, optionally two when configured) plus independent terminal/child/jump flags,
so the same structure that indexes keys also highlights “hot” shared prefixes. The entry layout is
defined in [`src/types.go`](src/types.go) and the traversal logic lives in [`src/database.go`](src/database.go) and
[`src/pair_codec.go`](src/pair_codec.go):

- Every namespace (e.g., `ctx:BERLIN`) is stored as raw bytes. Walking those bytes selects a slot
  inside the root pair table and either follows a child table ID or marks the node as terminal with
  the absolute payload key. A single node can be both terminal and a parent, so `ctx:` and
  `ctx:BERLIN` can both carry values.
- `PAIR_SCAN` streams children in lexical order, so namespace enumeration only touches the branches
  that exist. A node spans `∑_{i=1..pair_index_bytes} 256^i` logical branches (256 when indexing a
  single byte, 256 + 65,536 when indexing two).
- **Adaptive node storage** (`adaptive_pair_index`, on by default) decouples that logical span from
  what a node actually costs. A sparse node is a sorted, binary-searched list of `[branchKey|entry]`
  records; a populated one becomes the classic direct-mapped array reached by
  `PairHeaderSize + branchIndex * PairEntrySize`. The list converts once it passes
  `pair_list_max_bytes` (4 KiB).
- **Shared node files** (`packed_pair_nodes`, on by default for new databases) hold many of those
  lists per file. Each node owns a 256-byte slot found by arithmetic from its id, moves to a 1 KiB and
  then a 4 KiB slot as it grows, and gets a file of its own only when it turns into an array — which
  at `pair_index_bytes = 1` never happens. One file per node used to exhaust the descriptor limit on
  graphs of ordinary size: at `pair_index_bytes = 2`, 80,000 edges went from 182,943 files and 775 MiB
  to 86 files and 110 MiB, and from about 500 to 7,500 edges written per second.
- Decoded nodes stay in memory within `CHEETAH_PAIR_NODE_CACHE_MB` (64 MiB per database), so a lookup
  whose path is cached touches neither files nor locks.
- The stride and both flags are pinned per database in `pairs/format.dat`. A database created with one
  file per node keeps working that way until `PAIR_PACK` moves its nodes into shared files. On a real
  graph at `pair_index_bytes = 2` that took 96,620 node files and 378 MiB to 8 files and 26 MiB in 17 s,
  with writes paused for 0.2 s. A server older than this format refuses to open such a database rather than misreading it.
- **Optional main-key slot files** (`sharded_key_slots`, off by default) split the immutable 48-bit
  absolute key into slot and sequence fields. The allocator keeps one randomly selected lane for
  serial work and activates another only when every active lane is concurrently leased. Each lane
  therefore stays dense in `main_keys_<slot>.table` and owns its own recycle file; high key numbers
  do not create sparse holes. `key_slot_bits` accepts 1..16 (default 12), and both choices are pinned
  in `main_keys.format.dat` until `RESET_DB`.
- Jump nodes collapse unique suffixes into a compact segment so single-key branches no longer
  allocate entire tables. `PAIR_SET` writes the remainder of a key into a jump node whenever a branch
  has no siblings, and the node is split automatically if a later key shares part of that suffix. On
  deletions the engine rechecks whether a child table now has only one branch and promotes it back
  into a jump when possible, keeping disk usage proportional to the number of active prefixes.
- `PAIR_REDUCE` executes reducers while it walks the trie. As soon as a branch is materialized, the
  reducer can hydrate payloads (`readValuePayload`) and emit inline aggregates, taking advantage of
  prefix locality to amortize disk reads and to reuse cached payloads when sibling prefixes live in
  the same tables.
- Future performance work leverages this “tree indexing” foundation: precompute namespace statistics
  (counts, rolling hashes, Top-K summaries) and branch-local caches. Because the layout guarantees
  stable offsets, prefetchers or GPU-backed reducers can schedule precise `ReadAt` calls without
  scanning.
- `PAIR_SUMMARY` is the first tooling pass for that roadmap: it reuses the same tree walk to report
  per-namespace totals and per-branch counts without hydrating every payload. Passing
  `PAIR_SUMMARY ctx: 2 64`, for example, shows the hottest two-depth prefixes (capped at 64
  branches) while also returning min/max payload sizes—perfect for prioritizing which contexts to
  mirror into GPU reducers or similarity scans.

Treating namespace keys as traversable trees keeps INSERT/READ latency tied to fixed math instead of
variable-length scans. It also gives future tooling (fuzzy namespace matching, prefix-similarity
lookups, or trie-level compression) a solid footing because the invariants hold everywhere: branch
per configured byte-span, attach metadata where a path terminates, and stream the structure without
rebuilding it in memory.
