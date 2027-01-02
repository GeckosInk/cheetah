# cheetah-db — AI Agent Reference

`cheetah-db` is a standalone, single-binary **Go** key/value + graph + prediction database server
(`package main` in [`src/`](src/), import path `cheetahdb/src`, module `cheetahdb`, Go 1.24). It stores
byte-encoded payloads partitioned by value
size, indexes namespace prefixes through an on-disk **pair trie**, and speaks a newline-delimited text
protocol over TCP and an interactive CLI. It was built to stage dense statistical datasets (n-gram
counts, probabilities, continuation metadata, context vectors) and later grew graph storage, matrix
prediction tables, and cluster-fork scheduling.

**Repository layout:** [`src/`](src/) holds the whole server (`package main`, all `*.go` and `*_test.go`
of the engine); [`gold/`](gold/) and [`demo/graph-web_nlg/`](demo/graph-web_nlg/) are separate `package main`
build targets; [`binders/`](binders/) holds **client** libraries for this server, one directory per
language ([`binders/nodejs/`](binders/nodejs/) and [`binders/python/`](binders/python/) today) — no
Go, not part of the binary; everything
else at the root is docs, config, and the build script. Build with
`go build -o cheetah-server ./src`, test with `go test ./src`.

This file is the fast-access operational map for agents working in this repository. Read it before
editing, and update it in the same change that alters a documented fact (see
[Update triggers](#update-triggers)).

**What this repository is NOT:**

- It is **not** the Python "DB-SLM"/"lmdb" project that consumes this server. This repo contains **no
  Python**, no `train.py`/`run.py`, no SQLite, and no `DBSLM_*` behavior. The `src/` directory here is
  **Go server code**; it is *not* that project's `src/` package tree, so `src/train.py`,
  `src/db_slm/…` and `src/helpers/…` paths in prose docs are a vestige of the parent monorepo this was
  extracted from — treat those names as an *external client*, not code here. See
  [Vestigial parent-monorepo references](#pitfall-vestigial-references).
- It is **not** LMDB. The name collision is incidental; there is no `mmap` B-tree here.
- The [`gold/`](gold/) tree is a teaching prototype, not the shipping engine. The
  [`demo/graph-web_nlg/`](demo/graph-web_nlg/) tree is a benchmark **client**, not the server.

---

## Read order and sources of truth

Authority order for this repository (highest first). When sources disagree, inspect the code, fix the
mismatch within task scope, and update stale docs in the same change.

1. [`LICENSE`](LICENSE) — MIT license terms.
2. **Go source + tests** ([`src/`](src/)`/*.go`) — the executable contract and the ground
   truth for behavior. Tests in [`src/graph_test.go`](src/graph_test.go) and
   [`src/benchmark_test.go`](src/benchmark_test.go) assert the pieces they cover.
3. [`config.example.ini`](config.example.ini) — the authoritative shape of `config.ini` settings.
4. [`README.md`](README.md) — operator/user guide. Its
   [Command Reference](README.md#command-reference) now covers every command in the
   `ExecuteCommand` switch plus the three front-end ones, with the meaning of each and the
   distinctions between the look-alikes; still verify against
   [`ExecuteCommand`](src/database.go) before trusting a syntax detail.
5. [`CONCEPTS.md`](CONCEPTS.md) — original design intent and the context-relativism / reducer payload
   contracts. Written from the parent project's perspective; the `ctx:`/`ctxv:`/`cnt:`/`prob:` layouts
   it describes are *client conventions*, not enforced by this server (the server treats all prefixes
   as opaque bytes).
6. [`studies/author_notes.md`](studies/author_notes.md),
   [`studies/TODO_HIGH_PERFORMANCES_STATISTICS_IMPLEMENTATIONS.md`](studies/TODO_HIGH_PERFORMANCES_STATISTICS_IMPLEMENTATIONS.md)
   — design essays / research backlog. Aspirational; many TODOs are already done or belong to the
   Python client. [`studies/GRAPH_LLM.md`](studies/GRAPH_LLM.md) is the exception in that directory:
   it documents the LLM↔Cheetah learn/recall loop (memory tiers, teach/recall paths, `PREDICT_*`
   routing, adapter contract) from transcripts captured against this revision, so treat it as
   verified guidance rather than intent.
7. [`NEXT_STEPS.md`](NEXT_STEPS.md) — the roadmap, with a "Done" section that records what shipped
   and how it was verified. Treat the open items as intent and verify against code.

[`docs/conversion_to_cheetah_query.md`](docs/conversion_to_cheetah_query.md) is a source-checked
GrailQA conversion study: 20 seeded random development queries plus four random coverage supplements,
with current `GRAPH_QUERY` commands, result-adapter requirements, shipped generic query extensions
and remaining RDF/compiler capabilities.
Its Freebase RDF import convention is a proposal, not an engine-enforced schema; no converter or
complete Freebase import is supplied by the study. Follow-up work is tracked in `NEXT_STEPS.md`.

This file was previously named `AI_REFERENCE.md` (renamed in `168f67e`). External notes and the
parent monorepo may still refer to it under that name, or as `cheetah-db/AI_REFERENCE.md` — the
handbook here is `AGENTS.md`, and [`README.md`](README.md) links it as such.

---

## Collaboration and maintenance rules

- **Keep this file true to the checked-out revision.** Any edit that changes a command, on-disk
  format, config key, env var, file ownership, or feature status MUST update the matching section here
  in the same change. See [Update triggers](#update-triggers).
- **Record new roadmap work in [`NEXT_STEPS.md`](NEXT_STEPS.md)**, not as prose in this handbook.
- **Never commit runtime data.** [`.gitignore`](.gitignore) excludes the `cheetah-server` binary and
  `cheetah_data/*`. Do not add generated databases, `.table`/`.bin` files, or benchmark logs.
- **Format before committing.** The tree is currently `gofmt`-clean (`gofmt -l .` prints nothing).
  Run `gofmt -w` on files you touch and keep it clean; do not mass-reformat unrelated files in a
  behavior change.
- **Preserve unrelated working-tree changes.** Never use destructive git cleanup to simplify a task.
- **Server code lives in [`src/`](src/).** New engine `.go` files go there, not at the repository root;
  the root holds only docs, `config.example.ini`, `build.sh`, and the `gold/`/`demo/` build targets.
- **Tests must pass.** Run `go build ./...`, `go vet ./...`, and `go test ./src` before committing. The
  benchmark test is gated behind `CHEETAHDB_BENCH=1` and does not run by default.
- **Comments in this codebase are frequently Italian.** Match the surrounding language and density
  when editing; do not machine-translate existing comments as a side effect.

---

## Essential project principles

### Fixed-byte, offset-addressable storage

Every payload is located by arithmetic, never by scanning. A value's home is a
`<value_size, table_id, entry_id>` triple encoded as a 5-byte [`ValueLocationIndex`](src/types.go);
`READ` becomes a single `ReadAt`. **Consequence:** any change to the byte widths in
[`types.go`](src/types.go) (`ValueLocationIndexSize`, `MainKeysEntrySize`, `PairEntrySize`, …) silently
corrupts every existing `cheetah_data/` directory. Such a change requires a format-version bump and a
migration path, not an in-place edit.

### Namespaces are opaque byte paths through a trie

The server assigns **no meaning** to prefixes like `ctx:`, `prob:2`, or `graph/idx/`. It walks the raw
bytes of a key one branch-span at a time ([`pair_codec.go`](src/pair_codec.go)) and stores child pointers,
terminal keys, and jump segments in fixed-size [`PairTable`](src/tables.go) nodes. Semantic conventions
(`ctx:`/`ctxv:`/`cnt:` layouts in [`CONCEPTS.md`](CONCEPTS.md)) live entirely in clients. **Do not add
namespace-specific parsing to the trie core.**

### Prune aggressively; degrade, don't stall

Reducer and summary work is bounded by live CPU/IO telemetry
([`ResourceMonitor.RecommendedWorkers`](src/resource_monitor.go)), while a scan bounds itself by page
(see [`collectPairEntries`](src/database.go)); the payload cache
([`cache.go`](src/cache.go)) and managed-file sector cache ([`file_manager.go`](src/file_manager.go)) shed
memory under pressure; prediction training discards low-magnitude context weights
([`pruneEntryContextWeights`](src/prediction_table.go)). New heavy paths MUST cooperate with these back-off
mechanisms rather than spawning unbounded goroutines or holding every payload in RAM.

### One text protocol, two front-ends

CLI ([`main.go`](src/main.go)) and TCP ([`server.go`](src/server.go)) are thin loops that both delegate to the
same [`Database.ExecuteCommand`](src/database.go). Protocol semantics belong in `ExecuteCommand` (or the
handlers it calls), never in a front-end, so CLI and TCP never drift — **with the sole exception** of
the connection-scoped `DATABASE` / `RESET_DB` / `EXIT` commands, which are handled in the front-ends
because they mutate per-connection "current database" state.

Between those two layers sits a third, smaller one: commands that address the **engine** rather than a
database (`DB_CONFIG`, `DB_CREATE`, `DB_LIST`, `DB_EXPORT`, `DB_IMPORT`). A `Database` cannot see the registry it belongs to, so they cannot
live in `ExecuteCommand`; but they are not connection-scoped either, so they are implemented once in
[`engine.go`](src/engine.go) (`engineControlCommand`) and merely *called* by both front-ends. Prefer
that shape over a second copy in each loop.

The **binary protocol** ([`binary_protocol.go`](src/binary_protocol.go)) does not add a third layer: it
is a *codec* in front of the same one. A request frame is decoded into the canonical command line and
handed to the same dispatch the text loop uses ([`connSession.execute`](src/server.go)); the answer
line is re-encoded into a frame. That is why it needs no edit when a command is added, and why
`DATABASE`/`RESET_DB` work over it — there is one dispatch, not two.

---

## Critical implementation contracts

- **Text is UTF-8; bytes stay bytes.** Trie keys, payloads and `GRAPH_QUERY` comparisons are never
  normalized. Only three things are: words entering an index, names that become files (databases,
  exports, record and prediction tables) and record field names, all through
  [`text_unicode.go`](src/text_unicode.go). Split and trim protocol lines with `protocolFields` /
  `protocolTrim`, never `strings.Fields` / `TrimSpace`: those also cut U+00A0, U+0085 and U+3000, which
  are content. Cut text with `textClip`, never by byte index.
- **The exact spelling wins; the accent-free one only adds.** Indexes store the NFC lower-case word, so
  `schön` and `schon` stay two words. `textFold` finds the other spellings of a word, at
  `textSpellingWeight` (0.95). Ordinary NFC words are stored exactly as before, so old indexes stay
  valid; the spelling rows are gained by `GRAPH_TERM_INDEX action=rebuild` and by teaching a word again.
- **On-disk constants are a wire format.** [`types.go`](src/types.go) fixes `PairEntrySize = 11`
  (1 flag byte + 6 key bytes + 4 child bytes), `ValueLocationIndexSize = 5`,
  `EntriesPerValueTable = 65536`. Changing any of them breaks all existing databases; bump a format
  version and migrate instead.
- **Pair-trie entry flags are independent bits.** `FlagIsTerminal`, `FlagHasChild`, `FlagHasJump`,
  `FlagHidden` ([`types.go`](src/types.go)) coexist on one entry. A node can be *both* a terminal and a
  parent — this is what lets `ctx:` and `ctx:BERLIN` both hold values. Never treat "has child" as
  "not terminal" (regression risk in [`deletePairAt`](src/database.go) / [`insertPairAt`](src/database.go)),
  and always answer "does the key end on this entry?" before following its jump.
- **A node does not always start on a stride boundary.** Splitting a jump can leave a 1-byte branch
  with a continuation, so the child below it is offset by one byte. Every key walk must resolve its
  branch through [`selectPairBranch`](src/database.go), which falls back from the stride-aligned branch
  to the short one; hand-rolled `nextChunk` stepping loses keys on 2-byte databases.
- **`pair_index_bytes` is 1 or 2 and pinned per database at creation.** It sets the branch codec
  ([`pair_codec.go`](src/pair_codec.go)) stride, giving `∑ 256^i` logical branches per node. It is
  persisted in `pairs/format.dat` ([`pair_format.go`](src/pair_format.go)) and that marker is
  **authoritative on reopen** — a later config change cannot silently reinterpret an existing trie.
  Rebuild (`RESET_DB … pair_bytes=2`) to change it. Note [`Config.normalize`](src/config.go) coerces a
  `≤0` value to **2**, while [`defaultConfig`](src/config.go) ships **1**; an explicitly zeroed
  `pair_index_bytes` becomes 2, not 1.
- **Optional main-key sharding stays inside the existing 48-bit absolute-key wire format.** With
  `sharded_key_slots=1`, [`key_format.go`](src/key_format.go) decodes a key as
  `[slot:key_slot_bits][sequence:48-key_slot_bits]`; it cannot use 64 bits without changing the
  immutable 6-byte `PairEntry.Key`. Each lane owns `main_keys_<slot>.table`, its recycle file and its
  high-water mark ([`key_slots.go`](src/key_slots.go)). The allocator starts with one random lane and
  activates another only when all active lanes are leased, so it shards actual insert contention
  rather than serial work. `main_keys.format.dat` pins enabled/width at creation and an incompatible
  reopen is refused; rebuild with `RESET_DB`. Slot bits are 1..16 (default 12), and key zero remains
  the global sentinel.
- **Trie nodes live in shared pack files, or one file each, pinned at creation.** `packed_pair_nodes`
  (default on, needs `adaptive_pair_index`) stores nodes in `pairs/pack<class>_<hexseg>.bin`
  ([`pair_pack.go`](src/pair_pack.go)): the node id gives segment and offset of a 256-byte primary
  slot, and a node that outgrows it moves to a 1 KiB, then 4 KiB slot, leaving a redirect behind. Past
  that it becomes DENSE and owns `pairs/<hexid>.table`. The choice is the **magic** of
  `pairs/format.dat` (`"CHPK"` packed, `"CHPF"` one file per node), so an older server refuses a packed
  database instead of reading it as empty, and an existing database keeps its layout until `PAIR_PACK`
  converts it in place ([`pair_convert.go`](src/pair_convert.go)).
- **Pack slots carry their owner, and the order of writes is the crash contract.** Sector flushes are
  asynchronous, so: every slot size divides the 4 KiB sector (a node reaches disk whole or not at all);
  header and body go in one write; a moved node's new slot is flushed before its redirect, and the
  redirect before the old slot is reused; a parent's entry is flushed (`PairTable.settle`) before the
  child or jump it pointed to is erased. A slot whose owner is another node reads as empty, never as
  borrowed keys. Freed node ids go to `pack.free` on clean close and are reused only after the next
  open, because a reader in flight may still hold one; the file is deleted as soon as it is read.
- **`PAIR_PACK` commits with one rename.** The old node files are the truth until `pairs/format.dat` is
  swapped; nodes written during the copy are recorded and copied again, the last ones with
  `pairMutationMu` held. `pairs/convert.dat` (`"CHPV"`) exists from the first copied node to the last
  removed file, and is what tells the next open to throw away an unfinished pack or to finish deleting old
  files. A handle on a discarded node file must never recreate it
  ([`TestDiscardedFileIsNeverRecreated`](src/pair_convert_test.go)).
- **A write command passes `Database.writeGate`; a read must not.** `ExecuteCommand` takes the read side
  for every command not listed in `commandSkipsWriteGate`, and an export takes the write side, which is
  what makes it one instant. A command missing from the list only waits for exports; a *writing* command
  put there breaks them. Commands that run others (`BATCH`, `JOB`) skip the gate and let each inner
  command take it: two nested `RLock`s deadlock when a writer arrives between them. Cache rows written by a
  read, and background maintenance, use `tryWriteGate` and give up. `GRAPH_CACHE config` skips it because
  it needs the Engine lock, which `RESET_DB` holds while it waits for this gate.
- **An export carries content, never file layout.** Absolute keys are preserved, so `main_keys.format.dat`
  geometry travels with them and cannot be changed by an import, while the trie is rebuilt and may change
  stride or packing. The file (`"CHDB"`, version 1) is checksummed per block; the end block repeats the
  totals, and an import that does not match them is refused. File names inside it are matched against a
  fixed allowlist, since they become paths. Any new per-database side file must be added to `exportFiles`
  **and** to `databaseImporter.writeFile`, or it is lost in a copy.
- **An import owns no name until it is whole.** It is built under a `.discarded-` directory, synced,
  renamed to `.imported-<name>`, and only then to `<name>`. With `replace=1` the commit point is the old
  database leaving the name: at the next start [`finishAdoption`](src/database_transfer.go) drops a
  leftover `.imported-` if the name is still taken, and finishes the rename if it is free. Both prefixes are
  refused as database names.
- **A connection may hold a handle whose database was replaced.** Both front-ends pass theirs through
  `Engine.refresh` before every command, and a gated command on a closed handle answers
  `ERROR,database_closed` instead of writing into files that now belong to another database.
- **A node with its own file is self-describing and adaptive.** `pairs/<hexid>.table` begins with a
  `PairHeaderSize` (12-byte) header (`"CHPT"`, version, mode, keyWidth, entry count —
  [`types.go`](src/types.go)) followed by either a sorted, binary-searched **LIST** body of
  `[branchKey|entry]` records (sparse nodes) or a direct-mapped **DENSE** array at
  `PairHeaderSize + branchIndex*PairEntrySize`. The 11-byte `PairEntry` layout is the same in every
  container. All of this is encapsulated in [`tables.go`](src/tables.go); callers keep addressing
  entries by branch index.
- **LIST or DENSE.** In a packed database every node starts as LIST and densifies when it passes
  `pair_list_max_bytes` or the largest slot (291 records at stride 2); at stride 1 all 256 branches fit
  a slot, so a node never densifies. With one file per node LIST is used only when the dense form
  exceeds the budget: a stride-1 node is **2,828 B**, already inside one filesystem block, so there it
  is DENSE from creation. A node never de-densifies. `pair_list_max_fill_percent` is an **optional**
  extra cap (percentage of branch capacity, default **0 = off**) that cannot bind at the default budget.
- **Trie reads come from immutable in-memory views; never modify an entry you were handed.**
  `PairTable.sharedEntry`/`eachEntry` return slices of the published [`pairNodeView`](src/pair_view.go).
  Writers build a new body (or a new 256-entry page of a DENSE node) and publish it with an atomic
  store, so a reader keeps a consistent older version without a lock. Code that wants to edit an entry
  takes a copy through `ReadEntry` or `pairBranch.ownedEntry`. The same holds for `sharedJump`
  (`loadJump` clones). Views are bounded per database by `CHEETAH_PAIR_NODE_CACHE_MB` and evicted
  second-chance; under memory pressure the budget drops to a quarter.
- **A dense node file is sparse: never bulk-`ReadAt` the whole span in one call.**
  [`ManagedFile.ReadAt`](src/file_manager.go) stops at the first sector entirely past EOF, so a single
  read across a hole silently truncates and hides every later entry. Use `ManagedFile.readThrough`,
  which reads missing bytes as zero, sees dirty cached sectors, and does not load sectors into the
  cache.
- **The payload cache's two ceilings are independent, and with small payloads the entry count is the
  one that binds.** `payload_cache_entries` (16 384) and `payload_cache_bytes` (64 MiB) are separate
  limits, so a workload of small records — graph edges and adjacency rows are the smallest this
  engine writes — fills the entry cap while using a few percent of the byte budget. Measured on
  image-sign-db, 100 images and ~400k edges: 16 384 entries for **2.0 MB of 64 MB**, 2.0 million
  evictions against 331 thousand hits, 27% hit rate, and recall spending most of its time re-reading
  edge records it had just evicted. `payloadCacheEntryBudget` ([`cache.go`](src/cache.go)) therefore
  derives the entry cap from the byte budget **when the caller left it at the default**, so the byte
  budget is what actually constrains; an explicitly configured entry count is still honoured, because
  someone who sets it is answering a different question. Recall on that corpus went from ~165 ms to
  ~110 ms per 32-seed request.
- **The graph association cache is admission-heavy and only pays on repeated query shapes.** A first
  sighting of a seed set costs ~190 ms against ~30 ms warm on that same corpus. That is the right
  trade for a client that asks similar questions repeatedly and the wrong one for a client whose
  every query is freshly random — image-sign-db draws new constellations each round, so no seed set
  ever recurs. `cache=off` per recall (or `graph_cache_enabled=0`) is the escape hatch; do not assume
  the cache is free for a scan-shaped workload.
- **Main-key rows are cached write-through, never write-back.** `MainKeysTable` keeps its file
  uncached on purpose: `INSERT` writes the main-key row to the OS *before* the trie entry that names
  it, and a sector cache with deferred flush would let a pair reach disk while its row did not, so a
  restart could re-issue that key to a different value. `mainKeyPageCache`
  ([`key_pages.go`](src/key_pages.go)) only saves the *read*: direct-mapped pages of 512 rows, filled
  by one `pread` and patched after every successful `pwrite` (dropped after a failed one). A page is
  admitted the second time it is asked for, so scattered reads do not pay for whole pages. Any new
  main-key write path must go through `writeEntryToFile`.
- **A jump reaches disk before the node that names it.** Jump records wait in `db.jumpBuffer` (256 KiB,
  8,192 index entries or 25 ms) and reads look there first. Every file that holds trie nodes is opened
  with `BeforeWrite: db.flushJumps`, which the managed file runs before each disk write; an error leaves
  the sector dirty. A new container of trie nodes must pass the same hook, or a crash leaves names that
  lead nowhere (`TestJumpsReachDiskBeforeTheNodesThatNameThem`).
- **A payload from `sharedValuePayload` is read-only.** It is the cache's own slice; `readValuePayload`
  returns a copy. Use the shared form only to decode, never to keep or edit.
- **Typo repairs are remembered until the term index changes.** `graphTermRepairs` keys its memo on
  `pairGeneration` of `\x05` *and* `graphTermCounts`, since a counter can be rewritten without moving a
  row. A new path that writes term counters must go through `graphTermWriteCounterLocked`.
- **A file this process creates keeps its descriptor.** `ManagedFile.ensureFileExists` is one
  `open(O_CREATE|O_EXCL)`: `EEXIST` leaves an existing file lazily closed as before, while a created
  file keeps its handle and answers `Created()`, which lets `PairTable.loadHeader` skip reading a
  header that cannot exist yet. The old stat → mkdir → open → close → open sequence cost every new
  trie node two opens, and on APFS the immediate reopen of a just-closed file was ~80% of a
  `PAIR_SET` on a fresh key (392 µs → 32 µs once removed).
- **Read paths must not take a database-wide lock.** Three did, and with them eight connections read
  *slower* than one: `loadJump` under `jumpMu`, the payload LRU under one mutex, and
  `pairTableCache.Touch` on every node visit. Now the payload cache is sharded (16
  shards), trie nodes are lock-free views, and jump nodes sit in a direct-mapped array of atomic
  pointers — fills and refreshes still happen under `jumpMu`, after the record is queued, which is what
  keeps it coherent with the store; `db.jumpNodes` is an `atomic.Pointer` because it is read without
  `jumpMu`. LRU "move to front" for open pair tables is rate-limited to once per 50 ms per entry.
  A new cache on a read path should follow the same shape: shard it, and keep the exact-LRU
  bookkeeping off the hit path.
- **Bookkeeping timestamps use the coarse clock.** `coarseNowNanos` ([`file_manager.go`](src/file_manager.go),
  10 ms resolution) feeds handle/node `lastUsed`, sector LRU stamps and the IO moving averages, all of
  whose consumers think in seconds or windows. `time.Now` per IO was ~18% of recall CPU. Reads within
  one tick are counted atomically and folded into the moving average once per tick (the decay factor
  inside a tick is 1, so the average is unchanged). Use `time.Now` only where precision matters.
- **Do not size a work queue on the branch fan-out.** `parallelSummarizePairEntries` once allocated
  `2 × branchCount` task slots — 131,584 at stride 2, ~7 MB on *every* `PAIR_SUMMARY`, even for a
  twenty-key prefix. The walk drains inline when the queue is full, so the queue is bounded per worker
  (`summaryQueuePerWorker`). Error labels for trie walks (`pairWalkLabel`) are formatted only when the
  rare error is actually built.
- **The prediction-table directory is listed once.** `PredictionManager` keeps an `onDisk` name index
  built by a single `ReadDir` and updated by `Get` when it creates a table — the manager is the only
  writer of `prediction_*` files. `Get` used to re-read the whole database directory (every
  `values_*.table` included) on each `PREDICT_*` call, and `GetExisting` cost two `stat`s per
  `GRAPH_RECALL`. Tables now open lazily by name; `ListTables` still opens all of them.
- **Payload cache must be invalidated on mutation.** `DELETE`/`EDIT` MUST call
  [`invalidatePayload`](src/database.go); the cache copies bytes on `Get`/`Add`
  ([`cloneBytes`](src/cache.go)) so callers may not mutate returned slices in place.
- **`EDIT` that changes payload length must relocate the value** to the correctly sized value table and
  recycle the old slot ([`Database.Edit`](src/commands.go)). Regression covered by
  [`TestEditResizesValues`](src/benchmark_test.go).
- **Fresh value slots come from `ValuesTable.ReserveEntry`, never a live `os.Stat`.** Value writes are
  queued asynchronously, so the file size can lag acknowledged inserts. Each table seeds one atomic
  high-water mark from disk when opened and reserves from it before queuing bytes; deriving
  `EntryID` from the file on every insert makes equal-size payloads overwrite one another. `ReadAt`
  holds the pending-write view across its disk read and clears `io.EOF` when that overlay fills the
  request; otherwise an acknowledged insert can fall exactly between the disk miss and pending-map
  cleanup and be briefly unreadable.
- **Pair-trie mutations are serialized end to end.** `setPairValue` and `deletePairValue` share
  `pairMutationMu` because jump splitting, promotion, child creation and deletion all rewrite common
  ancestors. Point reads/scans remain concurrent; do not move the lock down into only one mutation
  branch or acknowledged multi-connection `PAIR_SET`s can disappear.
- **All pair/value table IO goes through the managed file layer.** [`ManagedFile`](src/file_manager.go)
  owns sector caching, the shared flush queue, fd-limit eviction, and checkpoints. Do not open those
  `.table` files with raw `os` calls; you would bypass dirty-sector flushing and the fd cap. Shutdown
  and [`FILE_CHECKPOINT`](src/database.go) drain this layer.
- **Every command answers on exactly one line.** The protocol is newline-delimited, so a multi-line
  response shifts every later answer on that connection. `LOG_FLUSH` used to break this and now
  returns its entries as a base64 JSON array in `payload=` (`formatLogFlushResponse` in
  [`database.go`](src/database.go), pinned by [`logger_test.go`](src/logger_test.go)); any new command with
  list-shaped output must do the same rather than emitting `\n`.
- **Reducers are registered, not hard-coded.** Add new `PAIR_REDUCE` modes in
  [`registerDefaultReducers`](src/reducers.go); the dispatcher resolves them by name. Do not extend the
  `ExecuteCommand` switch per reducer. The same shape now holds for three more tables, all built once
  by [`ensureCommandRegistries`](src/micro_command.go): micro-commands
  ([`registerDefaultMicroCommands`](src/micro_command.go)), legacy aliases
  ([`registerDefaultCommandAliases`](src/command_alias.go)) and the commands runnable inside `JOB`
  ([`registerDefaultJobCommands`](src/jobs.go)).
- **Batching is one command, not one per family.** `BATCH <COMMAND> items=…`
  ([`batch.go`](src/batch.go)) repeats *any* command the router can resolve: it builds one line per
  item and hands it to `ExecuteCommand`, so it knows nothing about what it executes and needs no
  edit when a command is added. Do **not** add a fourth `*_BATCH` name. The three that exist
  (`PAIR_PUT_BATCH`, `GRAPH_EDGE_SET_BATCH`, `PREDICT_INHERIT_BATCH`) stay because their responses
  are a wire contract — and `PAIR_PUT_BATCH` additionally does *two* commands per item, which `BATCH`
  cannot express. `BATCH` refuses `BATCH`/`JOB` (recursion) and the three front-end-scoped names.
- **A job may publish results before it finishes.** `microJob.appendPartial`
  ([`jobs.go`](src/jobs.go)) and `JOB results id=… from=… limit=…`
  ([`micro_job.go`](src/micro_job.go)) let a caller page through what a long job has already produced
  without consuming it; `JOB fetch` stays terminal and stays the aggregate. `available=` appears in
  `JOB status` **only** when partials exist — an always-present field would have broken the
  byte-for-byte responses of `PAIR_REDUCE_STATUS` and `PREDICT_INHERIT_STATUS`.
- **A job id is the retrieval handle, independent of its alias.** A detached graph recall returns
  `graph_recall_<n>`; both `JOB status/fetch id=<n>` and `GRAPH_RECALL_STATUS/FETCH <n>` address that
  same in-memory row. Fetch consumes it. Family aliases pass an internal `kind=` guard so a reduce
  id cannot be mistaken for a recall id; generic `JOB` deliberately accepts every kind. Recall jobs
  default to `graphRecallMaxBudget` only when the
  caller omitted `budget=`; synchronous recall keeps `graphRecallDefaultBudget` and an explicit
  budget wins in either path.
- **An alias reproduces its legacy response byte for byte.** Response field names (`purged=`,
  `matches=`, `degree=`, `count=`, `next_cursor=`, `job=`) are a wire contract — the Python adapter in
  the parent monorepo reads some of them positionally. A command decomposed into a micro-command
  keeps its old name in [`command_alias.go`](src/command_alias.go) with a formatter that rebuilds the
  exact old line, and a golden test pins it
  ([`command_alias_test.go`](src/command_alias_test.go)). A name that lives in the micro or alias
  table must **not** also have a `switch` branch: two implementations of one command diverge in
  silence.
- **Graph keys use reserved control-byte prefixes.** `\x01gn:`, `\x02ge:`, `\x03go:`, `\x04gi:`,
  `\x05gt:` (the lexical term index, [`graph_recall.go`](src/graph_recall.go)) and `graph/idx/`
  ([`graph.go`](src/graph.go)) share the trie with user data. Never emit user keys under these
  prefixes. `GRAPH_QUERY` MUST anchor its left node by ID to stay index-backed
  ([`executeGraphQuery*`](src/graph.go)).
- **SQL-like graph queries stay bounded and anchored.** `graph_query*.go` uses nested adjacency-prefix
  joins, never a global candidate map. INCLUDE/EXCLUDE are relationship existence filters;
  INCLUDE FIELDS/EXCLUDE FIELDS are JSON projections. GROUP BY must consume the full bounded input
  before LIMIT; exhausted budgets or group capacity return an error. Do not silently emit partial
  aggregates or page through a join using only its base-row cursor. SQL cache memos capture the graph
  epoch before traversal, including negative answers, and use the existing cache lifecycle/ceilings.
  Joined continuations retain the full nested adjacency path; never resume using only the base key.
  Explicit `@field` comparisons resolve both operands before predicate pushdown. Answer DISTINCT
  precedes paging, while exact aggregate expressions exhaust input independently of LIMIT or fail.
- **Filtered graph pagination resumes after the last consumed adjacency row.**
  After earlier rows were rejected, `graphVisitAdjacency` (used by `graphScanAdjacency`) may
  fill its output partway through an internal trie page. In that case its cursor is the last returned row's key, not the internal
  page's end cursor: the latter silently skips matching edges. Regression:
  `TestGraphQueryFilteredPagination` in [`graph_test.go`](src/graph_test.go), both strides.
- **The term index is derived, never authoritative.** `\x05gt:<token>/<node>` entries are rebuilt from
  the node records at any time (`GRAPH_TERM_INDEX action=rebuild`) and recall degrades to exact-id
  seeds when they are missing. Node upsert/delete keep them in sync
  ([`graphSyncNodeTerms`](src/graph_recall.go)/[`graphDropNodeTerms`](src/graph_recall.go)); a new node
  write path must call them or its nodes become unreachable by free-text seed.
- **Term rarity/typo metadata is versioned inside the derived index.** Candidate rows keep their
  historical layout; `\x05gt:!c/` holds document frequencies, `!d/` indexed-document markers,
  `!g/` trigram→token rows, `!f/<folded>/<token>` the accented spellings of a word, and `!version` publishes completeness. Fresh indexes maintain v2 under
  `Database.graphTermMu`; legacy candidates continue exact lookup with `weighted=0` until the final
  page of `GRAPH_TERM_INDEX action=rebuild` publishes v2. Never publish the version at rebuild start:
  partial counts must not influence IDF or fuzzy matching. `entries=` excludes the `!` subtree.
- **Reference sentences are bounded graph evidence, not a new fact store.** `GraphNodeRecord.References`
  holds at most 64 complete `{id,text,source?,ordinal?}` entries (4 KiB each, 64 KiB total);
  `GRAPH_NODE_SET references=` preserves them when omitted and clears them only with `-`. Their words
  feed the derived term index. `GRAPH_RECALL references=1` may additionally hydrate episodic payloads
  named by `edge.props.src`, but a global `reference_limit` (32 by default, 256 max) bounds those
  reads. Edges remain authoritative for meaning/confidence; references are readable provenance.
- **Prediction tables persist as fixed-byte `CHPREDTB` files**, not JSON. JSON appears only on the
  CLI/TCP wire ([`prediction_table.go`](src/prediction_table.go)); legacy `.json` tables are auto-migrated
  on first open.
- **Record-table field offsets are immutable; that is what makes ALTER free.** A `RECORD alter add=`
  appends the new field at the current row width and a `drop=` leaves the retired field's bytes where
  they are ([`record_schema.go`](src/record_schema.go)). Consequence: a row written under *any* past
  schema decodes correctly under the current one, and a row shorter than `RowWidth` is a row that
  predates an ADD — its missing tail fields read `nil`/`null`, never zero. Never reassign an offset
  outside `compacted()`, and never make `dropField` shift the fields after it: doing either
  reinterprets every stored row in silence.
- **Record rows are keyed by generation, and the schema rename is the commit point.** Rows live at
  `\x06rr:<table>/<generation>/<key>` ([`record_table.go`](src/record_table.go)). `recordCompact`
  copies every row into generation+1, *then* renames the schema file into place, then purges the old
  generation. Keep that order: writing the schema first would leave readers pointed at rows that do
  not exist yet. It also purges the target prefix before copying, so the leftovers of an interrupted
  compaction can never be mistaken for fresh rows.
- **`RECORD set` is a read-modify-write and must stay serialized per row.** It patches only the named
  fields, so two concurrent sets on one key would otherwise drop each other's fields; the stripe lock
  is `recordRowLocks` ([`record_table.go`](src/record_table.go)). Row ops take the table's `RLock` and
  then a row lock; schema mutations take the `Lock` and **never** a row lock — reversing that nests
  the two in both orders.
- **A record secondary index is derived, hidden, and verified.** Enabled field indexes live at
  `\x08ri:<table>/<field>/<generation>/<sortable-value>/<row-key>` ([`record_index.go`](src/record_index.go)).
  Their entries are hidden from ordinary scans, and `RECORD select` always reloads the authoritative
  `\x06rr:` row and rechecks the predicate. Prepare a new candidate before committing a changed row,
  then delete the old one: an interrupted write may leave a harmless stale candidate but must not
  leave an indexed row unreachable. Index creation and compaction build the derived generation before
  the schema rename/flag is the commit point; drop clears the flag before purging.
- **Reserved trie prefixes now run `\x01`…`\x09`.** `\x06rr:` belongs to record-table rows,
  `\x07gc:` to the graph association cache ([`graph_cache.go`](src/graph_cache.go)), `\x08ri:`
  to record secondary indexes and `\x09gw:` to learned words
  ([`graph_words.go`](src/graph_words.go)), alongside the five graph prefixes. Never emit user keys under any of
  them; both binder codecs enforce the same range.
- **Learned words are taught state, not a derived index.** `\x09gw:` rows cannot be rebuilt from the
  graph, so no index maintenance (`GRAPH_TERM_INDEX action=drop|rebuild`) may touch them. Their writes
  use the graph wrappers, because what a seed resolves to changes with them and a stored convergence
  must read as stale; a purge bypasses the wrappers and bumps the epoch by hand. Every learn/forget
  holds `Database.graphWordsMu`, since each lesson is a read-modify-write of two kinds of row.
- **Activation that passes through a hub is damped; activation leaving a seed is not.**
  `graphRecallFanFactor` multiplies what a pass-through node forwards by `sqrt(8/degree)` above
  `graphRecallFreeFan` (8) links. Origins and synonym edges are exempt, so a one-hop recall stays
  exactly seed × decay × edge, which clients using the graph as an inverted index rely on.
- **Several routes confirm a node; an echo does not.** With more than one hop, the score of a node adds
  `graphRecallReinforcement` (0.25) of the noisy-OR of the routes the same seed reached it by, besides
  the best. A route that passes through the node itself is refused (`passes`), and a cached shortcut
  ignores the strongest real route, which is the one it remembers. `sources[].activation`, what travels
  on and what the cache stores stay those of the best path alone.
- **Recall must give the same answer to the same question.** The frontier is expanded strongest first
  with ties broken by id, a node's links are read and charged to `budget` once however many seeds
  reach it, and `GRAPH_SIMILAR` visits peers in sorted order. Never let map iteration decide who gets
  the last of the budget.
- **Graph lookup tables cache addresses only.** An immutable neighbourhood or edge address is
  valid for its full key and the observed `pairGeneration` of its first byte. Advance that counter
  under `pairMutationMu` after any trie binding change, including raw pair commands. Payload edits
  keep the binding, so always reread both payloads and validate the adjacency against the decoded
  edge before following it. See [graph_lookup.go](src/graph_lookup.go).
- **Decoded edges are memoised by their bytes.** `graphEdgeMemo` ([`graph.go`](src/graph.go), 16,384
  slots by absolute key) skips the JSON decode when the payload is byte-identical to the one it came
  from, so it needs no invalidation. The decoded `Props` map and `Confidence` pointer are therefore
  **shared**: replace them on a record, never write through them.
- **A shortcut never counts as evidence for itself.** `graphRecallRun.discovered` refuses any path
  that crosses a `Cached` step and stores the strength of the path alone, without the seed's own
  score. Recording what a recall was just fed made memories permanent and discounted them twice.
- **Association-cache counters are written behind; new rows are written through.** Reinforcement and
  hits update `graphCacheStripe.pending` in memory; the stripe writes itself out at 128 rows, and the
  maintainer, `FILE_CHECKPOINT` and `CloseAndWait` flush the rest. Whether a row exists is always
  decided by the trie, so a waiting update cannot resurrect a deleted row. Every read-modify-write of a
  row holds its stripe; `DEL graph_cache` holds all of them.
- **The graph cache is derived, hidden, and never authoritative.** Its rows (`\x07gc:l/` shortcuts,
  `\x07gc:q/` convergences) are written *hidden*, so they stay out of ordinary scans and summaries,
  and they may be dropped at any moment by the maintainer or by `DEL graph_cache` without changing a
  single answer — only how fast it arrives. A cached shortcut therefore enters a recall as evidence
  marked `cached` (a dedicated `graphRecallEdgeView.Cached` bool, **not** a reserved edge type, which
  a user-declared type could always collide with), never as an edge.
- **The absolute activation floor applies past the first hop only.** `graphRecallSpread` derives its
  cut-off from `precision / seeds`, and raises it to `graphRecallMinActivation` (0.01) **only when
  `hops > 1`** — that is where activation compounds and the tail has to be cut. At one hop an
  activation is just `seed × edge weight`, the sweep is already bounded by `BranchLimit` and `Budget`,
  and clamping up would merely hide light edges. That matters as soon as a client uses the graph as an
  inverted index and puts a *relative frequency* in the weight: measured on image-sign-db (100 images,
  1024 constellations) the smallest legitimate weight is 0.0014, and the fixed floor cost 3 rank-1
  points out of 100. `graphRecallEpsilonActivation` (1e-9) remains as the "never follow a zero" guard.
- **Recall decay has two independent, bounded feedback factors.** A query shape's cache class maps
  its smoothed hit-rate bias to a quantized 0.75–1.25 multiplier only after 32 lookups;
  `cache=off` fixes this factor at 1. Relation factors come from the optional prediction table
  `graph_recall_decay`, keyed by edge type with exact outcomes `carry` and `stop`: the two-way softmax
  maps to 0.5–1.5, while an absent table/key/outcome is neutral. Optional reads MUST use
  `PredictionManager.GetExisting` so ordinary recall never creates the table. The quantized cache
  factor and stable relation-profile digest belong in convergence signatures, or `cache=serve` can
  return a result computed under stale learned decay. Synonym edges keep their fixed 0.95 decay.
- **A completed graph-cache maintenance lap is also its entry-count census.** The process-local
  counter intentionally starts at zero on reopen so startup never blocks on a namespace scan. Each
  sweep page counts the live `l/` and `q/` rows it retains; on wrap, the census replaces the estimate
  only if no external cache admission/deletion crossed the lap. An invalidated lap retries, while
  the maintainer's following aging page already applies `capacity` with the restored count.
  `GRAPH_CACHE stats recount=1` remains the explicit, immediate full scan. Keep metarows such as
  `\x07gc:e` outside both the census and pruning, and invalidate the census *before* an external
  cache mutation so its final count cannot overwrite the mutation.
- **Graph-cache capacity is local *and* process-wide.** `graph_cache_capacity` remains the hot,
  per-database ceiling; the Engine-owned [`graphCacheBudget`](src/graph_cache_budget.go) applies
  `graph_cache_global_capacity` (default 65,536) across every loaded database. A new row reserves both
  before writing, commit converts the reservation into the local count, and failure/delete/prune/
  recount returns or reconciles it. Reinforcement never reserves. Reopen stays lazy: the first quiet
  census charges existing rows to the global total, after which over-capacity raises pruning pressure.
  Never increment locally and globally after the write—the global reservation already counted it.
- **Every graph write advances the cache epoch, and there is exactly one place that does it.**
  `graphUpsertPairPayload`/`graphDeletePairAndPayload` ([`graph.go`](src/graph.go)) are the choke
  point for records, adjacency, property indexes and the term index alike, so a *new* graph write
  path invalidates stale convergences without having to remember to — unlike the derived term index,
  which does need every write path to call it. The epoch persists at `\x07gc:e` with the same
  reserve-a-block-and-write-the-end scheme as jump ids: a restart resumes past every epoch ever
  issued, because resuming from zero would make a pre-restart convergence read as fresh. The cache's
  own writes go through plain `upsertPairPayload` and must keep doing so — routing them through the
  graph wrappers would invalidate the cache on every row it writes.
- **A database name is a single path component.** `validateDatabaseName` ([`config.go`](src/config.go))
  gates `GetDatabase`/`CreateDatabase`/`ResetDatabase` and `parseDatabaseTarget`; without it
  `RESET_DB ../..` resolved (and deleted) outside `data_dir`. Any new engine entry point taking a name
  from the wire must call it.
- **The binary protocol is a codec over the canonical line, never a second command surface.**
  [`decodeBinaryRequest`](src/binary_protocol.go) renders a frame into the line the text protocol
  would have carried; [`encodeBinaryResponse`](src/binary_protocol.go) types the answer line back.
  Response fields are typed by *round-trip equality* — a value is a number only when reformatting it
  gives the identical string — which is what keeps the conversion lossless and what lets the layer
  know nothing about the commands it carries. Do not add per-command knowledge here; a command added
  to `ExecuteCommand` is reachable in binary the day it exists.
- **The canonical line's limits still apply in binary.** A `key=value` value may not contain
  whitespace: the frame is *refused*, not truncated. The `bytes` type (rendered `x<hex>`) is the way
  out and costs nothing there. The single relaxation is the **last positional argument**, which may
  contain spaces because in the line it is the rest of the line — exactly what `INSERT`, `EDIT` and
  `PAIR_SET` consume.
- **A numeric width resolves tag → table profile → session → 8.** The tag's low nibble wins and never
  depends on ordering; the per-table profile ([`binary_profile.go`](src/binary_profile.go)) is
  persisted per database, so two writers encode a table identically; the session defaults come from
  the handshake. The table profile applies to the arguments **after** `table=` in a frame — arguments
  decode in order — so `table=` goes first. A client that emits a width-0 tag must write exactly the
  number of bytes the server will resolve; the binders therefore state every width outright when
  transcoding a line, because they cannot know which table an arbitrary line addresses.
- **The command index is derived and versioned by digest, not frozen.** `currentCommandIndex`
  ([`command_index.go`](src/command_index.go)) numbers every name from the same three tables
  `ExecuteCommand` consults, sorted so two processes agree. Ids are therefore **not** a wire contract
  the way response field names are: they move when the inventory moves, and `ALIAS digest` /
  `ALIAS list` exist so a client can tell. The handshake ack carries the digest, the epoch and *both
  tables in full* — that last part is required, not an optimisation, because a response names its
  fields by index and a client without the argument-key dictionary could not decode even the answer
  to `ALIAS keys`.
- **Per-database settings are persisted, hot where safe, and creation-time formats still win.**
  `DB_CONFIG`/`DB_CREATE`/`DATABASE`
  overrides are written to `<db>/settings.ini` and re-read at every open, layered
  defaults → file → session ([`config.go`](src/config.go), [`engine.go`](src/engine.go)). Payload-cache
  and graph-cache fields apply hot to a loaded handle; `GRAPH_CACHE config` writes the same file. This does
  **not** make geometry mutable: `pairs/format.dat` pins the trie while `main_keys.format.dat` pins
  main-key sharding, so changed key-slot settings still need a `RESET_DB`; pair settings need that or an
  export and import.

---

## Architecture and data/control flow

All file names below are relative to [`src/`](src/).

```
                         ┌─────────────── main.go (CLI loop) ───────────────┐
client ── TCP ──►  server.go (per-conn loop; text or binary frames)         │
                         │  binary_protocol.go decodes a frame into the same line
                         │  DATABASE / RESET_DB / EXIT handled here (front-end scope)
                         ▼
                  engine.go  ── GetDatabase(name) ──►  cheetah_data/<name>/  (lazy, cached)
                         │  └─ database_transfer.go  DB_EXPORT / DB_IMPORT ──► database_export.go,
                         │     database_import.go + pair_build.go ──► <data_dir>_exports/<file>
                         ▼
              database.go : ExecuteCommand(line)   ← single command router
                 │  resolves in order: micro_command.go (ALIAS, BATCH, DEL, JOB, RECORD) → command_alias.go
                 │  (every historical name) → its own switch (everything not yet decomposed)
                 │    └─ jobs.go        one job manager for every async family
                 ├─ commands.go        Insert/Read/Edit/Delete, PairSet/Get/Del/Purge
                 ├─ tables.go          MainKeys / Values / Recycle / PairTable  ──► file_manager.go ──► disk
                 │                        ├─ pair_view.go (nodes in memory), pair_pack.go (many nodes per file),
                 │                        │  pair_convert.go (PAIR_PACK: one file per node → pack)
                 │                        └─ cache.go (payload LRU),  jump_store.go (suffix collapse)
                 ├─ reducers.go        PAIR_REDUCE counts/probs/continuations + graph degree/triangle/pagerank
                 ├─ graph.go           GRAPH_* nodes/edges/adjacency/query
                 │    ├─ graph_recall.go  GRAPH_RECALL/SIMILAR/TERM_INDEX (associative recall)
                 │    ├─ graph_decay.go   cache-shape + relation-specific activation decay
                 │    └─ graph_cache.go   \x07gc: shortcut + convergence cache, self-training
                 ├─ record_*.go        RECORD multi-field tables (schema + rows + derived indexes)
                 ├─ prediction_*.go    PREDICT_* tables + context matrices
                 └─ cluster_*.go       CLUSTER_*/FORK_ASSIGN topology, gossip
                         ▲
              resource_monitor.go feeds worker sizing to scans/reducers/flush pool
```

- **Process boundary:** one Go process, one TCP listener (`0.0.0.0:4455` default) plus an interactive
  CLI (disabled with `CHEETAH_HEADLESS=1`). Concurrency is per-connection goroutines; databases are
  shared and internally locked.
- **Storage ownership:** each logical database is a directory under `cheetah_data/`. [`Engine`](src/engine.go)
  multiplexes them and guarantees clean shutdown flush.
- **External services:** none required. Optional peer TCP connections exist only when cluster gossip is
  configured (`CHEETAH_NODE_ID` + `CLUSTER_UPDATE`).

---

## Linked source tree and file reference

Every meaningful tracked file has its own subsection. The server sources all live in [`src/`](src/);
[`gold/`](gold/) and [`demo/graph-web_nlg/`](demo/graph-web_nlg/) are separate build targets covered at the
end. Generated/runtime paths (`cheetah-server`,
`cheetah_data/…`) are shown in code font without links because they are intentionally untracked.

### Entry points and orchestration

#### [`src/main.go`](src/main.go)

Boots the process: loads config, starts the [`ResourceMonitor`](src/resource_monitor.go) and
[`Engine`](src/engine.go), launches the TCP server goroutine, installs signal-based graceful shutdown, and
runs the CLI (unless `CHEETAH_HEADLESS=1`). Change this file for startup wiring and CLI-level command
handling.

- **Key functions:**
  - `main` — wiring order (config → monitor → engine → TCP goroutine → shutdown hook → CLI).
  - `runCLI` — the interactive read/eval loop; owns `DATABASE`, `RESET_DB`, `EXIT`, calls
    `engineControlCommand` for the engine-scoped ones, and delegates everything else to
    `currentDB.ExecuteCommand`.
  - `setupGracefulShutdown` — closes the engine + monitor on SIGINT/SIGTERM.
- **Common mistakes:** A new connection-scoped command must be added to **both** `runCLI` here and
  `handleConnection` in [`server.go`](src/server.go); adding it to only one silently diverges CLI and
  TCP. A command that is engine-scoped but *not* connection-scoped (`DB_CONFIG`, `DB_CREATE`, `DB_LIST`, `DB_EXPORT`, `DB_IMPORT`) belongs in
  `engineControlCommand` ([`engine.go`](src/engine.go)) instead, which both front-ends already call —
  that is the only shape here that cannot drift.

#### [`src/server.go`](src/server.go)

The TCP front-end. Accepts connections, optionally enables OS keep-alives, reads newline-delimited
commands, and routes them exactly like the CLI (`DB_CONFIG`/`DB_CREATE`/`DB_LIST`/`DB_EXPORT`/`DB_IMPORT` through
`engineControlCommand`, `DATABASE`/`RESET_DB` locally, else `ExecuteCommand`).

It serves two wire formats over one dispatch. A connection whose **first byte is `0xC7`** is a
binary one ([`binary_protocol.go`](src/binary_protocol.go)): `handleBinaryConnection` runs the
handshake, then decodes each frame into the canonical line and hands it to the same
`connSession.execute` the text loop calls. No text command can begin with `0xC7`, which is why the
mode is detectable from byte one and needs no negotiation.

- **Key symbols:** `TCPServer`, `NewTCPServer`, `Start` (listener + keep-alive), `connSession`
  (per-connection current-DB state + the single dispatch), `handleConnection` (mode detection +
  text loop), `handleBinaryConnection`, `writeBinaryError`.
- **Common mistakes:** No prompt is written over TCP; responses are single `\n`-terminated lines. Keep
  responses one line — multi-line payloads break line-oriented clients. Route through
  `connSession.execute`, never with a second copy of the switch: that copy is what the binary
  front-end was written to avoid. A malformed *frame* answers `ERROR` and keeps the connection; only
  a frame that cannot be delimited closes it, because past that point nobody knows where the next
  one starts.

#### [`src/engine.go`](src/engine.go)

Multi-tenant database registry. Lazily constructs and caches [`Database`](src/database.go) handles under
`basePath/<name>`, applies per-name overrides, and closes all databases on shutdown. It also owns the
Engine-wide [`graphCacheBudget`](src/graph_cache_budget.go), attached to every loaded database, and the
engine-scoped commands, since a `Database` cannot see the registry it belongs to.

- **Key symbols:** `Engine`, `GetDatabase`/`getDatabaseLocked` (lazy create + cache),
  `ResetDatabase` (close + rename + drop from map), `discardDirectory`/`sweepDiscarded`/`waitDiscarded`,
  `SetDatabaseOverrides`, `ConfigureDatabase`,
  `refresh` (a live handle for a name whose old one was closed),
  `resolveSettingsLocked`, `EffectiveSettings`, `CreateDatabase`, `ListDatabases`/`DatabaseInfo`,
  `engineControlCommand`, `graphCacheBudget`, `DefaultDatabaseName`, `Close`.
- **Settings layering:** `resolveSettingsLocked` composes `cfg.DatabaseDefaults` →
  `<db>/settings.ini` → the session overrides recorded by `SetDatabaseOverrides`. `getDatabaseLocked`
  then writes the session overrides back to that file, which is what makes an ad-hoc setting outlive
  the process. `ConfigureDatabase` persists changes to an existing database and applies runtime-safe
  cache fields through `Database.applyHotDatabaseConfig`; its response separates `applied`, `on_open`,
  `reopen`, and trie-geometry `reset` actions. `CreateDatabase` differs from `GetDatabase` only in refusing an existing directory
  (`errDatabaseExists`) — ad-hoc geometry has no effect on one that already exists.
- **Shutdown is idempotent end to end.** `Engine.Close` empties the registry, so a second call does
  nothing and a later `GetDatabase` reopens instead of handing back a closed handle;
  `Database.Close` is guarded by a `sync.Once` (it returns the first call's error), and so are
  `FileManager.Close` and `ClusterMessenger.Stop`, whose stop channels used to be closed twice.
  Signal shutdown, CLI `EXIT` and `Engine.Close` all land on the same handles, so keep any new
  shutdown path safe to call twice.
- **`RESET_DB` renames; the deletion happens afterwards.** `ResetDatabase` closes the database and
  `os.Rename`s its directory to `.discarded-<name>-<nanos>`, then removes it on a background
  goroutine. The rename is the commit point: the name is free and reopenable the moment it returns.
  This is not an optimisation — deleting a real corpus takes minutes (3.3 GB in 754k files measured at
  **200 s** on macOS/APFS) against the Node binder's 30 s command timeout, so the synchronous form
  made every run that began with a reset unable to start. `validateDatabaseName` reserves the
  `.discarded-` prefix, which is what keeps those directories out of `ListDatabases` and out of
  `GetDatabase`; `NewEngine` sweeps leftovers so a deletion interrupted by a restart resumes. `Close`
  deliberately does **not** wait for them (that would put the cost back into shutdown) — `waitDiscarded`
  exists for tests only. A rename that fails falls back to deleting in place rather than refusing.
- **Common mistakes:** `ResetDatabase` destroys the directory's contents; callers must re-`GetDatabase`
  afterward (the front-ends do). It only resets one named database, never the whole data dir.

#### [`src/config.go`](src/config.go)

Loads settings from `config.ini` (path overridable via `CHEETAH_CONFIG_PATH`), applies environment
overrides, normalizes/clamps, and parses inline `key=value` database overrides for
`DB_CONFIG`/`DB_CREATE`/`DATABASE`/`RESET_DB`.

- **Key symbols:** `Config`, `DatabaseConfig`, `DatabaseOverrides`; `defaultConfig`, `loadConfig`,
  `assignConfigValue` (`[server]`/`[database]`/`[tuning]` sections), `applyEnvOverrides`, `normalize`,
  `mergeDatabaseConfig`, `mergeDatabaseOverrides`, `parseDatabaseTarget`, `validateDatabaseName`;
  the per-database settings file (`databaseSettingsFile`, `loadDatabaseSettings`,
  `saveDatabaseSettings`, `renderDatabaseOverrides`, `databaseSettingTokens`, `databaseSettingMap`).
- **Config keys** (`config.ini`): `[server] listen_addr, data_dir, export_dir, default_database,
  keepalive_seconds|tcp_keepalive_seconds,
  graph_cache_global_capacity|graph_cache_total_capacity`; `[database] pair_bytes|pair_index_bytes,
  sharded_key_slots, key_slot_bits, payload_cache_entries, payload_cache_mb, payload_cache_bytes, adaptive_pair_index,
  packed_pair_nodes,
  graph_cache_enabled, graph_cache_sample, graph_cache_capacity, graph_cache_half_life,
  graph_cache_min_utility, graph_cache_budget, graph_cache_interval, graph_cache_page`;
  `[tuning] max_pair_tables, pair_list_max_bytes, pair_list_max_fill_percent`.
- **`<data_dir>/<db>/settings.ini`** holds the same keys for one database, written in the dialect the
  commands accept, and is applied on top of `[database]` at every open. It is deleted (not emptied)
  when a database ends up with no overrides, and it disappears with the directory on `RESET_DB` — the
  overrides recorded on the name are rewritten on the reopen that follows.
- **Common mistakes:** `normalize` clamps `pair_index_bytes` into `[1,2]` but maps `≤0`→**2** (not the
  `defaultConfig` value of 1); `key_slot_bits` is clamped to 1..16 and otherwise returns to 12. All
  env keys are enumerated in [Configuration reference](#configuration-reference). The global graph
  cache ceiling is an Engine/startup setting, not a per-database override and therefore never belongs
  in `<db>/settings.ini`.

#### [`src/database_config.go`](src/database_config.go)

Bridges persisted `DatabaseConfig` values to live database components. It converts the graph-cache
profile, persists `GRAPH_CACHE config` through the Engine callback (with a direct-`NewDatabase`
fallback), and applies only runtime-safe settings.

- **Key symbols:** `graphCacheConfigFromDatabaseConfig`, `graphCacheDatabaseOverrides`,
  `setSettingsPersister`, `persistDatabaseOverrides`, `applyHotDatabaseConfig`,
  `rememberGraphCacheConfig`.
- **Common mistakes:** do not copy trie geometry into the live `Database.settings` here. The pair
  marker is authoritative; geometry changes stay classified as `reset` until the database is rebuilt.

#### [`src/types.go`](src/types.go)

The on-disk format constants and the 5-byte value pointer. This is the wire format — see
[Critical contracts](#critical-implementation-contracts).

- **Key symbols:** size constants (`ValueLocationIndexSize`, `MainKeysEntrySize`,
  `EntriesPerValueTable`, `PairEntry*`, `PairTablePreallocatedSize`); flag bits (`FlagIsTerminal`,
  `FlagHasChild`, `FlagHasJump`, `FlagHidden`); the adaptive pair-node container constants
  (`PairFileMagic`, `PairFormatVersion`, `PairHeaderSize`, `PairModeList`, `PairModeDense`) and the
  per-database marker magic (`PairFormatFileMagic`, `PairFormatFileVersion`); `ValueLocationIndex`
  with `Encode`/`DecodeValueLocationIndex` (note: `TableID` is truncated to 24 bits on disk).
- **Common mistakes:** `Encode` returns 5 bytes packing a 3-byte table id + 2-byte entry id; do not
  assume a full 32-bit table id survives a round trip.

### Core storage engine

#### [`src/database.go`](src/database.go)

The heart of the engine (~4,000 lines). Owns the `Database` struct, the **central command router**
`ExecuteCommand`, the pair-trie insert/lookup/delete/scan/summary machinery, reducer orchestration,
and the glue handlers for prediction, cluster, and graph commands. Most feature work touches this file.

- **Router:** `ExecuteCommand` — resolves, in order, the micro-command registry
  ([`micro_command.go`](src/micro_command.go)), the alias table
  ([`command_alias.go`](src/command_alias.go)), then its own `switch` for everything not yet
  decomposed. The three together are the canonical command inventory; front-end
  `DATABASE`/`RESET_DB`/`EXIT` are outside all of them. `normalizeCommandResponse` runs on the way
  out and prefixes any response that opens with neither `SUCCESS`, `ERROR` nor `PENDING`.
- **Lifecycle / tables:** `NewDatabase` (creates `pairs/` + `pair_jumps/`, wires cache, file manager,
  scheduler, reducers, prediction store, and closes the main-key handle(s) on every failed initialization
  path), `Close`, `getValuesTable`, `getRecycleTable`, `getPairTable` (a `pagedIndex` lookup),
  `pairTableCache` (fd-bounded LRU of the `PairTable`s that own an open file, via
  `resolvePairTableLimit`; it evicts with `tryReleaseFile`, never a blocking release). Each open also creates a fresh private
  `graphQueryCursorKey` for authenticating bounded binding continuations; it is never persisted.
- **The fd margin is proportional, and that was the bug.** `resolvePairTableLimit` returns
  `max_pair_tables` when configured, else `soft - max(soft/8, 128)` clamped into
  `[minPairTableLimit, maxPairTableLimit]` (64 … 65536). Pair tables are not the process's only
  files — values, recycle, main-keys, the jump store, TCP sockets and the Go runtime all need
  descriptors — so the reserve has to scale with the limit. The old **fixed** `soft - 128` was sized
  for a 1024-fd Linux box and became pathological where the limit is high: on macOS
  (`RLIMIT_NOFILE` = `kern.maxfilesperproc` = 61440) it granted 61312 handles to pair tables alone
  and a heavy ingest died with `too many open files`. It now leaves 7 680 free there.
- **Do not widen the margin beyond what headroom needs, and keep `maxPairTableLimit` high.**
  Starving the handle cache costs far more than it saves, because `open(2)` becomes the dominant
  cost (the same trap already recorded for the jump store). Measured on image-sign-db, 12 images ×
  3600 constellations, macOS, soft limit 61440: an 8192 ceiling gave 13.3 s / 97.9 s / 156.9 s for
  the first three images and 2135 s overall, degrading as the corpus grew, against 4.0 s and 6.6 s
  at the full budget. Halving the budget (`soft/2` = 30720) still ran ~2× slower per image than the
  proportional margin at the same corpus size. `openFileWithReclaim` — not a wide margin — is what
  makes a generous budget safe.
- **Trie entry codec:** `entryHasTerminal/entryHasChild/entryHasJump/entryIsHidden`,
  `setEntryTerminal/setEntryChild/setEntryJump` — the bit-level accessors over an 11-byte entry.
- **Trie mutation:** `insertPairAt`, `insertThroughJump`, `splitJumpWithCommonPrefix`,
  `splitJumpIntoChild`, `insertSuffixWithContinuation`, `deletePairAt`, `deleteWithinJump`,
  `promoteChildToJump`, `collectSingleBranchPath`, `discardPairNodes` — the jump-node collapse/split
  logic. A replaced node or jump is erased only after the entry that stopped pointing to it; a split
  leaves the old jump record in place, since its id is never reused. All key walks
  pick their branch through `selectPairBranch`, and delete reports emptiness per **node**
  (`PairTable.IsEmpty`), never per entry. High regression density; see
  [Prefix overlaps](#pitfall-jump-nodes).
- **Scan / summary / reduce:** `PairScanWithOptions`, `PairSummaryWithOptions`, `handlePairReduce`,
  `reduceWithPayload`, `collectPairEntries`/`walkPairTable` (scan),
  `parallelSummarizePairEntries`/`walkPairSummary` (summary), prefix resolution
  (`resolveScanPrefix`/`resolveSummaryPrefix`, `selectPairBranch`, `readBranchEntry` — both take a
  lazy `pairWalkLabel`, never a pre-formatted string), ordered enumeration (`eachBranch`,
  `resolveBranch`), cursor helpers (`comparePrefixToCursor`, `nextCursorForPrefix`),
  accumulators, and the async reduce handlers.
- **The two walks are deliberately different.** A **scan** is ordered and sequential
  (`eachBranch` → smallest branch first) so it can stop as soon as the page is settled; a
  **summary** has to visit everything anyway, so it stays parallel, sizing its task queue on the
  branch fan-out and draining inline (`select` + `default`) when the queue is full — a blocking send
  there deadlocked `PAIR_SUMMARY` forever.
- **Handler glue:** `handlePredict*`, `handleCluster*`, `handleForkAssign`, `systemStatsResponse`,
  `buildForkTransferPayload`/`applyForkTransferPayload`, `parseFileCheckpointArgs`.
- **Depends on:** every other core file. **Tests:** [`benchmark_test.go`](src/benchmark_test.go)
  (edit/resize, throughput), [`graph_test.go`](src/graph_test.go) (via graph handlers).
- **Common mistakes:** `RECYCLE` and a standalone `CURSOR` command are **absent** from the switch
  despite [`README.md`](README.md) listing them — do not assume a command exists because a doc mentions
  it. Cursor continuation is positional: `PAIR_SCAN <prefix> <limit> <cursor>`.

#### [`src/commands.go`](src/commands.go)

The primitive KV + pair-mapping operations. `ExecuteCommand` reaches the erasures through the `DEL`
micro-command ([`micro_del.go`](src/micro_del.go)); the rest it calls directly.

- **Key functions:** `Insert`/`persistPayload` (size-partitioned write + recycle reuse), `Read`, `Edit`
  (relocates on size change), `Delete` (tombstone, then recycle the value slot *and* the key row,
  then invalidate the cache — the tombstone goes first so a half-failure leaks instead of
  double-allocating), `PairSet`,
  `PairSetHidden`, `PairGet`, `PairDel`, `PairPurge`/`PairPurgeWithOptions`/`purgePairEntries`
  (batched namespace wipe; the `WithOptions` form carries `DEL pairs … payloads=0`, which unlinks the
  names and leaves the values addressable by absolute key).
- **The "name + payload" composition lives here:** `getPairPayload`, `upsertPairPayload`,
  `deletePairAndPayload` — resolve/insert-or-edit/erase a trie name and the value behind it in one
  call. Graph records ([`graph.go`](src/graph.go), whose `graph*PairPayload` helpers are now thin
  wrappers) and record-table rows ([`record_table.go`](src/record_table.go)) both build on them; put a
  third consumer here too rather than re-implementing the upsert, whose subtlety is that an `Edit`
  keeps the absolute key even when the payload length changes.
- **Depends on:** [`tables.go`](src/tables.go), [`helpers.go`](src/helpers.go), [`cache.go`](src/cache.go).
- **Common mistakes:** `Insert` validates that a `INSERT:<n>` declared size matches the payload; the
  size partitions the value table, so a wrong size lands the payload in the wrong file.

#### [`src/tables.go`](src/tables.go)

The four on-disk table abstractions. Each maps a logical structure onto files (via
[`file_manager.go`](src/file_manager.go) for values/pairs).

- **Key types:** `MainKeysTable` (per-key metadata, striped locks, write-through `mainKeyPageCache`
  — see [`key_pages.go`](src/key_pages.go); `mainKeyHash` is the allocation-free FNV-1a of the stripes), `ValuesTable` (fixed-width blobs,
  async write loop), `RecycleTable` (LIFO tombstone stack per value size), `PairTable` (a single trie
  node in the adaptive LIST/DENSE container), `pairNodeEnv` (what all nodes of a database share: pack,
  view cache, file options), plus the `pairTableTracker` interface the fd-cache implements.
- **`ValuesTable` allocation:** `NewValuesTable` seeds `nextEntry` from the existing file (rounding a
  crash-truncated tail up so it is never overwritten); `ReserveEntry` advances that high-water mark
  atomically before `WriteAt` queues the payload.
- **`PairTable` key symbols:** `NewPairTable` (in a packed database it touches no file: the node loads
  on first use), `snapshot`/`loadViewLocked`/`publishLocked` (the current view), `sharedEntry` and
  `ReadEntry` (shared vs. copied; a missing branch is a zero entry, never `io.EOF`), `WriteEntry` →
  `writeListLocked` / `writeDenseLocked` / `densifyLocked`, `persistListLocked` (pack slot or own
  file), `listCapacityLocked`, `densePage` (256-entry pages, loaded one at a time), `eachEntry` /
  `eachViewEntry` / `PopulatedBranchIndices` (ordered iteration), `branchKeyWidth`, `IsEmpty`,
  `settle`, `remove`, `ReleaseFile`/`tryReleaseFile`.
- **Depends on:** [`file_manager.go`](src/file_manager.go), [`pair_pack.go`](src/pair_pack.go),
  [`pair_view.go`](src/pair_view.go). **Tests:** [`pair_pack_test.go`](src/pair_pack_test.go),
  [`pair_adaptive_test.go`](src/pair_adaptive_test.go); also exercised indirectly by
  [`benchmark_test.go`](src/benchmark_test.go).
- **Common mistakes:** the view survives fd eviction (only the `*ManagedFile` is released), so a node
  can be read with its file closed; do not reopen it to read. After a failed write the view is dropped
  and the node reloads from disk — keep that, the file may be half way. A removed node answers readers
  that still hold it as empty and refuses writes. Do not bulk-read a dense span with one `ReadAt` (see
  the sparse-file contract above).

#### [`src/key_pages.go`](src/key_pages.go)

Main-key rows in memory: `mainKeyPageCache` (`get`, `load`, `store`, `drop`), 2,048 pages for the main
file and 16 per sharded lane. Each slot has its own mutex and remembers the last page that asked for it
(`contender`); above 85% memory pressure no page is admitted.

#### [`src/pair_pack.go`](src/pair_pack.go)

The shared container: many trie nodes per file, addressed by arithmetic from the node id.

- **Key symbols:** `pairPackStore` (`load`, `store`, `markDense`, `remove`, `takeReusableID`,
  `saveFree`), `pairPackSlotHeader` (16 bytes: magic, class, key width, count, owner, slot),
  `segment`, `allocateSlot`/`releaseSlot`, `settleSlot`, `redirect`.
- **Files:** `pack0_*.bin` (256 B primary slots, one per node id), `pack1_*.bin` (1 KiB),
  `pack2_*.bin` (4 KiB), 16 MiB each; `pack.dat` (`"CHPA"`, growth-slot high-water marks, reserved in
  blocks like jump ids); `pack.free` (`"CHPR"`, free ids and slots, present only after a clean close).
- **Common mistakes:** a slot size that does not divide the sector breaks the "whole or not at all"
  guarantee. Never persist the free list while running, and never reuse an id freed by this process.

#### [`src/pair_convert.go`](src/pair_convert.go)

`PAIR_PACK`: moves an existing one-file-per-node trie into the shared container while the database serves.

- **Key symbols:** `convertPairNodes` → `pairConverter` (`run`, `copyNodes`/`copyChunk`/`copyNode`,
  `takeTouched`, `commitLocked`, `abort`), `pairNodeReader`/`readOwnPairNode` (a node read straight from its
  file), `densifyOwnPairFile` (a LIST body too long for a slot), `sweepPairFiles`/`removeStalePairFile`,
  `recoverPairConversion`/`resumePairSweep` (after an interruption), `writeFileDurable`,
  `microPairPack`, `preparePairPackJob`.
- **Common mistakes:** it moves nodes only — ids, jumps and values stay, so it reclaims nothing. It does not
  touch `settings.ini`: `DB_LIST` reports configured settings, `pairs/format.dat` the real layout.
- **Tests:** [`pair_convert_test.go`](src/pair_convert_test.go).

#### [`src/pair_build.go`](src/pair_build.go)

Builds a trie from sorted keys, bottom-up, writing each node and each jump exactly once.

- **Key symbols:** `pairTrieBuilder` (`add`, `finish`, `settle`, `putJump`, `writeNode`),
  `errPairKeysNotSorted`; `PairTable.fill` ([`tables.go`](src/tables.go)) writes a wide node directly in its
  final container.
- **Common mistakes:** only for an empty database nobody else sees. The result must be the trie insertion
  would have produced, up to ids: [`pair_build_test.go`](src/pair_build_test.go) compares the two.

#### [`src/pair_view.go`](src/pair_view.go)

Trie nodes in memory, read without locks.

- **Key symbols:** `pairNodeView` (immutable LIST body, or DENSE pages behind atomic pointers),
  `pagedIndex[T]` (sequential id → pointer; also used for the tables, the jump cache and the edge
  memo), `pairViewCache` (`charge`, `sweep`: byte budget with second-chance eviction),
  `pairNodeCacheBytesFromEnv`.
- **Common mistakes:** `sweep` runs with one node's `mu` held, so it may only `TryLock` the others.

#### [`src/helpers.go`](src/helpers.go)

Small value/key utilities used across the engine.

- **Key functions:** `parseValue` (plaintext or `x<hex>` prefix decoding — the shared input decoder for
  pair keys), `readValueSize`/`writeValueSize`, `loadHighestKey`/`nextKey`/`releaseKey` (main-keys
  bookkeeping), `getAvailableLocation` (recycle first, then `ValuesTable.ReserveEntry`).
- **Common mistakes:** `parseValue` is where `x…` hex keys are interpreted; any new command taking a
  binary prefix should reuse it rather than re-implementing hex handling.

#### [`src/text_unicode.go`](src/text_unicode.go)

Everything the server knows about Unicode.

- **Key symbols:** `protocolTrim`/`protocolFields` (ASCII separators only), `textCanonical` (NFC),
  `textWords` (the one tokenizer of the term index and of learned words: lower case, combining marks kept
  with their letter, soft hyphens and other invisible characters dropped), `textFold` (accents removed,
  `ß`→`ss`, `ł`→`l`; marks that make another letter, as in `й` or `が`, are kept), `textClip` (cut on a
  character boundary), `textValidName` (letters, marks and digits of any script plus given punctuation).
- **Common mistakes:** changing `textWords` or `textFold` changes what is stored, so it needs a term-index
  rebuild. Scripts written without spaces (Chinese, Japanese, Thai) give one word per run of letters.

#### [`src/cache.go`](src/cache.go)

Bounded LRU payload cache keyed by `<value_size, table_id, entry_id>`, sharded so concurrent reads
do not serialize: 16 shards from `payloadCacheShardThreshold` (4,096) entries up, one exact LRU below
it. Each shard owns an exact share of both ceilings (`distribute`), so the shard maxima sum to the
configured totals.

- **Key symbols:** `payloadCache` (an `atomic.Pointer` to the current `payloadCacheLayout`),
  `payloadCacheShard`, `newPayloadCacheFromConfig`, `Get`/`Add`/`Invalidate`, `Resize`/`Enabled`,
  `evictIfNeeded`, `Stats` (feeds `SYSTEM_STATS`; aggregates shards plus retired counters),
  `payloadCacheAdvisoryBypassBytes`, `cloneBytes`.
- **Resize:** with an unchanged shard count the shares are updated in place and the contents survive;
  crossing the threshold installs an empty layout (a cache losing its contents changes no answer).
- **Tests:** [`cache_test.go`](src/cache_test.go) covers copy isolation, bounded eviction,
  disable/re-enable, concurrent access while the limits change (`-race`), the sharded layout's exact
  shares and counters across a relayout, and the main-key pages of [`key_pages.go`](src/key_pages.go).
- **Common mistakes:** entries are copied in and out, except by `Shared`, whose slice belongs to the
  cache: do not retain or mutate it. Size
  budget is entries **and** bytes — both caps apply. The object stays non-nil while disabled so
  `DB_CONFIG` can re-enable it without racing a pointer replacement; use `Enabled`, not `nil`, for state.

#### [`src/pair_codec.go`](src/pair_codec.go)

Translates key bytes into trie branch indices for the configured stride.

- **Key symbols:** `pairBranchCodec`, `newPairBranchCodec(chunkBytes)`, `branchIndexFromChunk`,
  `decode`, `walkKey` (drives one branch per 1- or 2-byte chunk).
- **Common mistakes:** the codec encapsulates the `pair_index_bytes` stride; trie code should walk keys
  via `walkKey` instead of hand-rolling byte stepping, or 2-byte databases break.

#### [`src/pair_format.go`](src/pair_format.go)

Pins and persists a database's pair-trie container format in `pairs/format.dat`, and guards against
opening a legacy (headerless) directory.

- **Key symbols:** `pairFormat` (stride / adaptive / packed / listMaxBytes / listMaxFillPct),
  `resolvePairFormat` (marker wins
  if present, else derive from config and write it), `loadPairFormat`, `writePairFormat`,
  `pairDirHasTableFiles`.
- **Behavior:** the magic says which container is in use (`"CHPK"` shared pack, `"CHPF"` one file per
  node) and an unknown version is refused with `unsupported_pair_format_version`. A `pairs/` directory
  holding `*.table` or `pack*` files but **no** marker is refused with
  `incompatible_pair_format_rebuild_required` rather than silently misread — the operator rebuilds
  with `RESET_DB`. A fresh directory gets a marker written from config.
- **Common mistakes:** the marker is authoritative on reopen, so changing `pair_index_bytes` or
  `adaptive_pair_index` in `config.ini` does **not** affect an existing database (by design — the old
  behavior silently reinterpreted on-disk data). `RESET_DB <name> [pair_bytes=…] [adaptive_pair_index=…] [packed_pair_nodes=…]`
  adopts new settings on an empty database, `DB_IMPORT` on a rebuilt copy, and `PAIR_PACK` turns packing on
  in place.

#### [`src/key_format.go`](src/key_format.go)

Pins the main-key layout in `main_keys.format.dat` (`CHKS`, version, sharded flag, slot width, absolute
key width). `resolveKeyFormat` writes the marker for fresh and legacy-unsharded databases, refuses a
legacy `main_keys.table` when sharding is requested, and refuses any later flag/width mismatch.

- **Key symbols:** `keyFormat`, `resolveKeyFormat`, `loadKeyFormat`, `writeKeyFormat`,
  `absoluteKeyBits` (48), `defaultKeySlotBits` (12).
- **Common mistakes:** the roadmap's conceptual 64-bit split is not the on-disk contract. Pair
  terminals hold only six key bytes; widening that field requires a versioned pair migration.

#### [`src/key_slots.go`](src/key_slots.go)

The optional sharded main-key allocator and router. `shardedKeyStore.claimSlot` leases a random free
active lane and grows the active pool only under contention; a `mainKeySlot` owns its dense sequence
counter and recycle table. `mainKeyTableFor`/`readMainKeyEntry`/`writeMainKeyEntry` hide the physical
file choice from KV and graph callers. Main-key files use `ManagedFile`, so thousands of possible
lanes do not bypass the process fd budget.

- **Common mistakes:** a lease is single-holder and the counter belongs to the lane, never to a
  goroutine. Releasing a row must return its decoded sequence to that same lane's recycle file.

#### [`src/jump_store.go`](src/jump_store.go)

Persists jump nodes (collapsed unique suffixes) in `pair_jumps/jumps.bin` + `index.bin`, with legacy
`.jump` file back-fill.

Both files are opened **once** and held for the life of the database (`ensureJumpStoreLocked` is a
one-shot initialiser, `closeJumpStore` releases them from `Database.shutdown`), the append offset of
`jumps.bin` is tracked in memory rather than re-derived with a `Seek`, and resolved nodes are held in
a direct-mapped `jumpCache` (`defaultJumpCacheEntries` = 2^18 slots, atomic pointers, allocated in
pages as ids appear). Every fill and
mutation runs under `jumpMu` after the record is queued, which is what makes the cache coherent —
`writeJumpLocked` refreshes it and `deleteJump` drops the entry — so a hit takes no lock at all, and
only a miss serializes on `jumpMu`. `sharedJump` returns the cached node itself, read-only; `loadJump`
returns a clone for code that will change it.

- **Key symbols:** `jumpWriteBuffer`, `queueJumpLocked`, `flushJumps` (records first, then index slots in
  runs of consecutive ids), `JumpNode`, `jumpCache`, `createJump`, `sharedJump`, `loadJump`/`loadJumpFromIndexLocked`,
  `writeJump`, `deleteJump`, `ensureJumpStoreLocked`, `closeJumpStore`,
  `loadJumpFromLegacyFileLocked` (migration), `jumpLegacyFilesPresent`, `idToIndex`/`decodeJumpAt`.
- **`pair_jumps/next_id.dat` holds the reservation high-water, not "the next free id".**
  `getNewJumpID` hands out IDs from a block of `jumpIDReservationChunk` and persists the *end* of the
  block before returning the first id in it, so a crash can only burn IDs that were never used — it
  can never re-issue a live one. `pairs/next_id.dat` works the same way for pair tables
  (`getNewPairTableID`, `pairTableIDReservationChunk`). Reading either file as a live allocation count
  now under-reports by up to one chunk.
- **Common mistakes:** the single-file store replaced a millions-of-inodes `.jump`-per-file scheme;
  don't reintroduce per-node files. Do not go back to opening `jumps.bin`/`index.bin` per call
  either: with a handle-per-operation, `open(2)` was **53% of total CPU** on a graph-edge ingest and a
  `GRAPH_EDGE_SET_BATCH` cost 19.4 ms/edge against 0.54 ms/edge once the handles were kept
  (4 000 edges, `CHEETAH_GRAPH_TERM_INDEX=0`, macOS/APFS). Nor should the per-allocation counter write
  come back: it was a full `os.WriteFile` for every new jump.

#### [`src/file_manager.go`](src/file_manager.go)

The managed file layer: sector-cached, flush-queued IO shared by all value/pair tables, with global
memory-pressure eviction, an fd cap, and a checkpoint controller.

- **Key symbols:** `FileManager` (flush worker pool sized by `CHEETAH_FLUSH_WORKERS`/CPU, policy loop,
  fd limiter, `ForceCheckpoint`), `ManagedFile` (`ReadAt`/`WriteAt` over a `sectorEntry` cache,
  `storeInSector`, `readThrough`, `flushRange`, `queueFlush`, idle handle close/reopen), `acquireHandle`/`syncHandle` (the only ways
  to touch `ManagedFile.file`), `cachePolicyConfig` + `loadCachePolicyFromEnv` (the `CHEETAH_CACHE_*`
  knobs).
- **Write barrier:** `ManagedFileOptions.BeforeWrite` runs before every disk write of the file, flushes
  included; an error stops the write and keeps the data dirty.
- **Creation and the lease:** `ensureFileExists` creates with one exclusive open and keeps the
  descriptor (`Created()`); `acquireHandle` returns a `handleLease` *value* whose `release` drops the
  pin — the closure it used to return was a heap allocation on every IO. `openFileWithReclaimFlags`
  gives the exclusive open the same `EMFILE` recovery as an ordinary one.
- **Handle contract:** `ManagedFile.file` is guarded by `handleMu` (a `sync.RWMutex`). Every read or
  write pins it through `acquireHandle`, which opens the file if needed and keeps the lock held until
  the returned release func runs; `closeHandle`/`forceCloseHandle` take the write lock, so a
  concurrent idle close, fd-cap eviction, or `FILE_CHECKPOINT close_handles` can no longer swap the
  descriptor mid-IO. Never read the field directly — pass the `*os.File` down (`readWithCache`,
  `writeWithCache`, `getSector`, `ensureSector` all take it as a parameter) and fsync via
  `syncHandle`. Lock order is `handleMu` → `cacheMu`/`pendingMu`, never the reverse.
- **`open` survives descriptor exhaustion.** The fd cap is enforced asynchronously and only evicts
  handles at `refCount == 0`, so a burst of opens can still reach the kernel limit. Every open goes
  through `openFileWithReclaim`, which on `EMFILE`/`ENFILE` (`isFileDescriptorExhaustion`) closes
  idle handles and retries — up to `handleReclaimAttempts` rounds. Without it the error surfaced at
  the client as `pair_set_failed` and the write was lost. **`reclaimHandles` must use
  `tryCloseIdleHandle` (a `TryLock`), never a blocking `closeHandle`**: the caller already holds one
  file's `handleMu`, so two concurrent opens evicting each other with blocking locks would deadlock.
  It also skips the `keep` file for the same reason. Best-effort eviction is the point — a busy file
  is skipped, not waited on.
- **Sector contract:** `cacheMu` guards the sector *map* and the `dirty` flag; the *contents* of a
  `sectorEntry` are guarded by its own `dataMu`, because two `cacheMu` read locks do not exclude each
  other — two writers to one sector, or a writer against the flusher's copy, would race. Go through
  `sectorEntry.readInto`/`writeFrom`/`clone` rather than touching `entry.data` directly, and do not
  nil out `data` on eviction: dropping the entry from the map is enough, and a reader may still hold
  the pointer.
- **Dirty contract:** `storeInSector` copies the bytes *and* marks the sector dirty in one step under
  `cacheMu`; apart, an eviction in between recreated the sector full of zeros. A flush declares a sector
  clean only if its `version` is still the one it copied, holds the entry's `flushMu` across the
  `pwrite` so an older copy cannot land last, and drops the queue reservation *before* copying so a
  write that arrives meanwhile books its own flush. Eviction never picks a dirty sector nor the one
  just loaded for the caller.
- **Switch contract:** `SetCacheEnabled` (reached by `FILE_CHECKPOINT DROP_CACHE`) holds `directMu` for the
  whole switch, and IO that bypasses the cache enters through `enterDirect`, which takes its read side.
  Without that, a direct write landing before the last flush was overwritten by the older cached sector, and
  a direct read missed what only the cache held. Take `directMu` before `handleMu`; cached IO never takes it.
  A sector is admitted only while the cache is on (`admitSector`).
- **Common mistakes:** this is the only correct path to the backing files; bypassing it drops dirty
  data and defeats the fd cap that prevents "too many open files".

#### [`src/fd_limit_unix.go`](src/fd_limit_unix.go) / [`src/fd_limit_windows.go`](src/fd_limit_windows.go)

Build-tagged `fileDescriptorSoftLimit()` used to derive the default open-`PairTable` cap. Unix reads
`RLIMIT_NOFILE`; Windows returns a safe constant. Edit the pair whose platform you target.

- **The soft limit is not a budget.** It is the whole process's allowance; `resolvePairTableLimit`
  takes half of it and caps the result. Do not reintroduce a fixed subtraction — see the
  [`database.go`](src/database.go) entry above. Covered by
  [`fd_budget_test.go`](src/fd_budget_test.go).

### One-file export and import

#### [`src/database_transfer.go`](src/database_transfer.go)

The command half of `DB_EXPORT`/`DB_IMPORT`: arguments, file names, and the swap of a finished copy into the
registry.

- **Key symbols:** `parseTransferRequest`, `validateExportFileName` (a plain name, never a path),
  `Config.exportDir`, `Engine.prepareTransfer` (shared by the direct and the `JOB` form),
  `claimTransfer` (one transfer per name and per file), `exportDatabase`, `importDatabase`,
  `adoptDatabase`, `finishAdoption`.
- **Common mistakes:** a job lives in the database it was submitted to, so a job may not replace that one
  (`job_database_cannot_be_replaced`).

#### [`src/database_export.go`](src/database_export.go)

Writes the file: header, then blocks (`info`, `file`, `values`, `pairs`, `end`), each with sequence number,
CRC-32C and optional deflate. Written to `<file>.partial`, synced, renamed.

- **Key symbols:** `exportTo` (holds `writeGate` for the whole read phase), `exportContent`, `exportFiles`
  (settings, numeric profiles, record schemas, prediction tables), `keyLanes`/`eachRow`, `eachPairSorted`,
  `runOrdered` (parallel work, ordered output), `errDatabaseClosing`.
- **Common mistakes:** `cluster_topology.json` is left out on purpose — it describes machines, not data. A
  pair whose value was deleted is exported as it is, still dangling.

#### [`src/database_import.go`](src/database_import.go)

Reads it back: `databaseImporter` (`apply`, `writeFile`, `writeValues`, `writePairs`, `openDatabase`),
`readExportBlocks`, `openExportBlock`, `valueFileWriter` (dense value files and main-key rows), `syncTree`.

- **Common mistakes:** nothing in the file is trusted: lengths, names, order and totals are checked before
  use, with `damaged_export_file` as the answer. Geometry is resolved as command settings > exported
  `settings.ini` > exported stride; key slots come from the file only.
- **Tests:** [`database_transfer_test.go`](src/database_transfer_test.go).

### Reducers and async jobs

#### [`src/reducers.go`](src/reducers.go)

The reducer registry and the graph-specific reducers.

- **Key symbols:** `ReducerRegistry` (`Register`/`Resolve`), `registerDefaultReducers` (maps
  `counts/count/probabilities/probs/backoffs/continuations` to the inline-payload reducer and
  `degree/triangle/pagerank_seed` to graph reducers), `reduceGraphDegree`, `reduceGraphTriangles`,
  `reduceGraphPageRankSeeds`, `decodeGraphAdjacencyEntry`.
- **Tests:** [`TestGraphReducersDegreeTriangleAndPageRankSeed`](src/graph_test.go).
- **Common mistakes:** register new modes here; the count/prob/continuation reducers are payload
  pass-throughs (they stream the stored bytes) — the *meaning* of those bytes is a client contract.

#### [`src/jobs.go`](src/jobs.go)

The **single** in-memory job manager, replacing `reduce_jobs.go` and `predict_jobs.go` (both deleted).
A `microJob` carries state, `completed`/`total`, named counters, submit-time metadata and a
*structured* result (`[]microField`), so one manager serves every async family. Jobs are
process-local and not persisted.

- **Key symbols:** `microJobState`, `microJob` (`markRunning`/`markFailed`/`markCompleted`/
  `setProgress`/`advance`/`appendPartial`/`partialsFrom`/`snapshot`), `microJobSnapshot`
  (`progressPercent`, `counterFields`, `Available`), `microJobManager`
  (`newJob`/`getJob`/`deleteJob`), `jobTask`, `jobCommand`, `jobCommandRegistry`,
  `registerDefaultJobCommands` (`PAIR_REDUCE`, `PREDICT_INHERIT_BATCH`, `BATCH`, `GRAPH_RECALL`,
  `PAIR_PACK`, `DB_EXPORT`, `DB_IMPORT`),
  `Database.submitJob`.
- **Common mistakes:** job ids stay `<kind>_<n>` with the sequence kept **per kind**
  (`reduce_1`, `predict_inherit_1`, `graph_recall_1`) — a shared counter would renumber ids a client
  may have stored. The id returned by any submit works with the generic `JOB status id=` / `fetch`
  surface even when a family-specific alias created it.
  `jobTask.Counters` must list every counter an alias renders, or a poll arriving before the first
  progress callback prints an empty field where the legacy line printed `0`.

#### [`src/micro_command.go`](src/micro_command.go)

The micro-command core: `microResponse` (a status plus ordered `key=value` fields, kept structured
until the dispatcher boundary so an alias formatter can read it by name), `microArgs`
(`Target`/`Rest`/`Params`), the handler registry, and the byte-value codec of the micro dialect.

- **Key symbols:** `microField`/`mf`/`mfi`/`mfu`, `microResponse` (`Render`/`Get`/`Has`/`IsError`),
  `microOK`/`microFail`/`microFailf`/`microPending`/`microSilent`, `microHandler`, `microCall`,
  `microCommandRegistry`, `ensureCommandRegistries` (the one-time `sync.Once` that builds all three
  package-level tables), `registerDefaultMicroCommands` (`ALIAS`, `BATCH`, `DEL`, `GRAPH_CACHE`,
  `GRAPH_WORDS`, `JOB`, `PAIR_PACK`, `RECORD`), `splitMicroArgs`,
  `microParseBytes`/`microEncodeBytes`, `Database.executeMicroCommand`.
- **Common mistakes:** `microSilent()` (empty `Status`) is the "only an error to propagate" case and
  renders as the empty string — do not confuse it with `microFail`. `microEncodeBytes` always emits
  `x<hex>`: the micro dialect splits tokens on whitespace, so a pair key containing a space or
  starting with `x` survives only in hex.

#### [`src/batch.go`](src/batch.go)

The `BATCH` micro-command: the general "run this command N times" envelope, and the only one that
should exist. It builds one command line per item and passes each to `ExecuteCommand`, so it has no
knowledge of the commands it runs and never needs editing when one is added.

- **Key symbols:** `microBatch` (the verb), `parseBatchRequest` (the single parser, shared by the
  inline and job paths), `batchRenderItem`/`batchRenderObjectItem`/`batchRenderArrayItem`/
  `batchRenderScalar` (the three item shapes), `Database.runBatch`, `executeBatchLine`,
  `batchResponseFields`, `batchEncodeResults`, `submitBatchJob`, `prepareBatchJob`;
  `batchMaxItems` (10 000), `batchReservedParams`, `batchForbiddenTargets`.
- **Item shapes:** a JSON string is a raw argument line, a JSON array is positional arguments joined
  with a space, a JSON object is the `key=value` dialect layered over the *shared* modifiers (any
  `key=value` on the `BATCH` line that is not one of its own). Only object items inherit the shared
  ones — a raw line carries its own arguments and merging into it would be guesswork.
- **Sequential on purpose.** The cost this command removes is the round trip, not the lock, and
  running items in parallel would change the order two writes to one key are applied in.
- **`results=1` is the default**, because a `BATCH` of reads is useless without them. The array is
  positionally aligned with the items and holds `null` where an item never ran. A response line that
  is not valid UTF-8 (only `READ` of a binary payload) would be corrupted by `encoding/json`, so
  `batchEncodeResults` switches the whole array to base64 and declares `results_encoding=base64`;
  `JOB results` uses the same helper for the same reason.
- **Common mistakes:** `splitMicroArgs` lower-cases the target, so `parseBatchRequest` must upper it
  back. `first_error` is `item_<n>:<reason>` with no space — `sanitizeResponseToken` would turn one
  into an underscore.

#### [`src/micro_del.go`](src/micro_del.go)

The `DEL` micro-command — one erasure verb with the scope in the arguments (`DEL values key=`,
`DEL pairs key=`/`prefix=`, `DEL graph node=`/`from=`+`to=`, `DEL graph_cache scope=`,
`DEL graph_words word=`/`concept=`/`all=1`, `DEL records table=`+`key=`/`drop=1`).

- **Key symbols:** `microDel`, `microDelValues`, `microDelPairs`, `microDelGraph`,
  `microDelGraphNode`, `microDelGraphEdge`, `microDelRecords`, `microRawResponse`; the
  `graph_cache` target is implemented in [`micro_graph_cache.go`](src/micro_graph_cache.go)
  (`microDelGraphCache`) and `graph_words` in [`micro_graph_words.go`](src/micro_graph_words.go)
  (`microDelGraphWords`); both are only dispatched here.
- **Common mistakes:** its error tokens are deliberately the *same words* the legacy commands used
  (`not_found`, `already_deleted`, `node_not_found`), which is what lets the aliases pass errors
  through unformatted. `RESET_DB` is not a `DEL` target — it is front-end scoped.

#### [`src/micro_job.go`](src/micro_job.go)

The `JOB` micro-command (`submit`/`status`/`fetch`/`results`) plus the three commands whose `Prepare`
lives here (`BATCH`'s is in [`batch.go`](src/batch.go)).

- **Key symbols:** `microJobCommand`, `microJobSubmit`/`microJobStatus`/`microJobFetch`/
  `microJobResults`, `jobResultsMaxPage`, `jobCommandLine`, `jobProgressFields`,
  `preparePairReduceJob`, `preparePredictInheritJob`, `prepareGraphRecallJob`, `sanitizeJobError`,
  `microRawError`.
- **Common mistakes:** `JOB status` must **not** fail on a failed job (it reports `state=failed` plus
  `error=`), because `PAIR_REDUCE_STATUS` answered `SUCCESS` there while `PREDICT_INHERIT_STATUS`
  answered `ERROR,job_failed:`; `JOB fetch` is the one that errors, which is what both legacy fetches
  did. `Prepare` runs synchronously so a bad argument answers with an error instead of a job that
  fails on its own. A recall job with no `budget=` intentionally raises the default from 4 096 to
  the bounded maximum 262 144; an explicit budget must not be replaced.

#### [`src/command_alias.go`](src/command_alias.go)

The compatibility half: every historical name re-expressed as an argument rewriter plus a response
formatter, registered at startup in one table.

- **Key symbols:** `commandAlias` (`Rewrite`/`Format`/`ErrorTokens`), `commandAliasRegistry`,
  `Database.executeCommandAlias`, `registerDefaultCommandAliases`, `registerDeleteAliases`,
  `registerJobAliases`, `jobSubmitCall`, `jobLookupCall`, `dropField`.
- **Common mistakes:** the formatter must reproduce the legacy line **byte for byte** — response
  field names are a wire contract read positionally by some clients. Legacy-dialect validation
  belongs in `Rewrite` (that is where the old error wordings and the positional forms live), not in
  the micro-command. Errors pass through unformatted except for the `ErrorTokens` remapping, which
  exists because `JOB` says `job_not_found` where the two trios said `reduce_job_not_found` /
  `predict_inherit_job_not_found`. `GRAPH_RECALL_ASYNC/_STATUS/_FETCH` are newer convenience aliases,
  so they keep the generic error tokens and the `graph_recall_<n>` id.

### Prediction tables

#### [`src/prediction_table.go`](src/prediction_table.go)

The matrix-prediction engine (~1,800 lines): fixed-byte `CHPREDTB` table format, context-matrix
evaluation/training, and the simulated GPU merge path.

- **Key symbols:** `PredictionTable`, `ContextMatrix`, `PredictionEntry`/`PredictionValue`/
  `ContextWeight`; `loadBinaryLocked`/`persistLocked`/`loadLegacyJSONLocked` (format + migration);
  `SetPrediction`, `Evaluate`, `Train` (forward/backward weight update), `InheritValue`,
  `ApplyContextAdjustment`; `deepenContextMatrix` + the `vector*` helpers (mean/variance/RMS/tanh
  derived layers, gated by `CHEETAH_PREDICT_DEEPEN`); `pruneEntryContextWeights` (drops negligible
  weights, threshold `CHEETAH_PREDICT_PURGE_THRESHOLD`); async flush worker
  (`CHEETAH_PREDICT_FLUSH_MILLIS`).
- **Common mistakes:** on-disk tables are binary; JSON only appears on the wire. Context matrices and
  window specs cross the protocol as base64-encoded JSON.

#### [`src/prediction_manager.go`](src/prediction_manager.go)

Per-database registry of named prediction tables, sanitizing table names into
`prediction_<name>.table` paths.

- **Key symbols:** `PredictionManager`, `Get` (open-or-create), `GetExisting` (optional read without
  creating an empty table), `tablePaths`, `sanitizeTableName` (regex only for a name that needs it),
  `ListTables`, `Close`, `ensureOnDiskLocked` (the one-time name index), `ensureTablesLocked` (opens
  every listed table, for `ListTables` only).
- **Names:** letters of any script are kept. They used to become `_`, so `città` and `cittè` shared one
  file; `resolveTableNameLocked` still answers from such a file when the new name does not exist.
- **Common mistakes:** the `onDisk` index is authoritative only because this manager is the sole
  writer of `prediction_*` files. A new path that creates one (a fork transfer writing files
  directly, say) must go through `Get` or add the name, or `GetExisting` will report it missing.

### Graph store

#### [`src/graph.go`](src/graph.go)

Property-graph storage and the multihop `GRAPH_QUERY` traversal over four reserved trie namespaces
plus a property index.

- **Key symbols:** namespace prefix constants (`graphNodePrefix … graphEdgeIndexPrefix`), records
  `GraphNodeRecord`/`GraphReferenceSentence`/`GraphEdgeRecord`; command handlers `handleGraphNodeSet/Get/Del`
  (`GRAPH_NODE_GET ids=a,b,…` → `handleGraphNodeGetBatch`: up to `graphNodeGetMaxIDs` = 256 distinct ids
  per call, records in request order plus the `missing` ids),
  `handleGraphEdgeSet`, `handleGraphEdgeSetBatch`, `handleGraphNeighbors`, `handleGraphDegree`,
  `handleGraphNeighborTypes`, `handleGraphQuery`; query plan `graphQueryPlan`,
  `executeGraphQueryMultiHop` (bounded HOPS + BRANCH_LIMIT + COST_LIMIT + BUDGET),
  and property-index maintenance. Parallel edges to one next node consume one expansion
  slot per state. The cheapest continuation wins. The final typed hop seeks a bound destination
  directly. The single-hop relational engine lives in `graph_query*.go`.
  Re-writing an edge touches only what changed: `graphEnsurePairPayload` writes an adjacency or index
  row when it is missing or different, `graphDropStalePropertyIndexes` erases only the values the new
  record no longer has, and `graphEdgeMemo` keeps recently decoded edges.
- **Tests:** [`graph_test.go`](src/graph_test.go) — lifecycle, batched node reads, parser rules, batch upsert, multi-hop
  bounds/cost, reverse single hop, filtered cursor pagination on both strides, property secondary index.
- **Common mistakes:** the left node of a `MATCH` must be ID-anchored; wildcard-left queries are
  intentionally rejected to keep execution index-backed. Reverse queries keep that anchor on the left
  and flip the arrow (`(id='x')<-[:t]-(*)`), which means **every direction-dependent branch must
  mirror both endpoints** — see [direction mirroring](#pitfall-graph-direction).

#### [`src/graph_lookup.go`](src/graph_lookup.go)

Per-database, lazily allocated, direct-mapped tables with atomic publication. `graphAdjacencyPage`
keeps up to 4,096 complete neighbourhoods (including misses), each at most 64 rows and 4 KiB
of key bytes. It resumes after the cursor by binary search. `graphEdgeKey` keeps up to 16,384
edge names of up to 512 bytes and their absolute keys. Larger inputs use the trie. Admission
pauses at 85% memory pressure. A changed binding invalidates its first-byte bucket. Collisions
only evict. The tables start empty on reopen and are independent of learned associations.
`graphAdjacentEdge` in [`graph.go`](src/graph.go) checks the exact incoming or outgoing key
before queries, recall, neighbour reads, weighted sums and cascade deletion follow a reference.
Page and row budgets still apply on hits. Degree counts include all adjacency rows.

#### [`src/graph_query.go`](src/graph_query.go), [`src/graph_query_parse.go`](src/graph_query_parse.go), [`src/graph_query_expr.go`](src/graph_query_expr.go), [`src/graph_query_cache.go`](src/graph_query_cache.go)

SQL-like graph queries over bound adjacency prefixes. `parseGraphQuery` compiles MATCH, endpoint
JOINs, relationship INCLUDE/EXCLUDE, boolean WHERE, GROUP BY, JSON field projection and bounds;
aliased field selections, global DISTINCT and exact COUNT/MIN/MAX extend RETURN.
`graphQueryExecution.scan` streams one page of references and one decoded edge at a time;
Adjacency references are checked against each authoritative edge before use.
`ready` pushes predicates whose join endpoints are already bound, and `expand` performs bounded
nested index joins. It never builds a graph-wide property candidate map. The maintained
`graph/idx/` equality rows remain compatible but are not scanned into RAM by GRAPH_QUERY.

- **Language:** `= != <> < <= > >=`, IN/NOT IN, IS [NOT] NULL, NOT/AND/OR/parentheses;
  edge fields plus endpoint labels/properties; string ordering is bytewise. Properties are case-sensitive.
  Missing properties retain the historical literal `!=` behavior; filters use boolean rather than SQL null logic.
  Explicit RHS `@join1.to.id` resolves a bound scalar with strict JSON types; missing/null operands
  compare false. Bare field-looking RHS text stays a literal; unbound references are rejected.
  JOIN `(to)-[:type]->(*)` binds `join1`; later patterns can start at `(join1.to)` and predicates use
  `join1.edge.weight` / `join1.to.id`. INCLUDE/EXCLUDE test existence without multiplying rows.
  `RETURN rows` emits `{edge,join1,...}`. GROUP BY implies RETURN groups and aggregates count and
  base-edge weight sum/min/max/avg across all filtered joined rows before LIMIT.
  INCLUDE FIELDS / EXCLUDE FIELDS project returned edge/path/row JSON using its own dotted paths.
- **Bounds:** default BUDGET 16,384, max 1,048,576 work units across the request; a page seek,
  adjacency row, node hydration and matched single-hop row each charge a unit. 128-reference pages
  shrink to 32 under memory pressure. Node memo cap 64; multihop frontier cap 4,096; retained row
  JSON cap 8 MiB. GROUP BY caps 2,048 groups and 1 MiB encoded keys and returns an error on overflow
  or exhausted work, never a partial aggregate. Query text cap 64 KiB, 8 associations, 32 group/
  projection fields, 128 IN members, 32 nested expression levels.
- **Paging:** ordinary single-hop WHERE / relationship filters / JSON projections preserve consumed-row
  cursors. JOIN and selected bindings return authenticated full-path continuations plus explicit
  `complete=true|false`. A lookahead distinguishes exact exhaustion from LIMIT. GROUP BY and exact
  aggregate expressions reject cursors. Relational clauses / selected bindings require HOPS 1.
  Plain multihop keeps its existing terminal-edge semantics.
- **Cache:** only repeated expensive relationship existence checks are eligible. A fixed 64-slot
  history gates sampled admission; the first observation and cheap point probes create no rows.
  Yes/no memos use the existing fixed-byte query-cache codec under `\x07gc:q/sql-exists-v1-…`,
  including negative results, with the epoch captured **before** the scan. They share capacity,
  class feedback, decay, counter compression and background pruning with recall convergences.
  CACHE off bypasses them; graph_cache_enabled and the existing GRAPH_CACHE/DEL controls apply.
- **Tests:** [`graph_query_test.go`](src/graph_query_test.go), existing [`graph_test.go`](src/graph_test.go)
  and [`graph_uncertainty_test.go`](src/graph_uncertainty_test.go); both client query wrappers pass
  clauses through and decode RETURN groups/rows without a second grammar. Python preserves spaces
  inside quoted literals. Both wrappers require one command line.

#### [`src/graph_query_cursor.go`](src/graph_query_cursor.go), [`src/graph_query_bindings.go`](src/graph_query_bindings.go), [`src/graph_query_select.go`](src/graph_query_select.go)

Generic binding operators needed by the GrailQA conversion study, behind the existing GRAPH_QUERY
handler. The streaming walker retains one adjacency key per MATCH/JOIN depth; resumption reloads
saved ancestors, skips the emitted binding, then seeks after each nested key. The last emitted path
is retained while one extra matching row determines `complete=true|false`. Existing edge/path/row
projection uses the same `bindingValue` formatter in both legacy and joined execution.

- `RETURN [DISTINCT] field AS alias[,...]` returns `return=values` with an array of aliased objects;
  endpoint property fields hydrate nodes, absent fields become null. DISTINCT exhausts input before
  paging deterministically sorted JSON keys and recomputes the bounded set for each page.
- `COUNT(*)`, `COUNT([DISTINCT] field)`, `MIN(field)` / `MAX(field)` return `return=aggregate`, one
  object, complete input or an error. LIMIT never truncates aggregate input. Null/missing fields
  are skipped; empty counts are zero and extrema null. MIN/MAX require uniformly float64 numeric
  or uniformly bytewise string values; JSON types remain distinct. These are generic operators,
  not RDF numeric/temporal evaluation or SPARQL subqueries. Aggregates cannot mix ordinary fields
  or GROUP BY; the old count and group modes retain their meanings.
- DISTINCT state is shared across aggregate selections, capped at 65,536 entries / 8 MiB; overflow
  and exhausted BUDGET are errors. Selection width is 32. No graph-wide candidate map or persistent
  query-state store is introduced.
- Continuations carry query fingerprint, graph epoch and full path (or a global-distinct output
  offset), authenticated using a random per-open-database key owned by `Database`. Decoded tokens
  cap at 24 KiB. LIMIT/BUDGET/CACHE may change; different queries, handles, graph mutations or
  modified tokens are rejected. An observed epoch change during execution fails the request. This
  is an invalidation guard, not a cross-request/concurrent snapshot; exact evaluation uses a
  quiescent graph. Both binders expose optional completion and pass tokens back verbatim.
- Tests: [`graph_query_conversion_test.go`](src/graph_query_conversion_test.go), plus text/binary
  parity in [`graph_query_test.go`](src/graph_query_test.go).

#### [`src/graph_recall.go`](src/graph_recall.go)

Associative recall — the "hippocampus" path. Turns a handful of terms into the whole neighbourhood
worth exploring, ranked, with the evidence for each item, so a model can pick instead of guessing the
next query.

- **Key symbols:** the reserved term-index namespace `graphTermIndexPrefix` (`\x05gt:`) with
  `graphTermPairKey`/`graphTermScanPrefix`/`graphNodeIndexTokens`/`graphSyncNodeTerms`/
  `graphDropNodeTerms`/`graphEnsureTermEntry`/`graphTermCandidates`/`graphRebuildTermIndex`; lexical
  helpers `graphRecallTokens`/`graphRecallTokenSet`; weighted/fuzzy metadata lives
  in [`graph_term_index.go`](src/graph_term_index.go); scoring
  `graphRecallAffinity` (weight × confidence), `graphRecallNoisyOr`, `graphRecallNovelty`,
  `graphRecallFanFactor` (hub damping), `graphSimilarContext` (rarity, direction and relation
  overlap). Candidate discovery reverses direction at the shared peer and discounts mismatched
  relations before the hydration cap. For context score s, two or more shared directed relation
  types add s × (1 − s) × (intersection − 1)/(union − 1). Types alone give zero. Option
  parsing `graphParseRecallOptions`/`graphParseRecallExpansion`/`graphRecallResolveSynonymTypes`/
  `(*graphRecallOptions).applyTypeFilter`; seed resolution `graphResolveRecallSeeds`/
  `graphResolveRecallTerm`/`graphSynonymsOf`; traversal `graphRecallLinks`, `graphRecallSpread`,
  `(*graphRecallRun).touch`/`path`/`associations`; bounded sentence hydration
  `graphHydrateAssociationEvidence` (node references + episodic `edge.props.src`); shared execution
  `executeGraphRecall`/`graphRecallResponseFields`; adaptive decay is prepared by
  `graphPrepareRecallDecay` in [`graph_decay.go`](src/graph_decay.go); handlers `handleGraphRecall`,
  `handleGraphSimilar`
  (with `graphSimilarMatches`), `handleGraphTermIndex`.
- **Cache hooks:** `graphRecallInjectCache` puts remembered shortcuts into the frontier *alongside the
  seeds* (a link that had cost three hops now costs zero and the spread restarts from there with the
  budget intact), `graphCacheStore.observeRun` writes back what the run discovered, and
  `graphRecallResponseFields` is the single structured formatter used by sync, job and a
  `cache=serve` answer — see [`graph_cache.go`](src/graph_cache.go).
- **Depends on:** [`graph.go`](src/graph.go) (adjacency scan, node/edge records, pair-payload helpers)
  and [`graph_uncertainty.go`](src/graph_uncertainty.go) (`graphEffectiveConfidence`/`Modality`, and the
  modality scale, which `precision=` reuses so `precision=probable` means 0.75).
  **Tests:** [`graph_recall_test.go`](src/graph_recall_test.go),
  [`graph_cache_test.go`](src/graph_cache_test.go), [`graph_decay_test.go`](src/graph_decay_test.go).
- **Common mistakes:** activation is combined across seeds with **noisy-OR**, so a node can pass
  `precision` even when no single seed reaches it — the frontier is therefore pruned at
  `precision / seeds` (floored at `graphRecallMinActivation`), never at `precision`; tightening that
  cut silently drops convergences. Judge a ranking change with
  [`graph_quality_bench_test.go`](src/graph_quality_bench_test.go), not by eye: several plausible ideas
  (dropping the unmatched-word penalty, reading four times more of a hub, rarity alone for similarity)
  measured worse or not worth their cost. `distance` is **conceptual depth** (synonym hops cost a hop but no
  depth), which is not the `hops` reported per source. Traversal never hydrates node records — labels
  are read only for the items that survive the limit. When equal activations compete for the one
  displayed `via`, choose the lexical seed; map iteration must not make identical recalls differ.

`graphNodeIndexTokens` also indexes scalar strings and string arrays under
`props.name`, `title`, `aliases`, and `terms`. Property vocabulary has a separate
20-token allowance, independent of historical id/label/reference capacity, with
at most 16 values per field and 2048 bytes per value. Unknown properties are not
searched. Writes, updates, deletion and rebuild all use the same token extractor;
old data needs a term-index rebuild to gain these derived rows. No on-disk payload
format changed. `graphSynonymsOf` now ranks/deduplicates peers by edge weight times
effective confidence and returns at most `seed_limit` peers; seed expansion applies
that affinity and the synonym decay. Zero-affinity aliases never seed a recall.
Regression tests: `TestGraphLexicalPropertiesCorrelateOpaqueIDsAndTrackUpdates` and
`TestGraphSynonymSeedExpansionHonorsConfidenceAndWeight` in `graph_recall_test.go`.

#### [`src/graph_suggest.go`](src/graph_suggest.go)

`GRAPH_SUGGEST`: facts a node probably has. The 32 most similar nodes (`peers=`, as in `GRAPH_SIMILAR
by=context`) vote with their own links; what they have and the node lacks is proposed, scored by the
noisy-OR of similarity × weight × confidence, with `support`, a sample of `peers` and `existing`, how
many links of that relation the node has already. Nothing is written.

- **Key symbols:** `handleGraphSuggest`, `graphSuggestFacts`, `graphSuggestion`. The links come from
  `graphSimilarMatch.links`, already read for the comparison, so a proposal costs no extra reads.
- **Common mistakes:** `type=` and `direction=` filter the proposals, never the comparison. Weighting
  votes by how common a relation is, or discounting relations the node already has, measured no better.

#### [`src/graph_decay.go`](src/graph_decay.go)

Bridges cache evidence and prediction tables into bounded per-hop activation factors without making
either subsystem authoritative.

- **Key symbols:** `graphRelationDecayProfile`, `graphLoadRelationDecayProfile`,
  `graphRelationCarryProbability`, `graphPrepareRecallDecay`,
  `(*graphRecallOptions).effectiveDecay`/`cacheDecay`/`relationDecay`.
- **Convention:** table `graph_recall_decay`, key = edge type, values = exact bytes `carry` and
  `stop`. Only a complete pair participates. Scores are read with empty context and normalized by a
  two-way softmax; the table is never auto-created on recall.
- **Common mistakes:** keep cache feedback and relation learning independent (`cache=off` disables
  only the former); never apply learned factors to synonym edges; keep profile hashing sorted and
  stable because it is part of the convergence key.

#### [`src/graph_term_index.go`](src/graph_term_index.go)

The v2 metadata side of the derived lexical index. It keeps smoothed-IDF document frequencies and a
bounded trigram vocabulary without changing historical `token/node` candidate rows. Exact misses
consult at most 256 rows per trigram and eight candidate vocabulary tokens; Levenshtein distance then
admits one edit through length 8 and two beyond it. Successful repairs surface as `match:"fuzzy"`.

- **Key symbols:** metadata prefixes `graphTermMetadataPrefix`/`graphTermCountPrefix`/
  `graphTermDocumentPrefix`/`graphTermGramPrefix`; lifecycle `graphTermMetadataActiveLocked`,
  `graphTermTrackDocumentLocked`, `graphTermUntrackDocumentLocked`, `graphTermBeginRebuildLocked`,
  `graphTermFinishRebuildLocked`; scoring/search `graphTermIDF`, `graphTermWeightedTokenScore`,
  `graphTermUniqueTrigrams`, `graphTermApproximateTokens`, `graphTermLevenshtein`.
- **Common mistakes:** every counter is read-modify-write and all write/rebuild/drop paths must hold
  `Database.graphTermMu`. The metadata is derived and hidden but its writes still use the graph
  wrappers, preserving the single graph-cache epoch choke point. A legacy index is a supported
  degraded state, not permission to fabricate frequencies from a capped candidate page.

#### [`src/graph_words.go`](src/graph_words.go)

Learned words: which spellings, in any language, name the same concept. The lexical index compares
letters and a `synonym` edge joins two *nodes*; this joins words, so a seed resolves to nodes that say
it differently. Two rows per link, `\x09gw:w/<word>` → concepts and `\x09gw:c/<concept>` → words, each
with a weight, in one compact versioned codec that refuses a truncated read. `\x09gw:f/<folded>/<word>`
leads from the accent-free form to the taught word: a word never taught as written takes the meanings of
its other spellings together (`graphWordConcepts`). `graphWordSyncSpellingLocked` keeps that row; every
path that writes or removes a word must call it.

- **Strength** between two words is the square root of the cosine of their concept vectors: 1 when
  they mean exactly the same things, low when an ambiguous word shares one sense of many. The root
  keeps a single shared sense above ranking noise: on ragdoll's Italian questions over an English graph
  it put the right fact first in 90.6% of cases, the plain cosine in 84.5%.
- **Resolution** (`graphLearnedSubstitutes`, called by `graphResolveRecallSeeds`): windows of four
  words down to one, a learned phrase suppressing the words inside it; an associated phrase matches
  only nodes that say all of it. At most 512 peers are weighed and 16 followed, and only words the term
  index knows. A word that has associates is not repaired as a typo. When nodes already say the seed
  itself, the strength of its stand-ins counts to the fourth power (`graphWordsSaidPower`): an exact
  translation still leads to nodes in another language, a loose synonym stops pulling in long texts.
- **Untaught senses:** a client that teaches only what its graph can use says how heavy the rest is
  (`other`, an unnamed entry in the word's row, `graphWordsOther`). It counts in the cosine and leads
  nowhere, so thousands of filler concepts are not needed to keep an ambiguous word weak.
- **Comparing texts** (`graphWordsCompare`): each word finds itself or its best stand-in in the other
  text. `covers` is the weighted share of the first text found in the second, `covered` the reverse,
  `score` their mean. A word weighs its taught `importance` (0 to 1, 1 by default, rows under
  `\x09gw:i/<word>`). No damping here. Word order and negation are not seen.
- **Key symbols:** `graphWordNormalize`, `encodeGraphWordRow`/`decodeGraphWordRow`, `graphWordsLearn`,
  `graphWordsForgetConcept`/`Word`/`All`, `graphWordsDescribe`, `graphWordAssociates`,
  `graphWordSubstitutes`, `graphWordNodes`, `graphWordsCompare`; caps `graphWordsMaxTexts` (256),
  `graphWordsMaxTextTokens` (512),
  `graphWordsMaxTokens` (4), `graphWordsMaxRow` (256), `graphWordsMaxPeers`, `graphWordsMaxAssociates`,
  `graphWordsMinCosine`.
- **Common mistakes:** check every cap before the first write, so a refused lesson leaves nothing
  behind, and write the concept row last. Teach all senses of a word, even those that lead nowhere:
  the cosine can only see the ambiguity it was told about.

#### [`src/micro_graph_words.go`](src/micro_graph_words.go)

The `GRAPH_WORDS` micro-command (`learn`, `get`, `stats`, `compare`) and `DEL graph_words`. An item
`{"word":…,"other":…,"importance":…}` describes one word instead of a concept. `learn` takes one
concept inline or up to 4,096 as `items=<base64 json[]>`; `mode=set` (default) is idempotent, `mode=add`
counts each repetition as one more observation. `get`/`stats`/`compare` skip the write gate
(`commandSkipsWriteGate`). A bad lesson is an `ERROR` answer (`graphWordsFailure`); a storage fault is a
Go error.

#### [`src/graph_cache_budget.go`](src/graph_cache_budget.go)

The Engine-owned atomic capacity coordinator shared by every loaded database's association cache.
It counts committed rows plus in-flight reservations, so simultaneous admissions in different
databases cannot cross the process ceiling. `capacity=0` is unlimited but still counted for stats;
the configured capacity is immutable for the Engine lifetime.

- **Key symbols:** `graphCacheBudget`, `graphCacheBudgetSnapshot`, `newGraphCacheBudget`, `reserve`,
  `adjust`, `register`, `unregister`, `snapshot`.
- **Common mistakes:** this file owns no cache rows and performs no scans. Reopen accounting stays
  lazy in each [`graphCacheStore`](src/graph_cache.go); its completed sweep or explicit recount sends
  only the local delta here. Do not turn Engine construction into a scan of every database.

#### [`src/graph_cache.go`](src/graph_cache.go)

The association cache: *parallel, implicit tables* that remember the hidden links already paid for
once, so the next traversal does not pay them again. It is not a RAM cache — it lives in the same
trie as everything else, in fixed-byte records under `\x07gc:`, and survives a restart.

- **Two namespaces, two questions.** `\x07gc:l/<from>/<to>` is a **shortcut**: "starting from this
  node you reach that one, this strongly". The key is **directed on purpose** — spreading activation
  is not symmetric, injection always starts at a seed, and `l/<from>/` being a prefix is what keeps
  a node's shortcuts an O(its own rows) read instead of a scan. `\x07gc:q/<signature>` is a
  **convergence**: what a whole seed set has in common, i.e. the memo of a comparison, which is the
  case where the cost is in comparing many things rather than in any one of them. The same q/
  codec also stores epoch-checked yes/no memos for repeated expensive GRAPH_QUERY relationship
  filters under `sql-exists-v1-…` signatures; its lifecycle and ceilings are shared.
- **Key symbols:** `graphCacheEntry` (+`encode`/`decodeGraphCacheEntry`, `utility`,
  `usageProbability`), `graphCacheStripe` (row lock + waiting counter
  updates: `readLocked`, `writeLocked`, `updateLocked`, `flushPending`, `lockAll`),
  `graphRecallRun.discovered`, `graphCacheOrigins`, `graphCacheStore` (`observeLink`, `observeCommon`, `observeCommonAtEpoch`, `observeRun`,
  `lookupCommon`, `linksOf`, `sweep`, `maintain`, `countEntries`, `adjustEntries`,
  `reserveEntrySlot`, `cancelEntrySlot`, `commitEntrySlot`, `invalidateEntrySweep`, `CloseAndWait`),
  `admissionProbability`, `graphCacheClass`/`retune`/`decayMultiplier`, `graphCacheSignature`, `graphCacheClassOf`,
  `graphCacheLinkKey`/`graphCacheQueryKey`, the epoch (`currentEpoch`, `bumpEpoch`,
  `graphCacheBumpEpoch`), `graphCacheConfig`.
- **The four training mechanisms, and why the first three are needed.** *Sampled admission*: a pair never
  seen before is written only with a probability raised by the association's strength, by its
  distance (an adjacent neighbour is no shortcut — the graph already finds it — so it is damped to
  30%) and by the learned bias of that **query shape**. A one-off is almost never stored; something
  recurrent gets a fresh roll every recall and is admitted almost surely. *Recurrence*: `hits`
  (times the row actually answered) and `observations` (times the fact was rediscovered) are counted
  **apart**, and their ratio is the usage probability — the direct measure of whether a row is
  earning its place. *Continuous pruning + compression*: the maintainer decays utility, drops what
  falls under threshold, and halves survivors' counters on every completed lap, so the numbers stay
  small and comparable and an old-and-famous row cannot outrank a new-and-useful one forever.
  *Recall feedback*: after 32 lookups the same class bias maps to a 0.75–1.25 decay multiplier,
  quantized in 0.05 steps. `GRAPH_CACHE stats` exposes it as `decay_factor` in each class view.
- **The maintainer needs no command.** It backs off the moment `ResourceMonitor` reports CPU ≥ 80/85%
  or memory pressure ≥ 0.90, sizes its page from `RecommendedWorkers`, and stretches its interval up
  to 32× while it finds nothing — the same degrade-don't-stall posture as reducers and scans. It
  starts lazily on the first cache operation (a database that never touches the graph pays no
  goroutine) and `CloseAndWait` joins it **first** in `shutdown`, before the files it writes through
  are closed. `GRAPH_CACHE prune` is an operator/test override, not part of normal operation.
- **Every completed lap doubles as a lazy entry-count census.** Startup leaves the estimate at zero;
  the paged sweep counts survivors and adopts that count on wrap, provided an external admission or
  deletion did not invalidate the pass. This makes `capacity` effective again after reopen without
  adding a blocking startup scan or a metadata write to every admission. A concurrent mutation makes
  the next lap retry instead of letting the census overwrite its increment/decrement.
- **Capacity has two scopes.** A new row reserves against the database's `graph_cache_capacity` and
  the Engine's `graph_cache_global_capacity` before it is written. Reinforcement needs no slot;
  failed writes cancel the reservation, while deletion, pruning, recount and shutdown reconcile the
  shared counter. Per-key striped locks keep two concurrent first writes from charging the same row
  twice. A direct `NewDatabase` has only its local ceiling because it has no Engine coordinator.
- **Depends on:** [`commands.go`](src/commands.go) (`getPairPayload`/`upsertPairPayload`/
  `deletePairAndPayload`), [`database.go`](src/database.go) (`PairScanWithOptions`),
  [`graph_recall.go`](src/graph_recall.go) (options, run, associations),
  [`graph_cache_budget.go`](src/graph_cache_budget.go) (process coordinator).
  **Tests:** [`graph_cache_test.go`](src/graph_cache_test.go),
  [`graph_decay_test.go`](src/graph_decay_test.go).
- **Common mistakes:** do not make the link key symmetric — the two directions are two different
  facts with two different recurrences. Do not skip the `read` before admitting: reinforcement of an
  existing row must never be sampled, or recurrence stops meaning recurrence. Do not let the sweep
  prune `\x07gc:e`: it is the graph write counter, not a cache row, and removing it would make every
  stale convergence read as fresh. Invalidate an in-progress count census before an external cache
  insert/delete, and never zero the whole estimate for a link-only or query-only `DEL graph_cache`.

#### [`src/micro_graph_cache.go`](src/micro_graph_cache.go)

The `GRAPH_CACHE` micro-command: `stats`, `config`, `get`, `links`, `common`, `put`, `prune`, plus
`DEL graph_cache` (which lives here but is dispatched from [`micro_del.go`](src/micro_del.go),
because `DEL` is the protocol's only erasure verb).

- **Key symbols:** `microGraphCache` (the target switch), `microGraphCacheStats/Config/Get/Links/
  Common/Put/Prune`, `microDelGraphCache`, `graphCacheStoreOrNil` (deliberately returns the store
  even when disabled, so `config enabled=1` can turn it back on), `graphCacheParseDuration`.
- **`put` is the client-side half of the feature.** It writes a shortcut *bypassing the sampling*,
  which is how a client that already paid an expensive comparison outside the graph — two
  descriptors, two colour fields, two image signatures — makes the next search start from the answer
  instead of recomputing it. It still reserves both capacity slots and answers
  `ERROR,graph_cache_capacity_reached` when either ceiling is full.
- **`common` reuses `graphParseRecallOptions`**, and must: the signature has to come from the same
  parameters, since a convergence computed at three hops is not the answer to the same question at
  one.
- **Common mistakes:** `prune min_utility=` is a per-sweep threshold that is restored afterwards —
  do not make it write through to the config, or an operator's one-off deep prune silently leaves
  the database more aggressive than they found it.

#### [`src/graph_uncertainty.go`](src/graph_uncertainty.go)

First-class uncertainty and ambiguity on edges: the modality scale (words ↔ numbers) and the
`GRAPH_AMBIGUITY_*` commands.

- **Key symbols:** `graphModalityScale` (the five ordered anchors `ruled_out .25 possible .75 certain`)
  and `graphModalityAliases`; `graphModalityByName`, `graphModalityForConfidence` (nearest anchor),
  `graphModalityRank`, `graphParseConfidenceToken`, `graphResolveUncertaintyArgs` (the
  `confidence=`/`modality=` pair, with the "not passed vs passed" distinction);
  `graphEffectiveConfidence`/`graphEffectiveModality` (an undeclared edge reads as `certain`);
  `graphParseAmbiguityOptions`, `graphParseAmbiguityShare`, `graphDistributeAmbiguity` (probability vs
  relative-share reading), `graphRoundConfidence`; handlers `handleGraphAmbiguitySet/Get/Resolve` and
  `graphCollectAmbiguityGroup`.
- **Depends on:** [`graph.go`](src/graph.go) (record, upsert, adjacency scan). **Tests:**
  [`graph_uncertainty_test.go`](src/graph_uncertainty_test.go).
- **Common mistakes:** `GraphEdgeRecord.Confidence` is a `*float64` because `0` means `ruled_out` and
  must stay distinct from "never declared". Inside a group, option shares may exceed 1 (they are
  relative and get normalized); a standalone `confidence=` may not. Groups are anchored to one node's
  adjacency — there is no global group index.

### Record tables (multi-field rows)

#### [`src/record_schema.go`](src/record_schema.go)

The declared shape of a record table: field kinds, per-field byte widths, the value codec between the
text protocol and the packed row, the `CHRS` schema file, and the per-database registry.

- **Key symbols:** `recordFieldKind` (`uint`/`int`/`float`/`bool`/`bytes`/`string`) with
  `recordKindAliases`/`recordDefaultWidths`/`validateRecordFieldWidth`; `RecordField`
  (`encodeInto`/`decodeFrom`), `RecordSchema` (`addField`, `dropField`, `fieldByName`,
  `refreshDerived`, `clone`, `compacted`, `encode`) and `decodeRecordSchema`; validation
  (`validateRecordFieldName`, `validateRecordTableName`, `recordReservedNames`,
  `parseRecordFieldSpec`/`parseRecordFieldSpecs`); `RecordTable` (schema + `sync.RWMutex` +
  `persistLocked`) and `RecordManager` (`Get`/`Create`/`Drop`/`List`, lazy directory scan).
- **On-disk format:** `records/<table>.schema` — `RecordHeaderSize` (24 B) header (`"CHRS"`, version,
  field count, row width, generation) then `RecordFieldHeaderSize` (12 B) descriptors + names. Version
  2 uses descriptor bytes 8–11 as flags (`recordFieldFlagIndexed`); version 1 is accepted with those
  formerly-reserved bytes ignored and is written as v2 on the next schema mutation. Written by
  `persistLocked` through a temp file and a rename, which is the commit point of a compaction.
- **Common mistakes:** `addField` is append-only by design and `dropField` deliberately leaves a hole
  — see [Critical contracts](#critical-implementation-contracts). Field names must stay distinct from
  the `RECORD` modifiers (`recordReservedNames`), since in `RECORD set` a field *is* an argument; the
  check belongs at definition time. `bytes` fields decode padded (a fixed field has no own length),
  `string` fields trim trailing NULs.

#### [`src/record_table.go`](src/record_table.go)

The rows: pair keys, read-modify-write, scan, delete, drop and compaction. Rows are ordinary payloads
under `\x06rr:<table>/<generation>/<key>`, so they inherit the payload cache, slot recycling and the
paged trie walk.

- **Key symbols:** `recordRowPrefix`, `recordTablePrefix`/`recordGenerationPrefix`/`recordRowPairKey`,
  `recordRowLocks`/`recordRowLockFor`, `recordRowView`, `recordDecodeRow`; `Database` methods
  `recordSetRow`, `recordGetRow`, `recordScanRows`, `recordDeleteRow`, `recordAlterTable`,
  `recordCompact`, `recordDropTable`, `recordCountRows`.
- **Depends on:** [`commands.go`](src/commands.go) (`getPairPayload`/`upsertPairPayload`/
  `deletePairAndPayload`), [`database.go`](src/database.go) (`PairScanWithOptions`,
  `PairSummaryWithOptions`, `PairPurgeWithOptions`). **Tests:** [`record_test.go`](src/record_test.go).
- **Common mistakes:** `recordCompact` truncates a rewritten row at the last field the source row
  actually had — padding it to the full width would turn "never written" into zero. It also holds the
  table's write lock and must never take a row lock (lock order is row → schema everywhere else).
  `recordSetRow` always writes the *current* row width, which is how a stale row catches up with an
  ADD.

#### [`src/record_index.go`](src/record_index.go)

Server-side field predicates and optional secondary indexes. The unindexed path scans bounded row
pages and decodes the predicate field without shipping non-matches; the indexed path scans hidden
derived candidates and verifies each against the authoritative row.

- **Key symbols:** `recordIndexPrefix` (`\x08ri:`), `recordPredicate`/`newRecordPredicate`,
  `recordSortableFieldBytes`, the index-key prefix helpers, `recordPrepareRowIndexes`/
  `recordCommitRowIndexes`/`recordDeleteRowIndexes`/`recordPutRowIndexes`,
  `recordConfigureIndex`/`recordRebuildIndexLocked`, and `recordSelectRows`.
- **Ordering and bounds:** `eq` scans one encoded value prefix; range predicates scan sortable value
  order and then row key. Signed integers flip their sign bit; IEEE floats use the monotone sign
  transform and canonicalize ±0. `limit` defaults to 500 (max 10,000); examined-candidate `budget`
  defaults to 4,096 (max 262,144). Unindexed cursors follow row-key order; indexed range cursors follow
  index-key order. Both are opaque `x<hex>` tokens.
- **Common mistakes:** the index is not authoritative. Keep candidates hidden, reload/recheck the live
  row, prepare the new entry before the row write, and make schema state the lifecycle commit point.
  Compaction must purge/build the target index generation before renaming the schema, then purge the
  old generation. A field index adds write amplification and therefore stays opt-in.

#### [`src/micro_record.go`](src/micro_record.go)

The `RECORD` micro-command: `define`, `alter`, `compact`, `schema`, `tables`, `set`, `get`, `scan`,
`select`/`reduce`/`where`, and `index`.
Deletion is not here — `DEL records` ([`micro_del.go`](src/micro_del.go)) is, because `DEL` is the
protocol's only erasure verb.

- **Key symbols:** `microRecord` (target dispatch), `Database.recordResolveTable`,
  `recordSchemaFields`, `recordPayloadField`, `recordValueParams`, `isRecordUserError`, and the
  per-target handlers `microRecordDefine`/`Alter`/`Compact`/`Schema`/`Tables`/`Set`/`Get`/`Scan`/
  `Select`/`Index`.
- **Common mistakes:** `recordValueParams` treats every non-reserved argument as a field value, so a
  typo in a modifier name lands as `ERROR,unknown_field:<typo>` rather than being ignored — that is
  intentional. `RECORD schema` reports `rows=` only with `rows=1`: the count is a full subtree walk
  (`recordCountRows` → `PairSummaryWithOptions`), and a description of a table must not implicitly
  cost what reading it costs. `isRecordUserError` decides which errors become an `ERROR,` line and which propagate as
  Go errors; a new validation error must be recognisable by its token prefix or it surfaces as an
  internal error.

### Byte-wise protocol

#### [`src/binary_protocol.go`](src/binary_protocol.go)

The frame codec: handshake, request decoding, response encoding, and the value type tags. It is a
*codec* over the canonical command line, not a second command surface — see
[Critical contracts](#critical-implementation-contracts).

- **Key symbols:** frame constants (`binaryFrameMagic` `0xC7`, `binaryFrameHandshake`/`…Ack`/
  `…Request`/`…Response`, `binaryProtocolVersion`, `binaryMaxBodyBytes`); value kinds
  (`binKindString` … `binKindNull`) and `binKindNames`; key modes (`argKeyPositional`/`Indexed`/
  `Inline`); enum families (`binEnumCommands`, `binEnumArgumentKeys`); status codes
  (`binStatusSuccess` …); `binarySession`; `readBinaryFrame`/`encodeBinaryFrame`;
  `decodeHandshake`/`encodeHandshakeAck` + `commandKindCodes`; `binaryCursor` (`u8`/`u16`/`u32`/
  `shortString`/`take`); `decodeBinaryRequest`, `decodeBinaryValue`, `formatBinaryFloat`;
  `binaryResponseField`, `parseResponseLine`, `encodeBinaryResponse`, `appendTypedValue`,
  `canonicalUint`/`canonicalInt`/`canonicalFloat`, `minimalUintWidth`/`minimalIntWidth`.
- **Depends on:** [`command_index.go`](src/command_index.go) (the 2-byte names),
  [`binary_profile.go`](src/binary_profile.go) (the widths). **Tests:**
  [`binary_protocol_test.go`](src/binary_protocol_test.go).
- **Common mistakes:** `parseResponseLine` must keep the two exceptions of the response grammar — an
  `ERROR` reason and a `value=` payload both run to end of line. The automatic typing is safe only
  because it requires exact round-trip equality; loosening it (accepting `007` as a number, or `1e3`)
  changes the line a client rebuilds. `encodeHandshakeAck` carries both tables in full on purpose.

#### [`src/command_index.go`](src/command_index.go)

The numeric index of every command, derived from the same tables `ExecuteCommand` consults, plus the
argument-key dictionary and the digests that identify both.

- **Key symbols:** `commandIndexEntry`, `commandIndexTable` (`lookupName`/`lookupID`, `Digest`,
  `Epoch`), `buildCommandIndex`, `currentCommandIndex`, `rebuildCommandIndex`; the name sources
  `builtinCommandNames` / `engineCommandNames` / `frontEndCommandNames` and the `Names()` accessors
  added to the micro and alias registries; `argumentKeyNames`, `argumentKeyTable`,
  `currentArgumentKeys`.
- **Common mistakes:** ids start at 1 — 0 is reserved for "the name follows inline", the escape for a
  command the client's index does not know. Ids are assigned in **sorted** order because iterating a
  Go map is not deterministic and two processes must produce the same digest. `builtinCommandNames`
  is the one list with no registry to derive from: `TestCommandIndexBuiltinsCovered` scans
  `database.go` for `case command == "…"` to catch a switch command that was never added here. The
  argument-key dictionary may be incomplete without harm — an unknown key travels spelled out, so it
  is a compression and never a restriction.

#### [`src/binary_profile.go`](src/binary_profile.go)

Per-table numeric widths, persisted per database in `protocol_profiles.dat`.

- **Key symbols:** `numericProfile` (`overlay`, `validate`, `isEmpty`), `defaultNumericProfile`,
  `validateNumericWidth`, `numericProfileStore` (`Get`/`Set`/`List`/`persistLocked`),
  `encodeNumericProfiles`/`decodeNumericProfiles`, `Database.numericProfilesOrNil`,
  `Database.resolveNumericProfile`.
- **On-disk format:** `"CHNP"` + version + count, then `[nameLen|uint|int|float|name]` per profile,
  written through a temp file and a rename like the record schemas. The file is *removed* when the
  last profile is dropped.
- **Common mistakes:** a width of `0` means "not declared" and lets the next layer through — that is
  what allows a table to fix only its floats. Widths obey the same limits as record fields (1…8 for
  integers, 4 or 8 for floats); there are not two notions of "an n-byte integer" in this server.

#### [`src/micro_alias.go`](src/micro_alias.go)

The `ALIAS` micro-command: `list`, `get`, `keys`, `types`, `profile`, `digest` — the protocol
describing itself, so a client never has to hard-code an index or guess a table's widths.

- **Key symbols:** `microAlias` (target dispatch), `aliasPage`, `microAliasList`/`Get`/`Keys`/
  `Types`/`Digest`, `Database.microAliasProfile`, `Database.aliasProfileResponse`.
- **Common mistakes:** `ALIAS types` reports the **server** defaults, not the connection's — a micro
  command cannot see connection state (the same reason `DATABASE` lives in the front-ends); the
  negotiated widths come back in the handshake ack. `ALIAS profile table=…` answers the *resolved*
  widths with `declared_*` alongside, because "what will the server use" and "what does this table
  say" are different questions and a client needs the first one.

### Cluster coordination

#### [`src/cluster_scheduler.go`](src/cluster_scheduler.go)

Consistent-hash fork scheduler. Derives a deterministic `fork_id` per prefix, maps forks to nodes over
a hash ring, and persists topology to `cluster_topology.json`.

- **Key symbols:** `ClusterTopology`/`ClusterNode`, `ForkScheduler`, `load`/`UpdateTopology`
  (persist + rebuild ring), `AssignFork`, `deriveForkID`, `ForceAssignment` (the `CLUSTER_MOVE`
  override), `Snapshot`, `recordForkObservation`.
- **Common mistakes:** `load` restores **topology only**; the `overrides` (forced assignments) and
  `samples` maps are **not** persisted, so `CLUSTER_MOVE` reassignments are lost on restart (see
  [Known Gaps](#known-gaps)). Standalone fork tracking is off unless `CHEETAH_TRACK_STANDALONE_FORKS`.

#### [`src/cluster_gossip.go`](src/cluster_gossip.go)

Peer messenger: heartbeats and `fork_move` broadcasts (including the built `forkTransferPayload`) to
nodes registered via `CLUSTER_UPDATE`.

- **Key symbols:** `clusterMessage` (carries an optional `Payload`), `ClusterMessenger`,
  `NotifyForkMove`, `sendHeartbeat`, `sendMessage` (dials peers and issues `CLUSTER_GOSSIP json=…`).
- **Common mistakes:** local node id comes from `CHEETAH_NODE_ID` (falls back to hostname). Gossip is
  best-effort fire-and-forget; peers must have registered addresses.

### Resource monitoring and logging

#### [`src/resource_monitor.go`](src/resource_monitor.go)

Samples CPU/goroutines/IO/memory and advises worker counts.

- **Key symbols:** `ResourceMonitor`, `ResourceSnapshot`, `Snapshot`, `RecommendedWorkers`,
  `buildWorkerHints`/`computeRecommendedWorkers` (queue-depth → worker-count hints in `SYSTEM_STATS`).
- **Depends on:** platform samplers below.

#### [`src/resource_samples_unix.go`](src/resource_samples_unix.go) / [`src/resource_samples_windows.go`](src/resource_samples_windows.go)

Build-tagged samplers for process CPU time, system CPU, `/proc/self/io`, and memory. Unix reads
`/proc`; Windows returns "unsupported" for the Linux-only stats. Edit per platform.

#### [`src/logger.go`](src/logger.go)

Leveled logging with an in-memory ring buffer feeding `LOG_FLUSH`.

- **Key symbols:** `LogLevel`, `parseLogLevel` (`CHEETAH_LOG_LEVEL`), `LogBuffer` (ring, `Flush`),
  `logErrorf`/`logInfof`/`logVerbosef`, package `logSink`.
- **Common mistakes:** verbose (level 3) logging summarizes args/responses to avoid dumping payloads;
  keep new log calls at the right level so hot paths stay quiet by default. The `LOG_FLUSH` response
  itself is formatted in [`database.go`](src/database.go) (`formatLogFlushResponse`), **not** here, and
  must stay on one line — entries travel as a base64 JSON array.

### Tests

#### [`src/graph_test.go`](src/graph_test.go)

Unit tests for the graph subsystem: edge lifecycle + query, parser rules, batch upsert (+
continue-on-error), multi-hop bound/cost, filtered cursor pagination on both strides, property
secondary index, and the three graph reducers. Lookup coverage includes cursor and budget parity,
raw rebinding under concurrent reads, stale references, distinct branches and final-hop seeks.
Includes the `assertCommandPrefix` / `decodePairReducePayloads` helpers reused for reducer assertions.

#### [`src/graph_query_test.go`](src/graph_query_test.go)

Relational queries on both trie strides: boolean precedence, string/numeric comparisons, membership,
nulls, endpoint properties, joined rows and chained/reverse joins, existence/anti-existence filters,
streaming aggregation across pages, typed group keys, budget failure, projection isolation and filtered
pagination. SQL cache tests cover repeat-only admission, bypass, negative-result invalidation, incomplete-scan
refusal and aging. Text/binary dispatch preserves the same response and recovers from malformed
literals; a layered multihop graph checks the global frontier ceiling, and stale adjacency references
are rejected before they can escape the anchored prefix.
`BenchmarkGraphQueryStreamingJoin` reports allocations for a 64-row join/group workload.

#### [`src/graph_query_conversion_test.go`](src/graph_query_conversion_test.go)

Both-stride coverage for bound-field comparisons and boolean predicate readiness; 2,340 joined
bindings paged across chained/reverse joins and existence/anti-existence filters; exact last-page
completion; invalid/query-changed/forged/stale continuation rejection; global DISTINCT across repeated
paths; exact count beyond LIMIT; empty aggregates, missing fields, scalar type guards and tied
extrema. Distinct entry/byte capacity guards are also exercised.

#### [`src/graph_words_test.go`](src/graph_words_test.go)

Learned words: the same associations from any language (and none with `expand=exact`), ambiguity
lowering strength, phrases inside one seed and across seeds (`phrases=1`), idempotent and additive
lessons, forgetting, untaught senses, stand-ins of a word the graph says, comparing texts, refusal of
bad lessons as a whole, the row codec, concurrent lessons with recalls,
survival across a reopen, a term-index drop and an export/import.

#### [`src/text_unicode_test.go`](src/text_unicode_test.go)

Words and folding across scripts; recall and learned words by composed, decomposed and accent-free
spelling, with their rows maintained through rebuild and delete; Unicode spaces kept in payloads and ids;
Unicode names, and the unsafe ones refused; prediction tables kept apart.

#### [`src/graph_suggest_test.go`](src/graph_suggest_test.go), [`src/jump_buffer_test.go`](src/jump_buffer_test.go)

Proposals from similar nodes on both strides, their filters, bounds and errors. Jumps readable while they
wait in memory, and never missing from a copy whose nodes name them, in both node containers.

#### [`src/graph_recall_test.go`](src/graph_recall_test.go)

Associative recall: multi-seed convergence and the `min_sources=2` view, novelty ordering (a distant
two-seed node beats a one-seed node at the same distance), free-text seeds resolved lexically and
through alias edges (and `expand=exact` turning both off), the precision gate against declared edge
confidence (`precision=probable` = 0.75, like `edge.confidence`), `GRAPH_SIMILAR` on shared neighbours
vs shared words, directional candidate discovery and relation profiles, the term-index lifecycle
(auto-maintained, label removal, node delete,
`CHEETAH_GRAPH_TERM_INDEX=0` + rebuild + drop), complete node-reference preserve/clear/index behavior,
bounded recall hydration of node references plus episodic `edge.props.src` payloads, and budget
exhaustion answering `truncated=1` on one line. Provides `newRecallTestDB`, `seedRecallGraph`,
`recallPayload`, `findAssociation`.

#### [`src/graph_cache_test.go`](src/graph_cache_test.go)

The association cache. Fixed-byte codec round trip and the refusal of a truncated record; sampled
admission vs unconditional reinforcement; the admission bias toward distant and strong associations;
the key staying **directed** (a shortcut `a→b` must not answer for `b`); `hits` and `observations`
counted apart into a usage probability; decay-driven pruning and counter-halving compression;
convergences going stale on a graph write and the staleness counted apart from a miss; signature
canonicality (seed order irrelevant, parameters not); a cached shortcut putting a node in reach that
one hop could not have reached, with `cache=off` disabling shortcut injection; write-back of
both shortcuts and convergences and `cache=serve` answering from them; a truncated run refusing to
memoise; the whole `GRAPH_CACHE` surface plus `DEL graph_cache`; the maintainer pruning **without
being asked**; per-query-shape bias following hit rate; cache rows staying out of ordinary scans;
the epoch surviving a reopen; a completed post-reopen lap restoring the entry count so `capacity`
applies again; a concurrent admission invalidating that census and a quiet lap retrying it; scoped
deletion retaining the other family's count; and `CHEETAH_GRAPH_CACHE=0`.
Provides `forceGraphCache`, which makes
the sampling and the clock deterministic. Builds on `newRecallTestDB`/`seedRecallGraph` from
[`graph_recall_test.go`](src/graph_recall_test.go).

#### [`src/graph_decay_test.go`](src/graph_decay_test.go)

The two recall-decay feedback loops: per-query-shape hit rates stay neutral below the sample floor,
then lower/raise a quantized cache multiplier; `cache=off` fixes only that factor at 1. Relation rows
in `graph_recall_decay` alter traversal per edge type, incomplete rows stay neutral, a missing
optional table is not created, training changes the convergence signature, and the learned profile
survives reopen.

#### [`src/command_alias_test.go`](src/command_alias_test.go)

The golden-response suite for the decomposition: every legacy name that now runs through a
micro-command must answer exactly what it answered before.
`TestLegacyDeleteAliasesAreByteIdentical` (the five erasures, success and every error path, including
`DELETE` on an unwritten row which answers `ERROR,key_not_found` *and* propagates `io.EOF`),
`TestLegacyReduceJobAliasesAreByteIdentical` and `TestLegacyPredictJobAliasesAreByteIdentical` (the
two historical async trios, with the async fetch asserted equal to the synchronous line),
`TestGraphRecallJobsAreRetrievableByID` (both generic `id=` retrieval and the recall aliases),
`TestJobIDSequencesStayPerFamily` (unifying the managers must not renumber any family),
`TestPredictFailuresCarryTheErrorPrefix` and `TestNormalizeCommandResponse` (the `ERROR,` prefix fix).
Provides `runCommand`, `mustCommand`, `assertResponse`, `waitForJobState`.

#### [`src/key_slots_test.go`](src/key_slots_test.go)

Pins the optional allocator end to end: concurrent inserts are unique/readable and survive both the
pair trie's 6-byte absolute-key field and a reopen; serial inserts activate exactly one lane; leases
are single-holder; deletion recycles into the original lane; and `main_keys.format.dat` refuses both
legacy reinterpretation and a changed slot width.

#### [`src/micro_command_test.go`](src/micro_command_test.go)

The micro surface itself: `TestMicroDelSelectors` and `TestMicroDelGraphSelectors` (one verb, the
scope in the arguments), `TestMicroDelPairsKeepsPayloads` (`payloads=0`, the modifier `PAIR_PURGE`
could not express), `TestMicroDelBinaryKeyRoundTrip` + `TestMicroParseBytesRoundTrip` (a pair key with
a space, one starting with `x`, and raw control bytes survive the `x<hex>` dialect),
`TestMicroJobEnvelope` (submit in both forms, status, fetch-consumes-the-job, and the
not-submittable/unknown-action refusals), `TestMicroJobCountersSeededAtSubmit` (a poll before the
first progress callback must read `merged=0`, not an empty field).

#### [`src/pair_pack_test.go`](src/pair_pack_test.go)

The shared node container on both strides: a randomized model check across deletions and reopens with
a view cache too small to keep anything, growth through every slot class, a redirect to another node's
slot, id reuse only after a clean close, a copy of the directory taken without a close, format pinning
in both directions, refusal of an unknown marker version, lock-free readers during churn (`-race`), and
the view byte budget.

#### [`src/pair_convert_test.go`](src/pair_convert_test.go), [`src/pair_build_test.go`](src/pair_build_test.go)

The converter against a model map (both strides), nodes at the slot limit, concurrent writers and readers
(`-race`), an interruption before and after the commit, a corrupt node, closing mid-way, and the command surface. The
builder against a trie made by insertion, in every container; `reachableTrie` and `checkNoDeadSpace` walk a
trie from the root and are shared with the import tests.

#### [`src/database_transfer_test.go`](src/database_transfer_test.go)

Round trips across layouts, geometry changes, refusal of damaged and forged files, an export under
concurrent writes being one instant (`-race`), reads during an export, `replace=1` under other connections,
an import interrupted between its two renames, closing during an export, and the command surface.

#### [`src/graph_quality_bench_test.go`](src/graph_quality_bench_test.go)

Speed *and* relevance of the graph, gated by `CHEETAHDB_GRAPH_BENCH=1`: loads the WebNLG training
triples, then scores context completion, free-text seeds, learned shortcuts and `GRAPH_SIMILAR` against
held-out entries (recall@k, nDCG, MRR), plus a synthetic power-law graph with hubs for load rate and
latency. `TestGraphSimilarHeldOutFacts` hides one seeded fact per eligible training subject
before loading and counts subjects whose top ten peers have that exact predicate and object, and
those whose top ten `GRAPH_SUGGEST` proposals are that fact.
Run both before and after changes to graph ranking.

#### [`src/pair_scan_test.go`](src/pair_scan_test.go)

Scan/summary contracts that are independent of the container format:
`TestPairScanMidChunkPrefix` (prefixes that end inside a branch at stride 2 return the same sets as
stride 1, for `PAIR_SCAN` and `PAIR_SUMMARY`), `TestPairScanPrefixParityAcrossStrides` (the same
contract over ~300 prefixes of a deterministic random key set — it caught 141 wrong prefixes before
the fix), and `TestPairSummaryDrainsSaturatedQueue` (the summary walk must finish with a task queue
too small for the fan-out — the old blocking send hung there), `TestPairScanCursorPagination`
(paginating a prefix returns exactly the keys of a single scan, in order, for page sizes from 1 to
larger than the key set), and `TestPairSetGetDeleteRoundTrip`
(set/get/delete/scan over the same overlapping key set: the stride-2 case fails whenever insert,
lookup and delete disagree on which branch continues a key). Provides `mustInsertPair`, which writes
a real payload because `PAIR_SUMMARY` reads value sizes, and `overlappingWords`.

#### [`src/file_manager_test.go`](src/file_manager_test.go)

`TestManagedFileConcurrentHandleLifecycle` — reads, writes, `Flush`, `ForceCheckpoint(CloseHandles)`
and `forceCloseHandle` in parallel on one `ManagedFile`, in a cache-disabled (`direct`) and a
cache-enabled (`cached`) variant. Run it with `-race`: `direct` fails without the `handleMu`
protection of `ManagedFile.file`, `cached` without the per-`sectorEntry` `dataMu`.
`TestManagedFileKeepsNeighboursUnderSectorPressure` and `TestManagedFileCacheSwitchKeepsWrites` pin
the dirty contract: small writes over far more sectors than the cache holds, and writes racing a cache
switch, must all reach disk without damaging their neighbours.
`TestManagedFileCacheSwitchKeepsNeighbours` adds several writers per sector and reads each byte back.

#### [`src/lifecycle_test.go`](src/lifecycle_test.go)

Shutdown lifecycle: `TestDatabaseCloseIsIdempotent` (three consecutive `Close` calls) and
`TestEngineCloseIsIdempotent` (double `Engine.Close`, then a `GetDatabase` that must reopen and still
read its data). Both panicked with "close of closed channel" before the stop channels were guarded.

#### [`src/record_test.go`](src/record_test.go)

The record-table contracts end to end through `ExecuteCommand`:
`TestRecordTableMultiFieldLifecycle` (define/set/get, partial update, projection, the error
wordings), `TestRecordTableAddAndDropField` (a stale row reads `null` for a field it predates and the
drop leaves the survivors' offsets alone), `TestRecordTableCompactReclaimsHoles` (dead bytes
recovered, values preserved, "never written" still `null`, the old generation purged),
`TestRecordTableScanAndDelete` (prefix + cursor paging, `DEL records key=`/`drop=1`),
`TestRecordConcurrentPartialUpdates` (eight writers, eight fields, one key — the stripe lock),
`TestRecordSchemaSurvivesReopen`, `TestRecordFieldWidthsAndTypes` (every type at every declared
width, round-tripped).

#### [`src/engine_control_test.go`](src/engine_control_test.go)

The engine-scoped commands and per-database settings: `TestDatabaseCreateWithAdHocSettings`
(`DB_CREATE` overrides only that database, refuses an existing name, and survives a restart),
`TestDatabaseOverridesFromDatabaseCommandPersist`, `TestDatabaseListReportsSettings`,
`TestDatabaseConfigAppliesHotSettingsAndReportsTrieReset`,
`TestDatabaseConfigReportsOnOpenForUnloadedDatabase`,
`TestGraphCacheConfigPersistsThroughDatabaseSettings`, and
`TestDatabaseNameStaysInsideDataDir` — the traversal guard, which is the one that protects a
`RESET_DB` from deleting outside `data_dir`.

#### [`src/benchmark_test.go`](src/benchmark_test.go)

`TestEditResizesValues` (correctness of size-changing edits) plus `TestCheetahDBBenchmark`, a
throughput harness gated by `CHEETAHDB_BENCH=1` and tuned by `CHEETAHDB_BENCH_DURATION/_WORKERS/
_VALUE_SIZE`; `CHEETAHDB_BENCH_SHARDED_KEYS=1` selects the optional slot allocator. Writes logs a
client would rotate under `var/eval_logs/` (untracked).

#### [`src/command_perf_bench_test.go`](src/command_perf_bench_test.go)

The per-command benchmark used to find dispatcher-wide and per-command costs: one stride-2 database
populated once (`CHEETAHDB_CMD_BENCH_SCALE` values/pairs/records, a quarter as many graph nodes with
four edges each, 64 prediction rows), then `BenchmarkCommandMix` measures ~20 representative commands
one by one — reads, updates, *fresh-key* inserts (the case that creates trie nodes), scans, summaries,
graph point/adjacency/query/recall, record get/set, `PREDICT_QUERY`, a miss and an unknown command —
and `BenchmarkCommandMixParallel` runs the reads from all cores to expose global locks. Not gated (a
`go test -bench` opt-in already). Profile a case with `-cpuprofile`/`-memprofile`/`-mutexprofile`,
focusing on `BenchmarkCommandMix.func` so fixture setup is excluded; for wall-time waits on macOS use
`-trace` and `go tool trace -pprof=syscall`.

```bash
go test -run '^$' -bench 'BenchmarkCommandMix' -benchmem -benchtime=3000x ./src
```

### Separate build targets (not part of the server binary)

#### [`gold/basic.go`](gold/basic.go)

A self-contained **reference prototype** (`package main` in `gold/`) illustrating the original
value-table + recycle idea. `Read`/`Edit` are stubs ("not fully implemented"). It builds independently
(`go build ./gold`) but is **not** the shipping engine and shares no code with it. Use it as a concept
reference only; do not implement features here.

#### [`demo/graph-web_nlg/`](demo/graph-web_nlg/)

A dependency-free Go TCP benchmark/validation **client** replacing the NELL demo.
[`dataset.go`](demo/graph-web_nlg/dataset.go) streams the local English WebNLG exports,
samples across the full split deterministically, preserves RDF spelling with reversible IDs,
deduplicates triples, and bounds complete training references on each node. Only training
entries are ingested; validation/test sentences are held out.
[`client.go`](demo/graph-web_nlg/client.go) owns bounded socket workers, command deadlines,
batch acknowledgement checks, and exact node/edge/forward/reverse paged adjacency oracles,
including filtered hub queries that cross internal page boundaries.
[`main.go`](demo/graph-web_nlg/main.go) orchestrates ingest, concurrent idempotent rewrites
with typed readers, checkpoint and revalidation, sentence-driven recall plus bounded top-seed adjacency, reports and LLM
prompt export. [`evaluation.go`](demo/graph-web_nlg/evaluation.go) scores supplied model
extractions with exact-triple precision/recall/F1; there are no automatic LLM API calls.
Retrieval reports training overlap separately from available-fact recall and all-gold recall.
[`run.sh`](demo/graph-web_nlg/run.sh) forwards CLI flags; reset is opt-in, `--verify-only`
checks a previously loaded graph after restart. Generated `reports/` are ignored.

[`main_test.go`](demo/graph-web_nlg/main_test.go) covers parsing, sampling, RDF identity,
deduplication, reference caps, configuration and extraction scoring. `CHEETAH_WEBNLG_E2E=1`
enables `TestWebNLGEndToEnd`, which builds and boots an isolated server, checks concurrent
writes, pagination, reverse and two-hop queries, deletion/reinsertion and graceful restart
persistence on both trie strides. `CHEETAH_WEBNLG_REAL=1` additionally tests the local dataset;
`CHEETAH_WEBNLG_TRAIN` chooses the real training sample size (default 300, zero means all).
See [`README.md`](demo/graph-web_nlg/README.md) for workload bounds and metric limitations.

### Client binders

#### [`binders/nodejs/`](binders/nodejs/)

The **Node.js binder** — a dependency-free CommonJS client for this server, living in this repository
rather than in each consumer, because a protocol description kept in two places diverges in silence.
Its handbook is [`binders/nodejs/README.md`](binders/nodejs/README.md).

Four layers, each usable alone: [`lib/protocol.js`](binders/nodejs/lib/protocol.js) (pure codec —
`buildCommand`, `parseResponse`, `parseItems`, `parseCursor`, `encodeArgument`, `rawArgument`),
[`lib/client.js`](binders/nodejs/lib/client.js) (`CheetahClient`, one socket with FIFO response
matching and bounded pipelining; `CheetahPool`, which spreads, leases and broadcasts), the
free-function command layers — [`lib/kv.js`](binders/nodejs/lib/kv.js) (the two-step write,
`pairSet`/`pairSummary`/`purgePrefix`/`deleteValue`, batches, scans),
[`lib/graph.js`](binders/nodejs/lib/graph.js) (the whole `GRAPH_*` surface — nodes with
`references`, edges single and batched, `neighbors`/`neighborsAll`/`neighborTypes`/`degree`,
`query` (including optional `complete` for joined/selected results), `buildTraversal` (bounded
structured single-hop queries, delimiter-validated ids/types),
`recall`/`recallBatched`, `learnWords`/`describeWords`/`compareTexts`/`learnedWords`/`wordStats`/`forgetWords`, id-based `recallAsync`/`fetchRecall`/`awaitRecall`, `similar`,
`termIndex`, and the `GRAPH_AMBIGUITY_*` trio),
[`lib/records.js`](binders/nodejs/lib/records.js) (the `RECORD` family plus `DEL records`, with
`fieldSpec` validating a field declaration — reserved names included — before the wire, plus
`selectPage`/`selectRows`/`selectAll` and the optional index lifecycle),
[`lib/jobs.js`](binders/nodejs/lib/jobs.js) (`JOB` submit/status/fetch plus `awaitJob`),
[`lib/predict.js`](binders/nodejs/lib/predict.js) (`PREDICT_*`),
[`lib/alias.js`](binders/nodejs/lib/alias.js) (the `ALIAS` family: the command index, the
argument-key dictionary and a table's numeric widths, plus `loadSession`) and
[`lib/admin.js`](binders/nodejs/lib/admin.js) (`DB_CONFIG`/`DB_CREATE`/`DB_LIST`/`DATABASE`/`RESET_DB`,
`DB_EXPORT`/`DB_IMPORT`, `PAIR_PACK`, `SYSTEM_STATS`, `LOG_FLUSH`, `FILE_CHECKPOINT`, `CLUSTER_*`, `FORK_ASSIGN`); each of these exports a
pure `build*` for its commands, so a caller that writes several commands to a connection as one batch
shares the binder's encoding instead of re-deriving base64 and `x<hex>` — and finally
[`lib/database.js`](binders/nodejs/lib/database.js)
(`CheetahDatabase` — a subclassable handle holding the plumbing every application otherwise
rewrites: pool construction (including the `binary` transport option), a layout-version guard on connect, a `close` that only closes a pool it
owns, a per-key mutation chain, collision-checked id allocation, namespace payload accounting). Beside them sits [`lib/binary.js`](binders/nodejs/lib/binary.js), the byte-wise transport: frames,
type tags, the negotiated `BinarySession`, and `encodeCommandLine`/`decodeResponse` — a *transcoder*
over the lines the layers above already build, which is why `new CheetahClient({binary: true})`
changes the wire and nothing else. Plus
[`lib/keys.js`](binders/nodejs/lib/keys.js) (fixed-width hex and integer bucketing),
[`lib/vocabulary.js`](binders/nodejs/lib/vocabulary.js) (a persisted string→uint32 allocator) and
[`lib/server.js`](binders/nodejs/lib/server.js) (spawns this repository's binary for tests, building
it if missing; `serverBinaryName` selects `cheetah-server.exe` on Windows so the built binary is
actually spawnable).

- **Text goes out as UTF-8.** `wireLine` ([`lib/protocol.js`](binders/nodejs/lib/protocol.js)) encodes every
  command but `INSERT`/`EDIT`, whose payload the caller spells with `toWire`; `parseResponse` decodes every
  field but `value=`. A key string is one byte per character up to U+00FF, as scans return it, and UTF-8
  above. Items of a `BATCH` are text (`fromWire`), since JSON is UTF-8.
- **It is a client, not part of the server binary.** `go build ./...` never sees it. It is also not
  published to npm from here; consumers vendor the repository (usually as a git submodule) and
  `require` the directory.
- **Common mistakes:** the binder encodes the protocol's traps — a leading `x` decoded as hex, a
  `next_cursor` that must travel back verbatim, `value=` owning the rest of a response line,
  `GRAPH_*` splitting on whitespace, the 32-seed `GRAPH_RECALL` cap, `GRAPH_NODE_SET`'s three-way
  distinction between an omitted field (preserve), `-` (clear) and an empty list, and flags that must
  be `1`/`0` rather than a stringified `false`. In particular, binder `BATCH` defaults to continuing
  while the server defaults to stopping, so `continue_on_error=1` must travel explicitly. **Any
  change to those on the Go side is a change here too**, and the binder's tests are where a client
  would first notice.
- **Tests:** `node --test test/*.test.js` from [`binders/nodejs/`](binders/nodejs/):
  codec, key primitives, the `GRAPH_*` command spellings
  ([`test/graph.test.js`](binders/nodejs/test/graph.test.js)), the `RECORD` ones
  ([`test/records.test.js`](binders/nodejs/test/records.test.js)), the job/prediction/admin ones
  ([`test/admin.test.js`](binders/nodejs/test/admin.test.js)), and `CheetahDatabase` against an
  in-memory stand-in that speaks the same line protocol, and the binary codec plus the `ALIAS` layer
  ([`test/binary.test.js`](binders/nodejs/test/binary.test.js)). `CHEETAH_INTEGRATION=1` additionally
  builds the server and round-trips against it (23 subtests, one of them the whole binder driven over
  a binary connection; structured traversal is checked in both directions and transports,
  [`test/integration.test.js`](binders/nodejs/test/integration.test.js)). These are **not** part of
  `go test ./src`; run them when you change a command's response shape.
- **A stale root binary silently tests an old protocol.** `ensureServerBinary`
  ([`lib/server.js`](binders/nodejs/lib/server.js)) builds only when `cheetah-server` is *missing*,
  and the same is true of the Python launcher. An integration run answering `ERROR,unknown_command`
  for a command that exists means the binary predates it — rebuild with
  `go build -o cheetah-server ./src` (`cheetah-server.exe` on Windows) rather than hunting the binder.

#### [`binders/python/`](binders/python/)

The **Python binder** — the same client surface for Python 3.10+, standard library only. Its
handbook is [`binders/python/README.md`](binders/python/README.md). It is the generic half of what
the DB-SLM consumer used to keep in its own adapter, moved here so one description of the protocol
serves every caller.

Same layering, adapted to a synchronous, threaded host language:
[`cheetah_db/protocol.py`](binders/python/cheetah_db/protocol.py) (pure codec — `build_command`,
`build_key_value_command`, `parse_response`, `parse_items`, `parse_cursor`, `encode_argument`,
`raw_argument`, `decode_transport_payload`),
[`cheetah_db/hosts.py`](binders/python/cheetah_db/hosts.py) (`0.0.0.0` is a listen address, not a
destination; the WSL host's address as a fallback candidate),
[`cheetah_db/client.py`](binders/python/cheetah_db/client.py) (`CheetahClient`, one socket with
lock-serialized send+receive, reconnect and an *inactivity* grace so a long reducer is not mistaken
for a dead socket; replies are read in 64 KiB blocks into a buffer that keeps what follows the line
and is dropped with the socket — one `recv(1)` per byte made a 183 KB `GRAPH_RECALL` reply take 279 ms
instead of 19 ms; `ThreadLocalClientPool`, one socket per thread, retaining registered client
objects across `close_all()` so post-reset reconnects remain owned), the free-function layers
[`kv.py`](binders/python/cheetah_db/kv.py) (including `PAIR_PUT_BATCH` and ordered `get_json_batch` reads),
[`graph.py`](binders/python/cheetah_db/graph.py) (the whole `GRAPH_*` surface, including
`recall_async`/`fetch_recall`/`await_recall` by job id, and optional `query()["complete"]`
for joined/selected results),
[`records.py`](binders/python/cheetah_db/records.py) (the `RECORD` family plus `DEL records`, with
`field_spec` validating a field declaration — reserved names included — before the wire, plus
`select`/`iter_selected` and the optional index lifecycle),
[`jobs.py`](binders/python/cheetah_db/jobs.py) (`JOB` submit/status/fetch plus a poll loop),
[`predict.py`](binders/python/cheetah_db/predict.py),
[`alias.py`](binders/python/cheetah_db/alias.py) (the `ALIAS` family) and
[`admin.py`](binders/python/cheetah_db/admin.py) (`DB_CONFIG`/`DB_CREATE`/`DB_LIST`/`DATABASE`/`RESET_DB`,
`DB_EXPORT`/`DB_IMPORT`, `PAIR_PACK`, `SYSTEM_STATS`, `LOG_FLUSH`, `FILE_CHECKPOINT`, `CLUSTER_*`, `FORK_ASSIGN`), and
[`database.py`](binders/python/cheetah_db/database.py) (`CheetahDatabase`, the subclassable handle).
[`binary.py`](binders/python/cheetah_db/binary.py) is the byte-wise transport, the same transcoder
the Node binder implements (`CheetahClient(..., binary=True)`).
Plus [`keys.py`](binders/python/cheetah_db/keys.py),
[`vocabulary.py`](binders/python/cheetah_db/vocabulary.py) and
[`server.py`](binders/python/cheetah_db/server.py) (`server_binary_name` applies the same Windows
`.exe` rule as the Node launcher).

- **It is a client, not part of the server binary,** and not published to PyPI from here: consumers
  vendor the repository (usually as a git submodule) and put `binders/python` on `sys.path`, or
  install it with `pip install -e binders/python`. Its [`pyproject.toml`](binders/python/pyproject.toml)
  states the licence as the SPDX expression `license = "MIT"` (setuptools ≥ 77): a
  `license = { file = "../../LICENSE" }` table points outside the project directory, which current
  setuptools refuses, so the install failed before it built anything.
- **Differences from the Node binder that are deliberate, not omissions:** there is no pipelining
  and no FIFO queue, because a synchronous client that holds its lock across send+receive cannot
  interleave two responses in the first place; concurrency comes from one socket per thread. Binary
  payloads travel base64 (`kv.put_bytes`) rather than latin1, because the wire is read as UTF-8.
- **Common mistakes:** the same protocol traps the Node binder encodes, plus two the batch command
  adds — an item value beginning with `x` is re-read as hex unless escaped, and `PAIR_PUT_BATCH` is
  not a transaction, so `applied`/`failed` must be checked rather than the status word alone. Generic
  `BATCH` must explicitly send `continue_on_error=1` when using the binders' continue-by-default API;
  omission means stop-on-error to the server.
- **Tests:** `python3 -m unittest discover -s tests -t .` from
  [`binders/python/`](binders/python/) — 214 tests (195 passing + 19 opt-in integration tests skipped by default): codec, key primitives, the binary codec and the `ALIAS` layer
  ([`tests/test_binary.py`](binders/python/tests/test_binary.py)), KV/graph/record/job
  and database-operation call shapes, and `CheetahDatabase` against an in-memory stand-in
  ([`tests/fakes.py`](binders/python/tests/fakes.py), which reproduces enough record-table semantics
  to be worth asserting against: append-only offsets, a drop that leaves a hole, a short row reading
  null, and a compaction that bumps a generation). `CHEETAH_INTEGRATION=1` additionally builds the
  server, boots it on a free port in a temporary data directory and round-trips against it
  (19 tests, [`tests/test_integration.py`](binders/python/tests/test_integration.py), three of them
  driving the binder over a binary connection and proving a table's numeric profile is shared by
  every client). Not part of
  `go test ./src`. The stale-binary trap noted for the Node binder applies here too.

### Runtime / generated (never edited or committed)

- `cheetah-server` / `cheetah-server.exe` — the platform-specific built binary (`.gitignore`d).
- `cheetah_data/<db>/` — per-database directory: `main_keys.format.dat` plus either
  `main_keys.table`/`main_keys.recycle.table` or sharded
  `main_keys_<slot>.table`/`main_keys_<slot>.recycle.table` pairs (free lists of deleted key rows),
  `values_<size>_<id>.table`,
  `values_<size>.recycle.table` (free list of value slots; both carry the `"CHRL"` header),
  `pairs/pack{0,1,2}_<hexseg>.bin` + `pairs/pack.dat` + `pairs/pack.free` (shared trie nodes; the last
  only after a clean close), `pairs/<hexid>.table` (dense nodes, or every node when not packed) +
  `pairs/next_id.dat` + `pairs/format.dat`,
  `pairs/convert.dat` (only while a `PAIR_PACK` is unfinished),
  `pair_jumps/{jumps.bin,index.bin,next_id.dat}`, `prediction_<name>.table`,
  `records/<table>.schema` (the `"CHRS"` record-table schemas; rows and hidden `\x08ri:` indexes live
  in the trie),
  `settings.ini` (this database's ad-hoc overrides), `protocol_profiles.dat` (the `"CHNP"` per-table
  numeric widths of the binary protocol), `cluster_topology.json`.
  Source of truth is the engine; these are outputs — but note that `settings.ini` is the one an
  operator may legitimately hand-edit, since it is the per-database half of the configuration.
- `<data_dir>_exports/<file>` — `DB_EXPORT` files (`export_dir` moves the directory).

---

## Features and recurring development pitfalls

Python `kv.get_json_batch` uses existing `BATCH PAIR_GET` and `BATCH READ` operations.
Each page preserves input order, duplicates and missing positions. Reads across the two
operations have the same consistency limits as `get_json`. Covered by Python KV and integration tests.

### Key/value store — Shipped

- **Behavior:** `INSERT`/`READ`/`EDIT`/`DELETE` over size-partitioned value tables with slot recycling
  and a payload LRU. By default keys are numeric `main_keys.table` offsets. Opt-in
  `sharded_key_slots` routes the key's high bits to a lane file, activates lanes only under live
  insert contention, and retains a dense sequence/free list within each lane.
- **Flow & owners:** `ExecuteCommand` → [`commands.go`](src/commands.go) → [`tables.go`](src/tables.go) →
  [`file_manager.go`](src/file_manager.go); key geometry/routing via [`key_format.go`](src/key_format.go)
  and [`key_slots.go`](src/key_slots.go); cache via [`cache.go`](src/cache.go).
- **Tests:** [`TestEditResizesValues`](src/benchmark_test.go), [`key_recycle_test.go`](src/key_recycle_test.go),
  [`key_slots_test.go`](src/key_slots_test.go). **Gaps:** none known.

### Pair-trie namespaces + scan/summary — Shipped

- **Behavior:** `PAIR_SET`/`PAIR_GET`/`PAIR_DEL`/`PAIR_SET_HIDDEN` bind byte prefixes to keys;
  `PAIR_PUT_BATCH` stores and binds many pairs in one request; `PAIR_SCAN` streams ordered slices
  with cursors; `PAIR_SUMMARY` aggregates fan-out/payload stats; `PAIR_PURGE` batch-wipes a
  namespace. Unique suffixes collapse into jump nodes.
  `PAIR_PUT_BATCH` stores and binds many pairs in one request; `PAIR_SCAN` streams ordered slices
  with cursors; `PAIR_SUMMARY` aggregates fan-out/payload stats; `PAIR_PURGE` batch-wipes a
  namespace. Unique suffixes collapse into jump nodes.
- **Flow & owners:** [`database.go`](src/database.go) (`insertPairAt`, `PairScanWithOptions`,
  `PairSummaryWithOptions`) + [`pair_codec.go`](src/pair_codec.go) + [`jump_store.go`](src/jump_store.go)
  + [`pair_batch.go`](src/pair_batch.go) (`handlePairPutBatch`).
  `PairSummaryWithOptions`) + [`pair_codec.go`](src/pair_codec.go) + [`jump_store.go`](src/jump_store.go)
  + [`pair_batch.go`](src/pair_batch.go) (`handlePairPutBatch`).
- **Constraints:** cursor continuation is positional (`PAIR_SCAN <prefix> <limit> <cursor>`);
  `include_hidden=1` surfaces hidden terminals. **Gaps:** rolling-hash/Top-K digests are roadmap
  ([`NEXT_STEPS.md`](NEXT_STEPS.md)).
- **Mutations share one lock.** `PAIR_SET`/`PAIR_SET_HIDDEN` and delete/purge paths take
  `pairMutationMu` around the complete trie mutation. Reads and scans do not take it.
- **`PAIR_PUT_BATCH` removes requests, not per-record work — and that is a smaller win than it
  sounds.** It calls `persistPayload` + `setPairValue` per item, so each item still takes
  `pairMutationMu` exactly as a single `PAIR_SET` would, and the total server-side work is unchanged.
  Measured against `INSERT`+`PAIR_SET` from a client that pipelines (256 concurrent writes over a
  4-connection pool), 2 000 rows took 1.63 s batched versus 1.53 s unbatched — **0.94×, no speedup**.
  A pipelining client has already hidden the round-trip latency, so what is left is the write cost
  itself. Use this command for what it actually gives: one request instead of 2N, which matters for a
  client that cannot pipeline, for a high-latency link, and for keeping request/parse overhead down.
  Do not reach for it expecting throughput.
- **`PAIR_PUT_BATCH` is not a transaction.** A failure part-way leaves the earlier items written,
  which is why the reply reports `applied` and `failed` instead of one status. Callers must treat
  `failed > 0` as an error; a partial batch is an index with holes in it.
- **A page is a page: complete, ordered, and resumable.** `PAIR_SCAN` keeps the smallest `limit+1`
  keys above the cursor and prunes any branch whose path already exceeds the largest kept — a subtree
  can only contain keys ≥ its path, so the cut is sound whatever the visit order. The walk is ordered,
  so results are normally appended; a bounded heap takes over if a smaller key ever arrives late. The walk therefore never stops on "enough results collected", which is what used to leave
  holes: pages are exactly `limit` long until the last one, strictly increasing, and the next cursor
  is set whenever (and only whenever) more keys exist. Anything that collects scan results must go
  through `pairScanAccumulator.add`/`shouldPrune` rather than counting on its own.
- **Prefixes are byte-granular, node chunks are not.** A prefix does not have to land on a node
  boundary: at stride 2 an odd-length prefix ends *inside* a branch, and a jump split can leave a
  1-byte branch mid-key. `resolveScanPrefix`/`resolveSummaryPrefix` therefore return the unconsumed
  bytes as a **partial**, which [`eachBranch`](src/database.go) turns into branch ranges of the seed
  node (1-byte branches must equal it, 2-byte branches must start with it), while
  [`selectPairBranch`](src/database.go) handles the unaligned-node case for every walk. Any new prefix
  walk must reuse those helpers instead of assuming `len(prefix) % stride == 0`.

### Adaptive pair-node indexing — Shipped

- **Shared files:** since `packed_pair_nodes` most nodes are LIST bodies inside `pack*.bin` slots, on
  both strides; what follows about stride 1 describes databases with one file per node. Measured on
  80,000 synthetic edges at stride 2: 182,943 → 86 files, 775 → 110 MiB, 498 → 7,527 edges/s; WebNLG
  at stride 1: 30,193 → 677 files, 725 → 2,590 edges/s.
- **Behavior:** each trie node picks its own physical container. Sparse nodes are a sorted,
  binary-searched LIST of `[branchKey|entry]` records; a node densifies into the direct-mapped array
  once it passes `pair_list_max_bytes` (4096), and never reverts.
  Enabled by default (`adaptive_pair_index`), disable for the legacy always-dense profile. The stride
  and the flag are pinned per database in `pairs/format.dat`.
- **Why:** a 2-byte-stride node reserved ~707 KB (65,792 slots × 11 B) even when holding a handful of
  children, and every enumeration scanned all 65,792 slots. Measured on a 20k-key workload
  (`TestAdaptivePairIndexBenchmark`), **stride 2**: `pairs/` **776.5 MiB → 4.7 MiB apparent**
  (−99.4%), **~81–87 MiB → 4.5 MiB allocated** (−94%; the fixed figure varies with sparse-file
  allocation), full-trie enumeration **1.6–1.9 s → 5 ms** (−99.7%). Insert and lookup are within
  run-to-run noise — the win is storage and enumeration, not point-operation speed. Both modes
  visited an identical 21,124 entries.
- **Where it does not apply (one file per node):** **stride 1**. An earlier revision did list narrow nodes and measured
  no size win (24.7 MiB either way) plus *slower* enumeration (110ms → 145ms over 6,331 nodes).
  Narrow nodes are now excluded by the `denseBytes > pair_list_max_bytes` rule, so stride 1 keeps the
  original dense behaviour exactly — re-measured at 156ms vs 149ms, i.e. parity within noise.
  **Consequence:** `adaptive_pair_index` is a no-op for 1-byte databases, which is the
  [`defaultConfig`](src/config.go) stride; the savings require `pair_index_bytes = 2`.
- **Flow & owners:** [`pair_format.go`](src/pair_format.go) (pin/guard) → [`database.go`](src/database.go)
  (`NewDatabase` resolves the format, `getPairTable` passes it) → [`tables.go`](src/tables.go)
  (`PairTable` container + `PopulatedBranchIndices`). Enumeration callers
  (`walkPairTable`, `walkPairSummary`, `collectSingleBranchPath`) iterate populated branches only
  (the scan walk in key order, via `eachBranch`).
- **Tests:** [`pair_adaptive_test.go`](src/pair_adaptive_test.go), benchmark
  [`pair_adaptive_bench_test.go`](src/pair_adaptive_bench_test.go) (`CHEETAHDB_ADAPTIVE_BENCH=1`).
- **Constraints:** databases from before the format marker must be rebuilt (`RESET_DB`). One file per node
  becomes shared files in place with `PAIR_PACK`; the stride changes only through an export and import.

### One-file export, import and in-place packing — Shipped

- **Behavior:** `DB_EXPORT <name> [file=] [overwrite=1]` and `DB_IMPORT <name> [file=] [replace=1]
  [settings…]` copy a database through one compressed, checksummed file; `PAIR_PACK` moves the current
  database's trie nodes into shared files. All three are also `JOB submit` commands.
- **Measured** on real WebNLG graphs (229,050 names, 224,054 values), stride 2 / stride 1. `PAIR_PACK` on
  the 13,211-entry graph: 96,620 → 8 files and 378 → 26.2 MiB in 16.8 s, writes paused 224 ms / 131,642 → 7
  files and 514 → 33.5 MiB. Export and import: 64.9 MiB → 6.0 MB file → 54.7 MiB, import 5.9 s / 74.1 MiB →
  6.0 MB → 64.9 MiB, import 6.6 s.
- **Owners:** [`database_transfer.go`](src/database_transfer.go), [`database_export.go`](src/database_export.go),
  [`database_import.go`](src/database_import.go), [`pair_build.go`](src/pair_build.go),
  [`pair_convert.go`](src/pair_convert.go).
- **Constraints:** writes wait for the whole read phase of an export (0.4–1.5 s above), so use the `JOB`
  form on a large database; import time is mostly one `fsync` per distinct payload size; key slots cannot
  change on import; `cluster_topology.json` is not exported.

### Reducers — Shipped

- **Behavior:** `PAIR_REDUCE <mode> <prefix>` streams inline base64 payloads; async variants poll.
  Modes: `counts/probabilities/continuations` (payload pass-through) and graph
  `degree/triangle/pagerank_seed`.
- **Owners:** [`reducers.go`](src/reducers.go), [`jobs.go`](src/jobs.go) +
  [`micro_job.go`](src/micro_job.go) (the async half, now the shared `JOB` envelope),
  `handlePairReduce`/`reduceWithPayload`/`pairReduceResponseFields` in
  [`database.go`](src/database.go).
- **Tests:** [`TestGraphReducersDegreeTriangleAndPageRankSeed`](src/graph_test.go).

### Graph store + `GRAPH_QUERY` — Shipped

- **Behavior:** typed nodes/edges, adjacency indexes, maintained property equality indexes, batch
  upsert and bounded multihop traversal. Single-hop queries support boolean WHERE with numeric/string
  ordering and membership/null tests, bound endpoint JOINs, relationship INCLUDE/EXCLUDE, GROUP BY
  with count/weight aggregates, and INCLUDE FIELDS/EXCLUDE FIELDS projection. Explicit `@field`
  comparisons, resumable joined bindings with completion, aliased/global-distinct answer selection
  and exact arbitrary-field COUNT/MIN/MAX support later RDF conversion. RDF typed semantics remain
  client work. Streaming and global work/group/output/distinct bounds keep execution bounded; repeated expensive relationship checks reuse
  the usage-aged association cache. Bounded in-memory lookup tables reuse small neighbourhoods
  and edge addresses. Multihop expansion spends its branch limit on distinct next nodes.
  See the `graph_query*.go` source reference and README grammar.
- **Owners:** [`graph.go`](src/graph.go), [`graph_lookup.go`](src/graph_lookup.go), `graph_query*.go`. **Tests:**
  [`graph_test.go`](src/graph_test.go), [`graph_query_test.go`](src/graph_query_test.go).
- **Constraints:** left node ID-anchored; reserved `\x01..\x04` + `graph/idx/` prefixes; a reverse
  `<-[:t]-` pattern anchors on the left node and reads the `adj/in` index.

### Associative recall ("hippocampus") — Shipped

- **Behavior:** `GRAPH_RECALL seeds=a,b,…` spreads activation from every seed at once and returns each
  reached node with its score, the seeds that reached it, the conceptual `distance`, a `novelty`
  score and the `via` evidence path (per edge: weight, confidence, modality). Activation combines
  across seeds in **noisy-OR**, so a node two seeds reach outranks either seed's own neighbours —
  `min_sources=2` returns only those convergences, which is the "unexpected correlation" view.
  Seeds resolve by exact id, by IDF-weighted lexical overlap through the `\x05gt:` term index, by a
  bounded trigram/edit-distance repair when an exact token misses, through learned words, and through
  declared synonym edges. Node `references` store complete readable sentences and feed the lexical index;
  `references=1 [reference_limit=…]` returns them plus episodic payloads cited by `edge.props.src`.
  The caller's `decay` is a base: a quantized query-shape cache factor and an optional learned
  relation factor adapt ordinary edges, while missing evidence and synonym edges stay neutral/fixed.
  A pass-through node with more than 8 links forwards `sqrt(8/links)` of its activation. Lexical seed
  scores measure how much of the *node* the text covers, charging words the node lacks at a tenth, so a
  whole sentence resolves to the entities it names.
  Responses expose `decay`, `cache_decay`, `decay_relations`, and `decay_profile`.
  `GRAPH_SIMILAR id=<node>` answers "what else is like this" from shared neighbours (distributional)
  and shared id words (lexical); a shared neighbour weighs `1/ln(e+degree)`, half that when the
  relation differs. Direction applies to both compared nodes, and additional shared directed
  relation types strengthen the context score. `GRAPH_SUGGEST id=<node>` turns those similar nodes into
  proposed facts. `GRAPH_TERM_INDEX action=stats|rebuild|drop` maintains the index.
- **Owners:** [`graph_recall.go`](src/graph_recall.go), [`graph_suggest.go`](src/graph_suggest.go),
  [`graph_decay.go`](src/graph_decay.go), [`graph_term_index.go`](src/graph_term_index.go); node-write hooks in
  [`graph.go`](src/graph.go) (`handleGraphNodeSet`, `graphEnsureNode`) and in
  [`micro_del.go`](src/micro_del.go) (`microDelGraphNode`, which took over `handleGraphNodeDel`).
  **Tests:** [`graph_recall_test.go`](src/graph_recall_test.go).
- **Constraints:** every walk is bounded by `branch_limit` (per node/direction) and `budget`
  (hydrated edges); exhausting either answers `truncated=1` rather than stalling. `hops` caps at 6.
  Term-index maintenance on write is switchable with `CHEETAH_GRAPH_TERM_INDEX=0`; a database written
  with it off needs `GRAPH_TERM_INDEX action=rebuild` before free-text seeds resolve. A pre-v2 index
  keeps exact lexical resolution but needs the same resumable rebuild for IDF/fuzzy mode; stats says
  `weighted=0` until completion. Exact ids and synonym edges work regardless.
- **Learned words:** `GRAPH_WORDS learn` teaches which words, in any language, name one concept; a seed
  then also resolves to the nodes that say another of them (`match:"learned"`, `word`, `strength`).
  Nothing changes until something is taught, and `expand=` can leave it out. Owners:
  [`graph_words.go`](src/graph_words.go), [`micro_graph_words.go`](src/micro_graph_words.go); tests:
  [`graph_words_test.go`](src/graph_words_test.go).
  `GRAPH_WORDS compare` uses the same words to score how much two texts say the same.
- **Gaps:** learned words are exact spellings (teach inflected forms as words), and nothing learns them
  from use yet. `compare` does not see word order or negation.
  No dedicated async term-index rebuild. Recall itself already has the shared job path, and
  consolidation writes back through the association cache below.

<a id="feature-graph-cache"></a>
### Graph association cache (real-time, self-training) — Shipped

- **Behavior:** `GRAPH_RECALL` learns. Every run proposes what it discovered to a cache of *parallel,
  implicit tables* under `\x07gc:` — `l/<from>/<to>` shortcuts and `q/<signature>` convergences — and
  every later run reads them back for free. `cache=on` (the default) feeds the cache and injects its
  shortcuts into the frontier; `cache=off` disables cache injection/write-back/serving and fixes its
  decay factor at 1; `cache=serve`
  additionally answers a repeated comparison from the stored convergence when the graph has not been
  written since. `GRAPH_CACHE stats/config/get/links/common/put/prune` inspects and steers it,
  `DEL graph_cache [scope=links|queries|all]` erases it. New response fields on `GRAPH_RECALL`:
  `cache=`, `cache_injected=`, `cache_links=`, `cache_common=`, `cache_decay=`,
  `decay_relations=`, `decay_profile=`.
- **Why it is a cache and not an index:** what is expensive here is not reading a node, it is
  *comparing many things to find what they share*. A convergence memoises that comparison whole; a
  shortcut memoises one hidden link that cost several hops to find. Both are throwaway — dropping
  them changes no answer, only its latency.
- **Why it trains instead of filling.** Admission is **sampled** (see
  [`graph_cache.go`](src/graph_cache.go)), recurrence is counted as `hits` *and* `observations` kept
  apart so usage probability is measurable, and a background maintainer prunes and halves counters
  continuously at a cadence set by free resources. Per **query shape** (hops, min_sources, direction,
  type filter, seed-count bucket → one of 64 slots) the cache tracks its own hit rate and raises or
  lowers that shape's admission bias, so the sampling budget follows the queries that actually read
  it back. After 32 samples that same evidence also adjusts recall decay by a quantized 0.75–1.25
  factor; `cache=off` makes it exactly neutral. Nothing about this needs a command: the prune action
  exists for operators and tests.
- **Owners:** [`graph_cache.go`](src/graph_cache.go),
  [`graph_cache_budget.go`](src/graph_cache_budget.go),
  [`micro_graph_cache.go`](src/micro_graph_cache.go),
  the hooks in [`graph_recall.go`](src/graph_recall.go), the epoch bump in [`graph.go`](src/graph.go),
  the store field/shutdown in [`database.go`](src/database.go), and the coordinator attachment in
  [`engine.go`](src/engine.go). **Tests:**
  [`graph_cache_test.go`](src/graph_cache_test.go), [`graph_decay_test.go`](src/graph_decay_test.go).
- **Constraints:** injection is bounded by `cache_limit` (default 64, max 256) and by the same
  activation `floor` as real spreading, so a fat cache cannot widen a recall past what was asked; a
  **truncated** run never memoises its convergence, because its "nothing in common" is a budget
  artifact and not a fact; `cache=serve` answers carry `cached: true` and no `via` path, which is
  why serving is opt-in while recording and injection are not. Admission is also bounded twice:
  `graph_cache_capacity` per database and `graph_cache_global_capacity` across the loaded Engine.
- **Persistence:** `GRAPH_CACHE config` writes the complete profile to `<db>/settings.ini`; the next
  open restores it, and `DB_CONFIG <name> graph_cache_*=…` reaches the same runtime configuration.
  The process ceiling is intentionally a startup-only `[server]`/environment setting, not a database
  setting. Reopened entry counts remain lazy: a completed maintenance lap adopts its live-row census,
  charges the shared coordinator, and the following page applies both capacities.

### Edge uncertainty + ambiguity — Shipped

- **Behavior:** an edge carries `confidence` (0–1), `modality` (a word on the ordered scale
  `ruled_out < unlikely < possible < probable < certain`, with aliases) and `ambiguity` (the group of
  mutually exclusive readings it belongs to). Either notation sets both. `GRAPH_AMBIGUITY_SET/GET/
  RESOLVE` write, read and collapse a whole alternative set; `WHERE` gained `edge.confidence`
  (number *or* word), `edge.modality` (word for `=`/`!=`, rank for the ordering operators) and
  `edge.ambiguity`.
- **Owners:** [`graph_uncertainty.go`](src/graph_uncertainty.go) + the record/upsert/predicate paths in
  [`graph.go`](src/graph.go). **Tests:** [`graph_uncertainty_test.go`](src/graph_uncertainty_test.go).
- **Constraints:** an edge that declares nothing reads as `certain`; belief fields **persist across a
  partial upsert** (unlike `weight`, which resets to 1.0) and are cleared with `confidence=-`; a group
  is normalized only when written through the `GRAPH_AMBIGUITY_*` commands and is anchored to one
  node's adjacency.

### Record tables (multi-field rows) — Shipped

- **Behavior:** `RECORD define/alter/compact/schema/tables/set/get/scan/select/index` plus `DEL records`. A table
  declares named fields with per-field byte widths; a row packs them side by side in one payload under
  `\x06rr:<table>/<generation>/<key>`. `alter add=`/`drop=` are schema-only — no row is rewritten —
  and `compact` is the explicit rewrite that reclaims a dropped field's bytes. `select` (also spelled
  `reduce`/`where`) evaluates bounded typed predicates in-process; `index` opts individual fields into
  hidden `\x08ri:` secondary indexes without changing the selection contract.
- **Owners:** [`record_schema.go`](src/record_schema.go) (shape + codec + `CHRS` file),
  [`record_table.go`](src/record_table.go) (rows), [`record_index.go`](src/record_index.go) (predicates
  + indexes), [`micro_record.go`](src/micro_record.go) (protocol), `microDelRecords` in
  [`micro_del.go`](src/micro_del.go).
- **Why:** the same key repeated under `cnt:`, `prob:` and `meta:` was three entries, three payloads
  and three round-trips describing one thing, with nothing keeping them consistent.
- **Clients:** wrapped by both binders — [`records.js`](binders/nodejs/lib/records.js) and
  [`records.py`](binders/python/cheetah_db/records.py) — including the client-side validation of a
  field declaration (type, width, reserved name) so a bad schema fails before the wire.
- **Constraints:** indexes are opt-in derived state and add a write per indexed field; unindexed
  selection is still bounded but may need several cursor pages. A compaction briefly doubles the
  table and enabled-index footprint until the old generation is purged.

### Per-database ad-hoc settings — Shipped

- **Behavior:** `DB_CREATE <name> [key=value …]` creates a database with settings that override the
  server's `[database]` defaults for that database alone, refusing an existing name; `DB_LIST` reports
  every database with its effective settings. Overrides given to `DATABASE`/`RESET_DB` are recorded the
  same way. `DB_CONFIG <name> [key=value …]` changes an existing database without retargeting the
  connection: payload/graph cache fields apply hot, unloaded handles report `on_open`, and trie
  geometry reports `reset`. They persist in `<data_dir>/<name>/settings.ini` and are re-read at every open.
- **Owners:** [`engine.go`](src/engine.go) (`CreateDatabase`, `resolveSettingsLocked`,
  `engineControlCommand`), [`config.go`](src/config.go) (file format, `validateDatabaseName`).
- **Clients:** `admin.createDatabase`/`configureDatabase`/`listDatabases`/`useDatabase`/`resetDatabase`
  (snake_case in Python) in both binders,
  which also refuse a setting name the server does not know before sending it.
- **Constraint:** trie geometry still needs `RESET_DB`, or an export and import, because
  `pairs/format.dat` is authoritative.

<a id="feature-binary-protocol"></a>
### Byte-wise (binary) protocol — Shipped

**Files:** [`binary_protocol.go`](src/binary_protocol.go), [`command_index.go`](src/command_index.go),
[`binary_profile.go`](src/binary_profile.go), [`micro_alias.go`](src/micro_alias.go),
[`server.go`](src/server.go). **Tests:** [`binary_protocol_test.go`](src/binary_protocol_test.go).
**Clients:** [`binders/nodejs/lib/binary.js`](binders/nodejs/lib/binary.js) +
[`lib/alias.js`](binders/nodejs/lib/alias.js), [`binders/python/cheetah_db/binary.py`](binders/python/cheetah_db/binary.py)
+ [`alias.py`](binders/python/cheetah_db/alias.py).

The text protocol spells everything as a string: `42` is two bytes, `0.25` four, a 32-byte key sixty-
four in hex, the command name up to twenty-three. A TCP connection can instead send **frames** — the
command as a 2-byte index, each value in its own type. A connection declares itself binary with its
first byte (`0xC7`), which no text command can start with.

**The design decision that everything else follows from:** it is a *codec*, not a second command
surface. A request frame decodes into the canonical command line and continues down the ordinary
path; the answer line is encoded back. So the layer knows nothing about the commands it carries and
never needs editing when one is added — the same property that makes `BATCH` general. Response fields
are typed by round-trip equality, which needs no per-command table and guarantees a client rebuilding
the line gets the original.

**Where widths come from:** the tag (explicit, wins), the table's persisted profile, the session
defaults, then 8/8/8. The profile is per *database* rather than per client because two writers must
encode a table identically; it applies to the arguments after `table=` in a frame.

**What `ALIAS` is for:** the command index is derived from the server's inventory, so it moves when
the inventory moves — the ids are deliberately not a frozen wire contract. `ALIAS digest`/`list`/
`get`/`keys`/`types`/`profile` publish it, and the handshake ack ships the digest, the epoch and both
tables in full.

**Recurring trap:** a client transcoding a text line must state **every** numeric width outright. A
float written 8 bytes wide but tagged "resolve it" is read at the session's 4 and comes out as
`1.625`; a transcoder cannot know which table an arbitrary line addresses. Width 0 is only for a
caller that has loaded the table's profile. A second one, found the same way: an `INSERT` payload
carrying base64 padding must not be cut at its `=` — both binders gate that on an argument-name
pattern. A third: the Node command layers represent UTF-8 payload bytes as latin1 code units for the
text socket. `encodeCommandLine` must preserve that byte spelling when it builds a binary string
value; encoding those code units as UTF-8 a second time turns `é` into `Ã©` after `fromWire`.

### Prediction tables + context matrices — Shipped (GPU path simulated)

- **Behavior:** `PREDICT_SET/QUERY/TRAIN/CTX/INHERIT(+batch/async)/BACKEND/BENCH` over fixed-byte
  tables with context-matrix weighting and multi-window merges. The optional conventional table
  `graph_recall_decay` supplies relation-specific recall factors from complete `carry`/`stop` rows;
  recall reads it without creating it.
- **Owners:** [`prediction_table.go`](src/prediction_table.go), [`prediction_manager.go`](src/prediction_manager.go),
  [`jobs.go`](src/jobs.go) + [`micro_job.go`](src/micro_job.go) for the async inherit.
- **Constraints:** the "GPU" backend is `webgpu-simulated` (CPU fan-out), not a real WebGPU binding.
  **Gaps:** driving `PREDICT_TRAIN` from ingest is a *client-side* TODO, not a server gap.

### Command-path performance — Shipped (measured)

- **Behavior:** no protocol change; the same responses, cheaper. Found with
  [`BenchmarkCommandMix`](src/command_perf_bench_test.go) on a stride-2 database (2,000 values/
  pairs/records, 500 nodes × 4 edges), Apple M1 Pro, macOS/APFS, against the previous revision:

  | Command | Before | After | What it was |
  | --- | --- | --- | --- |
  | `PAIR_SET` (fresh key) | 456 µs | 34 µs | create → close → reopen of every new node file |
  | `GRAPH_EDGE_SET` | 548 µs | 73 µs | the same, three keys per edge |
  | `PAIR_SUMMARY` (20-key prefix) | 593 µs, 7.4 MB | 36 µs, 38 KB | task queue sized on 65,792 branches |
  | `PREDICT_QUERY` | 89 µs | 0.9 µs | `ReadDir` of the database directory per call |
  | `GRAPH_RECALL` (2 seeds, 2 hops) | 1.48 ms, 1.2 MB | 0.52–0.92 ms, 0.28–0.44 MB | `stat` per recall, uncached main-key `pread`, over-sized preallocation, `time.Now` per IO |
  | `READ` | 1.37 µs | 0.52 µs | main-key `pread` |
  | `PAIR_GET` | 2.8 µs | 1.5 µs | per-call `Sprintf` label, closure per IO, LIST body copy |

  Eight concurrent readers (`BenchmarkCommandMixParallel`, `-cpu 8`): `READ` 1,670 → 211 ns/op,
  `PAIR_GET` 3,027 → 928, `GRAPH_NEIGHBORS` 26.8 → 8.5 µs, `RECORD_GET` 3.5 → 1.4 µs. Before, eight
  cores read `READ` slower than one.
- **Owners:** [`file_manager.go`](src/file_manager.go), [`tables.go`](src/tables.go),
  [`cache.go`](src/cache.go), [`jump_store.go`](src/jump_store.go),
  [`prediction_manager.go`](src/prediction_manager.go), [`database.go`](src/database.go),
  [`graph.go`](src/graph.go)/[`graph_recall.go`](src/graph_recall.go) (initial capacities).
  The contracts each change must keep are under [Critical contracts](#critical-implementation-contracts).
- **Second round** (shared node files, in-memory node views, decoded-edge memo, batched cache
  counters), same benchmark at 10,000 iterations, mean of two interleaved runs per build:

  | Command | Before | After |
  | --- | --- | --- |
  | `PAIR_GET` | 1.14 µs | 0.41 µs |
  | `PAIR_SET` (existing / fresh key) | 5.5 / 40 µs | 4.6 / 10 µs |
  | `PAIR_SCAN` | 12.9 µs | 5.0 µs |
  | `PAIR_SUMMARY` | 21.9 µs | 15.7 µs |
  | `GRAPH_NEIGHBORS` | 22.0 µs | 9.4 µs |
  | `GRAPH_DEGREE` | 4.5 µs | 1.5 µs |
  | `GRAPH_EDGE_SET` | 34 µs | 14 µs |
  | `GRAPH_QUERY` | 22.3 µs | 12.0 µs |
  | `GRAPH_RECALL` | 801 µs | 312 µs |
  | `RECORD_GET` / `RECORD_SET` | 3.2 / 4.0 µs | 2.6 / 2.6 µs |

  `READ`, `INSERT`, `EDIT` and `PREDICT_QUERY` are unchanged within run-to-run noise.
- **Third round** (main-key pages, buffered jump records, remembered typo repairs, lighter recall),
  medians of three alternating runs: `PAIR_SET` existing / fresh 6.7 / 10.3 → 0.66 / 4.5 µs, free-text
  recall p50 1.90 → 1.17 ms, synthetic load 8,436 → 9,983 edges/s. Direct synchronous value writes were
  tried and dropped: WebNLG loading got slower.
- **Gaps:** a free-text recall spends most of its time resolving seeds; `INSERT`/`EDIT` are bound by a
  synchronous main-key `pwrite` by design. See [`NEXT_STEPS.md`](NEXT_STEPS.md).

### Cluster fork scheduling — Shipped topology / partial migration

- **Behavior:** `CLUSTER_UPDATE`/`CLUSTER_STATUS`/`FORK_ASSIGN`/`CLUSTER_MOVE`/`CLUSTER_GOSSIP` place
  forks on nodes; `CLUSTER_MOVE` builds a `forkTransferPayload` (trie + prediction entries) and gossips
  it to peers.
- **Owners:** [`cluster_scheduler.go`](src/cluster_scheduler.go), [`cluster_gossip.go`](src/cluster_gossip.go),
  cluster handlers in [`database.go`](src/database.go).
- **Gaps:** forced-assignment **overrides are not persisted** across restarts; only topology survives.

<a id="pitfall-vestigial-references"></a>
### Pitfall: vestigial parent-monorepo references

- **Symptom / wrong assumption:** docs mention `cd cheetah-db`, `cheetah-db/AGENTS.md` (or its old
  name `AI_REFERENCE.md`), `src/train.py`, `src/helpers/char_tree_similarity.py`, `DBSLM_BACKEND`, or
  SQLite fallback — an agent assumes those paths exist here and wastes time looking.
- **Cause:** this repo was extracted from a `cheetah-db/` subdirectory of a Python project; prose docs
  ([`CONCEPTS.md`](CONCEPTS.md), `studies/*`) still speak from that vantage.
- **Safe pattern:** treat all Python/SQLite/`DBSLM_*`/`cheetah-db/`-subpath references as an external
  client. The server here is the whole product; there is no nested `cheetah-db/`, and a
  `cheetah-db/AGENTS.md` path in those notes means *this* file at the repository root.
- **`src/` is a name collision, not a match.** This repo now keeps its **Go** server under
  [`src/`](src/); the client project also has a `src/`, holding Python. A `src/train.py`, `src/db_slm/…`
  or `src/helpers/…` path is always the external client — nothing under `src/` here is Python.

<a id="pitfall-doc-command-drift"></a>
### Pitfall: documented commands that don't exist

- **Symptom:** scripting `RECYCLE <value_size>` or a standalone TCP `CURSOR <token>` returns
  `ERROR,unknown_command`; `EDIT:<size> <key> <payload>` does too.
- **Cause:** older revisions of [`README.md`](README.md) listed the first two, and its synopsis gave
  `EDIT` an `INSERT`-style `:<size>` suffix. [`ExecuteCommand`](src/database.go) implements none of
  them: `CURSOR` exists only as a *clause inside* `GRAPH_QUERY`, and `EDIT` is matched by exact
  equality (only `INSERT` is matched by prefix), taking its size from the payload. All three are
  corrected in the current README.
- **Safe pattern:** the authoritative command list is the `ExecuteCommand` switch plus the front-end
  `DATABASE`/`RESET_DB`/`EXIT`. Continue a scan with `PAIR_SCAN <prefix> <limit> <cursor>`.

<a id="pitfall-jump-nodes"></a>
### Pitfall: prefix overlaps in the trie (jump collapse/split)

- **Symptom:** a key that shares a prefix with another is stored but unreadable, or a delete takes
  siblings (or a whole subtree) with it. Four such defects existed and are now fixed and pinned by
  [`TestJumpTerminalOverlaps`](src/pair_adaptive_test.go) +
  [`TestPairSetGetDeleteRoundTrip`](src/pair_scan_test.go): a strict-prefix key being rejected, a
  terminal beside a jump reading back as not-found, delete dropping a sibling, and — at stride 2
  only — `PAIR_GET` missing keys parked behind an unaligned branch.
- **Causes, all one rule broken:** terminal, child and jump are *independent* flags, and a node's
  chunks do not always start where the stride says.
  - A key can end on an entry that also carries a child or a jump, so **every** path must test "does
    the key end here?" **before** following the jump (`lookupPairAt`, `insertPairAt`,
    `deletePairAt`); a jump beside a terminal only holds longer keys.
  - Splitting a jump re-inserts the old tail with `insertSuffixWithContinuation`, which for an
    odd-length tail parks a **1-byte branch with a continuation** — from there down the child node
    starts at an odd offset. Readers must fall back to that short branch when the stride-aligned one
    is empty; [`selectPairBranch`](src/database.go) is the single place that decides, and lookup,
    insert, delete and prefix resolution all go through it.
  - The second return value of `deletePairAt`/`deleteWithinJump` means "**this node** is now empty"
    (`PairTable.IsEmpty`), never "this entry is now empty" — the caller deletes the child table on
    it, so the entry-level answer wipes live siblings.
  - `collectSingleBranchPath` refuses to collapse a path through an entry that is terminal *and*
    continues: a jump carries exactly one terminal, the one at its end.
- **Safe pattern:** never infer one flag from another; route every key walk through
  `selectPairBranch`; exercise prefix-sharing insert+get+delete cycles on **both** strides when
  touching [`database.go`](src/database.go) trie mutation or [`jump_store.go`](src/jump_store.go).
  **Status:** working, with randomized cross-stride coverage; regression risk stays high.

<a id="pitfall-graph-direction"></a>
### Pitfall: `GRAPH_QUERY` direction mirroring

- **Symptom:** `MATCH (id='luna')<-[:owns]-(*)` returned `matches=0` at one hop while
  `GRAPH_NEIGHBORS id=luna direction=in type=owns` returned the edge — and the *same* query with
  `HOPS 1..2` worked, because only the single-hop path was wrong.
- **Cause:** on `direction=in` the scan prefix is the target's `adj/in` index, so every returned edge
  has `To == plan.Left.ID` and `From ==` the far endpoint. `executeGraphQuerySingleHop` mirrored
  `rightIDFilter` and the right-hand node id but still matched `plan.Left` against `edge.From`, which
  an ID-anchored left pattern can never satisfy.
- **Safe pattern:** the `MATCH` patterns are **positional** (left = anchor, right = far endpoint) while
  predicates are **edge-oriented** (`from.id`/`to.id` are the record's own fields). Any branch that
  reads an endpoint must derive both from `plan.Direction` in one place:
  `leftNodeID, rightNodeID := edge.From, edge.To` then swap when `direction == "in"`. Pinned by
  [`TestGraphQueryReverseSingleHopMatchesInAdjacency`](src/graph_test.go), which asserts the reverse
  single hop equals the `GRAPH_NEIGHBORS direction=in` result.

<a id="pitfall-cli-tcp-parity"></a>
### Pitfall: CLI/TCP command divergence

- **Symptom:** a connection-scoped command works over TCP but not the CLI (or vice-versa).
- **Cause:** `DATABASE`/`RESET_DB` are duplicated in [`main.go`](src/main.go) `runCLI` and
  [`server.go`](src/server.go) `handleConnection`; everything else routes through `ExecuteCommand`.
- **Safe pattern:** put new logic in `ExecuteCommand` whenever possible; if it needs the engine but
  not the connection, put it in `engineControlCommand` ([`engine.go`](src/engine.go)) — both
  front-ends call it, so there is one implementation (`DB_CONFIG`, `DB_CREATE`, `DB_LIST`, `DB_EXPORT`, `DB_IMPORT`). Only a genuinely
  connection-scoped command justifies editing both front-ends together.

---

## Interface ownership map

The protocol surface is the `ExecuteCommand` switch in [`database.go`](src/database.go) (authoritative)
plus the two front-end handlers. There is no generated API manifest.

| Command(s) | Owner |
| --- | --- |
| `DATABASE`, `RESET_DB`, `EXIT` (connection-scoped) | [`main.go`](src/main.go) `runCLI`, [`server.go`](src/server.go) `handleConnection`, [`engine.go`](src/engine.go) |
| `DB_CONFIG`, `DB_CREATE`, `DB_LIST` (engine-scoped) | [`engine.go`](src/engine.go) `engineControlCommand`, called by both front-ends |
| `DB_EXPORT`, `DB_IMPORT` (engine-scoped, also `JOB submit`) | [`database_transfer.go`](src/database_transfer.go), [`database_export.go`](src/database_export.go), [`database_import.go`](src/database_import.go) |
| `PAIR_PACK` (micro-command, also `JOB submit`) | [`pair_convert.go`](src/pair_convert.go) |
| `ALIAS`, `BATCH`, `DEL`, `GRAPH_CACHE`, `GRAPH_WORDS`, `JOB`, `RECORD` (micro-commands) | [`micro_alias.go`](src/micro_alias.go), [`batch.go`](src/batch.go), [`micro_del.go`](src/micro_del.go), [`micro_graph_cache.go`](src/micro_graph_cache.go), [`micro_job.go`](src/micro_job.go), [`jobs.go`](src/jobs.go), [`micro_record.go`](src/micro_record.go) |
| `ALIAS list/get/keys/types/profile/digest` | [`micro_alias.go`](src/micro_alias.go), [`command_index.go`](src/command_index.go), [`binary_profile.go`](src/binary_profile.go) |
| The binary framing itself (no command of its own — a codec over every line) | [`binary_protocol.go`](src/binary_protocol.go), [`server.go`](src/server.go) `handleBinaryConnection` |
| `RECORD define/alter/compact/schema/tables/set/get/scan/select/reduce/where/index`, `DEL records` | [`micro_record.go`](src/micro_record.go), [`record_table.go`](src/record_table.go), [`record_index.go`](src/record_index.go), [`record_schema.go`](src/record_schema.go) |
| `DELETE`, `PAIR_DEL`, `PAIR_PURGE`, `GRAPH_NODE_DEL`, `GRAPH_EDGE_DEL`, `PAIR_REDUCE_ASYNC/_STATUS/_FETCH`, `PREDICT_INHERIT_ASYNC/_STATUS/_FETCH`, `GRAPH_RECALL_ASYNC/_STATUS/_FETCH` (aliases over the above) | [`command_alias.go`](src/command_alias.go) |
| `INSERT`, `READ`, `EDIT` | [`commands.go`](src/commands.go) |
| `PAIR_SET(_HIDDEN)`, `PAIR_GET` | [`commands.go`](src/commands.go) |
| `PAIR_SCAN`, `PAIR_SUMMARY` | [`database.go`](src/database.go) (`PairScanWithOptions`, `PairSummaryWithOptions`) |
| `PAIR_REDUCE` | [`database.go`](src/database.go) + [`reducers.go`](src/reducers.go); its async forms go through [`jobs.go`](src/jobs.go) |
| `GRAPH_NODE_*`, `GRAPH_EDGE_*`, `GRAPH_NEIGHBORS`, `GRAPH_DEGREE`, `GRAPH_NEIGHBOR_TYPES`, `GRAPH_QUERY` | [`graph.go`](src/graph.go), [`graph_lookup.go`](src/graph_lookup.go), [`graph_query.go`](src/graph_query.go), [`graph_query_parse.go`](src/graph_query_parse.go), [`graph_query_expr.go`](src/graph_query_expr.go), [`graph_query_cache.go`](src/graph_query_cache.go), [`graph_query_cursor.go`](src/graph_query_cursor.go), [`graph_query_bindings.go`](src/graph_query_bindings.go), [`graph_query_select.go`](src/graph_query_select.go) |
| `GRAPH_AMBIGUITY_SET/GET/RESOLVE` | [`graph_uncertainty.go`](src/graph_uncertainty.go) |
| `GRAPH_RECALL` (including bounded complete references, adaptive decay, and the shared sync/job execution path), `GRAPH_SIMILAR`, `GRAPH_TERM_INDEX` | [`graph_recall.go`](src/graph_recall.go), [`graph_lookup.go`](src/graph_lookup.go), [`graph_decay.go`](src/graph_decay.go), [`graph_term_index.go`](src/graph_term_index.go), [`micro_job.go`](src/micro_job.go) |
| `GRAPH_CACHE stats/config/get/links/common/put/prune`, `DEL graph_cache` | [`micro_graph_cache.go`](src/micro_graph_cache.go), [`graph_cache.go`](src/graph_cache.go), [`graph_cache_budget.go`](src/graph_cache_budget.go), [`engine.go`](src/engine.go) |
| `GRAPH_SUGGEST` | [`graph_suggest.go`](src/graph_suggest.go) |
| `GRAPH_WORDS learn/get/stats/compare`, `DEL graph_words` | [`micro_graph_words.go`](src/micro_graph_words.go), [`graph_words.go`](src/graph_words.go) |
| `PREDICT_*` | [`prediction_table.go`](src/prediction_table.go), [`prediction_manager.go`](src/prediction_manager.go), [`jobs.go`](src/jobs.go) |
| `CLUSTER_UPDATE/STATUS/MOVE/GOSSIP`, `FORK_ASSIGN` | [`cluster_scheduler.go`](src/cluster_scheduler.go), [`cluster_gossip.go`](src/cluster_gossip.go) |
| `SYSTEM_STATS`, `LOG_FLUSH`, `FILE_CHECKPOINT` | [`database.go`](src/database.go), [`resource_monitor.go`](src/resource_monitor.go), [`logger.go`](src/logger.go), [`file_manager.go`](src/file_manager.go) |

Full argument syntax and response grammar live in [`README.md`](README.md#command-reference); verify
any command against the switch before relying on the README.

On the client side of the same surface, [`binders/nodejs/lib/protocol.js`](binders/nodejs/lib/protocol.js)
and [`binders/python/cheetah_db/protocol.py`](binders/python/cheetah_db/protocol.py) own the
encode/parse half, and the `kv`/`graph` modules beside each own the per-command spellings. Changing
a response line without changing **both binders** ships a client that parses the old one.

---

## Build, run, test, and debug

Prerequisite: Go 1.24+ (module declares `go 1.24.4`; developed against the 1.25 toolchain). No CGO,
no external services. One Go module is required, `golang.org/x/text` (Unicode normalization), so the
first build needs network access or a filled module cache.

Build the server (produces the untracked `cheetah-server`):

```bash
bash build.sh            # release build (-s -w, -trimpath); --clean/--debug/--verbose available
```
```bash
go build -o cheetah-server ./src    # equivalent plain build
```

Build everything including the demo/gold targets:

```bash
go build ./...
```

Run:

```bash
./cheetah-server                 # interactive CLI + TCP listener on 0.0.0.0:4455
```
```bash
CHEETAH_HEADLESS=1 ./cheetah-server   # TCP only, no CLI (use under screen/tmux)
```

Test, vet, format:

```bash
go test ./src                    # unit tests (fast; benchmark stays gated off)
```
```bash
go test -race ./src              # required for the ManagedFile handle-lifecycle test
```
```bash
go vet ./... && gofmt -l .       # both silent on a clean tree
```

Test the Node binder ([`binders/nodejs/`](binders/nodejs/) — a client, so `go test` never sees it;
needs Node 18+, no npm install):

```bash
cd binders/nodejs && node --test test/*.test.js
```
```bash
cd binders/nodejs && CHEETAH_INTEGRATION=1 node --test test/*.test.js   # builds + boots the server
```

Test the Python binder ([`binders/python/`](binders/python/) — also a client; needs Python 3.10+, no
pip install):

```bash
cd binders/python && python3 -m unittest discover -s tests -t .
```
```bash
cd binders/python && CHEETAH_INTEGRATION=1 python3 -m unittest discover -s tests -t .   # builds + boots the server
```

Throughput benchmark (writes a client-rotated log; long-running):

```bash
CHEETAHDB_BENCH=1 go test -run TestCheetahDBBenchmark -count=1 -v ./src
```

Adaptive pair-index comparison (storage + throughput, adaptive vs always-dense, both strides;
~4 min at the default 20k keys, tune with `CHEETAHDB_ADAPTIVE_BENCH_KEYS`):

```bash
CHEETAHDB_ADAPTIVE_BENCH=1 go test -run TestAdaptivePairIndexBenchmark -count=1 -v -timeout 1800s ./src
```

Graph speed and recall quality on WebNLG plus a synthetic graph (about 30 s; needs
`studies/datasets/web_nlg`):

```bash
CHEETAHDB_GRAPH_BENCH=1 go test -run TestGraphQualityBenchmark -count=1 -v ./src
```

Cross-compile (Windows builds cleanly):

```bash
GOOS=windows go build -o cheetah-server.exe ./src
```

Run the WebNLG graph demo against a **running** server:

```bash
go run ./demo/graph-web_nlg --addr 127.0.0.1:4455 --database graph_web_nlg_demo --reset-db \
  --dataset studies/datasets/web_nlg
```

Run the automated end-to-end graph pipeline test instead — it builds and boots the server itself
(no manual server, no big dataset; it generates a small synthetic one) and asserts on the result:

```bash
CHEETAH_WEBNLG_E2E=1 go test -run TestWebNLGEndToEnd -count=1 -v ./demo/graph-web_nlg
```

Debug: set `CHEETAH_LOG_LEVEL=3` (or `debug`) for command/reducer/trie traces; call `SYSTEM_STATS`
for live CPU/IO/cache metrics; `LOG_FLUSH` to dump the in-memory log ring; `FILE_CHECKPOINT` to force
a mid-run flush.

**No release/packaging/migration tooling exists** in this repo beyond `build.sh`; distribution is the
single binary.

### Configuration reference

Settings resolve as: `config.ini` (or `CHEETAH_CONFIG_PATH`) → environment overrides → normalize.
Per **database**, one more layer follows: `[database]` defaults → `<data_dir>/<name>/settings.ini` →
the overrides passed to `DB_CONFIG`/`DB_CREATE`/`DATABASE`/`RESET_DB` (which are then written back to that file).
There are no environment variables for a single database — the file *is* the per-database channel.

Environment variables read by the server (all verified in-tree):

- **Server:** `CHEETAH_CONFIG_PATH`, `CHEETAH_LISTEN_ADDR`, `CHEETAH_DATA_DIR`, `CHEETAH_EXPORT_DIR` (default
  `<data_dir>_exports`), `CHEETAH_DEFAULT_DB`,
  `CHEETAH_TCP_KEEPALIVE_SECONDS`, `CHEETAH_MAX_PAIR_TABLES`, `CHEETAH_PAIR_INDEX_BYTES`,
  `CHEETAH_HEADLESS`, `CHEETAH_LOG_LEVEL`.
- **Adaptive pair index:** `CHEETAH_ADAPTIVE_PAIR_INDEX` (default on; accepts `1/0`, `true/false`,
  `yes/no`, `on/off`), `CHEETAH_PAIR_LIST_MAX_BYTES` (default 4096),
  `CHEETAH_PAIR_LIST_MAX_FILL_PERCENT` (default 0 = off), `CHEETAH_PACKED_PAIR_NODES` (default on,
  same boolean dialect). All only apply when a database is **created** (or rebuilt by `DB_IMPORT`) —
  thereafter `pairs/format.dat` wins ([`pair_format.go`](src/pair_format.go)).
- **Trie nodes in memory** ([`pair_view.go`](src/pair_view.go)): `CHEETAH_PAIR_NODE_CACHE_MB`
  (default 64, per open database; a value that is not a positive integer means the default).
- **Main-key slots:** `CHEETAH_SHARDED_KEY_SLOTS` (default off, same boolean dialect) and
  `CHEETAH_KEY_SLOT_BITS` (1..16, default 12). Both are creation-time settings pinned by
  `main_keys.format.dat` ([`key_format.go`](src/key_format.go)).
- **Payload cache:** `CHEETAH_PAYLOAD_CACHE_ENTRIES`, `CHEETAH_PAYLOAD_CACHE_MB`,
  `CHEETAH_PAYLOAD_CACHE_BYTES` (any `=0` disables caching).
- **Managed-file cache** ([`file_manager.go`](src/file_manager.go)): `CHEETAH_FLUSH_WORKERS`,
  `CHEETAH_CACHE_IDLE_SECONDS`, `CHEETAH_CACHE_FORCE_SECONDS`, `CHEETAH_CACHE_SWEEP_SECONDS`,
  `CHEETAH_CACHE_STATS_SECONDS`, `CHEETAH_CACHE_PRESSURE_HIGH`, `CHEETAH_CACHE_PRESSURE_LOW`,
  `CHEETAH_CACHE_WRITE_WEIGHT`, `CHEETAH_CACHE_READ_WEIGHT`.
- **Graph term index** ([`graph_recall.go`](src/graph_recall.go),
  [`graph_term_index.go`](src/graph_term_index.go)): `CHEETAH_GRAPH_TERM_INDEX`
  (default on; `0/false/no/off/disable(d)` turns off the automatic maintenance on node write —
  `GRAPH_TERM_INDEX action=rebuild` indexes regardless, since it is an explicit request).
- **Graph association cache** ([`graph_cache.go`](src/graph_cache.go),
  [`graph_cache_budget.go`](src/graph_cache_budget.go)): `CHEETAH_GRAPH_CACHE`
  (default on; `0/false/off/no` sets the server-wide enabled default to off) and
  `CHEETAH_GRAPH_CACHE_GLOBAL_CAPACITY` (default 65,536; `0` removes the process ceiling). Everything
  else is tuned live per database with `GRAPH_CACHE config` or `DB_CONFIG`;
  the profile is persisted in that database's `settings.ini`.
- **Prediction:** `CHEETAH_PREDICT_DEEPEN`, `CHEETAH_PREDICT_FLUSH_MILLIS`,
  `CHEETAH_PREDICT_PURGE_THRESHOLD`, `CHEETAH_PREDICT_MERGER`.
- **Cluster:** `CHEETAH_NODE_ID`, `CHEETAH_TRACK_STANDALONE_FORKS`.
- **Benchmark (test only):** `CHEETAHDB_BENCH`, `CHEETAHDB_BENCH_DURATION`,
  `CHEETAHDB_BENCH_WORKERS`, `CHEETAHDB_BENCH_VALUE_SIZE`,
  `CHEETAHDB_BENCH_SHARDED_KEYS`; `CHEETAHDB_GRAPH_BENCH=1` for the graph quality benchmark, with
  `CHEETAHDB_GRAPH_BENCH_STRIDE` (1 or 2) and `CHEETAHDB_GRAPH_BENCH_SYNTH` (synthetic graph size, 0
  skips it).
- **Demo end-to-end (test only):** `CHEETAH_WEBNLG_E2E=1` gates
  [`TestWebNLGEndToEnd`](demo/graph-web_nlg/main_test.go), which builds + boots the server and drives
  the demo over TCP. `CHEETAH_WEBNLG_REAL=1` adds a real dataset slice;
  `CHEETAH_WEBNLG_TRAIN` selects its size (300 by default, 0 = all). Read by the
  test harness, **not** by the server.

`DBSLM_*` and `CHEETAH_REDUCE_*`/`CHEETAH_PAIR_REGISTER_*`/`CHEETAH_PREDICT_INHERIT_ASYNC` variables
seen in old docs are **client-side**; the server does not read them.

---

## Test ownership map

| Subsystem / contract | Focused test |
| --- | --- |
| Binary frames decode to the canonical line (every type, both escapes) | [`TestBinaryRequestDecodesToCanonicalLine`, `TestBinaryRequestByNameAndSuffix`, `TestBinaryRequestEnumCarriesCommandName`, `TestBinaryRequestRejectsUnrepresentableValue`](src/binary_protocol_test.go) |
| A response frame re-reads as the exact response line | [`TestBinaryResponseRoundTrip`, `TestBinaryResponseErrorKeepsWholeReason`, `TestBinaryResponseTypesNumbers`](src/binary_protocol_test.go) |
| A table's numeric profile changes what the same bytes mean | [`TestBinaryWidthsFollowTableProfile`, `TestNumericProfilePersistsAcrossReopen`](src/binary_protocol_test.go) |
| The command index covers the inventory and is digest-stable | [`TestCommandIndexCoversEveryRoutableName`, `TestCommandIndexBuiltinsCovered`, `TestCommandIndexDigestIsStable`](src/binary_protocol_test.go) |
| Handshake negotiation + a binary connection over a real socket | [`TestHandshakeNegotiatesWidths`, `TestBinaryConnectionOverSocket`, `TestBinaryEndToEndOverExecute`](src/binary_protocol_test.go) |
| `ALIAS` answers describe the index and the profiles | [`TestAliasCommandDescribesTheIndex`, `TestAliasProfileReadsAndWrites`](src/binary_protocol_test.go) |
| Size-changing `EDIT` relocates + recycles | [`TestEditResizesValues`](src/benchmark_test.go) |
| Equal-size payload inserts reserve distinct slots across reopen | [`TestEqualSizeInsertsReserveDistinctValueSlots`](src/key_recycle_test.go) |
| A queued value write overlays an EOF and is readable immediately | [`TestValuesTablePendingWriteIsImmediatelyReadable`](src/key_recycle_test.go) |
| Sharded keys: concurrent uniqueness/read/pair/reopen, exclusive adaptive leases, lane-local recycling, pinned-format guards | [`key_slots_test.go`](src/key_slots_test.go) |
| Shared node container ≡ ordered map across deletes, evictions and reopens (both strides) | [`TestPackedNodesMatchModelAcrossReopen`](src/pair_pack_test.go) |
| Slot growth, owner check, id reuse after clean close only, copy without close, format pinning and version refusal | [`TestPackedNodeGrowsThroughSlotClasses`, `TestPackedNodeRejectsForeignSlot`, `TestPackedNodeIDsAreReusedOnlyAfterCleanClose`, `TestPackedDatabaseOpensAfterCrash`, `TestPackedFormatIsPinnedAtCreation`, `TestPairFormatRefusesUnknownVersion`](src/pair_pack_test.go) |
| `PAIR_PACK`: same trie as a model map, nodes at the slot limit, concurrent writes, interruption before and after the commit, close mid-way, corrupt node, command surface | [`pair_convert_test.go`](src/pair_convert_test.go) (`-race`) |
| Bottom-up builder ≡ insertion in every container; unsorted keys refused | [`TestPairBuilderMatchesInsertedTrie`, `TestPairBuilderRefusesUnsortedKeys`](src/pair_build_test.go) |
| Export → import keeps keys, names, hidden flags and side files; no dead space; geometry rules | [`TestExportImportRoundTrip`, `TestImportLeavesNoDeadSpace`, `TestImportGeometry`](src/database_transfer_test.go) |
| Damaged or forged export files are refused and leave nothing behind | [`TestImportRefusesDamagedFiles`, `TestImportRefusesForgedContents`](src/database_transfer_test.go) |
| An export is one instant under writes, and reads answer meanwhile | [`TestExportIsOneInstantUnderWrites`, `TestReadsAnswerWhileAnExportRuns`](src/database_transfer_test.go) (`-race`) |
| `replace=1`: other connections follow, an interrupted swap is finished or dropped, a close stops an export | [`TestReplacedDatabaseServesOtherConnections`, `TestInterruptedImportIsFinishedOrDropped`, `TestExportStopsWhenTheDatabaseCloses`, `TestTransferCommandSurface`](src/database_transfer_test.go) |
| Lock-free node reads and scans never lose a stable key during churn; view cache byte budget | [`TestPackedReadsStayConsistentDuringChurn`, `TestPairNodeViewsStayWithinBudget`](src/pair_pack_test.go) (`-race`) |
| A cached write is never lost to eviction, flush order or a cache switch | [`TestManagedFileKeepsNeighboursUnderSectorPressure`, `TestManagedFileCacheSwitchKeepsWrites`, `TestManagedFileCacheSwitchKeepsNeighbours`](src/file_manager_test.go) |
| Adaptive container ≡ always-dense (set/get/scan/delete, both strides) | [`TestAdaptiveMatchesFixed`](src/pair_adaptive_test.go) |
| LIST→DENSE densify + ordered `PopulatedBranchIndices` over a sparse body | [`TestPairTableListToDense`](src/pair_adaptive_test.go) |
| LIST insert/replace/delete ordering + count | [`TestPairTableListDelete`](src/pair_adaptive_test.go), [`TestAdaptivePairListLifecycle`](src/pair_adaptive_test.go) |
| Legacy-directory guard (including failed-open handle cleanup) + format marker pinned across reopen | [`TestPairFormatGuardRejectsLegacy`](src/pair_adaptive_test.go), [`TestPairFormatPinnedAcrossReopen`](src/pair_adaptive_test.go) |
| Adaptive vs fixed storage/throughput comparison | [`TestAdaptivePairIndexBenchmark`](src/pair_adaptive_bench_test.go) (`CHEETAHDB_ADAPTIVE_BENCH=1`) |
| Prefix overlaps: terminal beside a jump, sibling-safe delete, strict-prefix keys | [`TestJumpTerminalOverlaps`](src/pair_adaptive_test.go) |
| Set/get/delete/scan round trip over overlapping keys, both strides | [`TestPairSetGetDeleteRoundTrip`](src/pair_scan_test.go) |
| Concurrent shared-prefix `PAIR_SET` retains every acknowledged mapping | [`TestConcurrentPairSetSharedAncestors`](src/pair_scan_test.go) |
| Payload cache: exact shard shares, sharded invalidation, cumulative counters across a relayout | [`TestPayloadCacheShardedLayoutKeepsTotalsAndCounters`](src/cache_test.go) |
| Main-key pages are write-through, survive slot collisions and stay current while they fill | [`TestMainKeyRowCacheIsWriteThrough`, `TestMainKeyPagesStayCurrentWhileFilling`](src/cache_test.go) (`-race`) |
| Jumps are readable while they wait, and reach disk before the nodes that name them | [`TestJumpsAreReadableWhileTheyWait`, `TestJumpsReachDiskBeforeTheNodesThatNameThem`](src/jump_buffer_test.go) |
| Distinct routes reinforce a node, echoes do not, one hop stays exact | [`TestGraphRecallReinforcesDistinctRoutes`](src/graph_recall_test.go) |
| Remembered typo repairs follow the index | [`TestGraphTermRepairsFollowTheIndex`](src/graph_recall_test.go) |
| `GRAPH_SUGGEST`: proposals, filters, determinism, nothing written, bounds and errors | [`TestGraphSuggestProposesWhatSimilarNodesHave`, `TestGraphSuggestBoundsAndErrors`](src/graph_suggest_test.go) |
| Lock-free jump-cache reads never lose a confirmed key while writes split the jumps they cross (both strides, `-race`) | [`TestConcurrentPairReadsDuringJumpSplits`](src/pair_scan_test.go) |
| Prefixes ending mid-branch at stride 2 (scan + summary) | [`TestPairScanMidChunkPrefix`](src/pair_scan_test.go), [`TestPairScanPrefixParityAcrossStrides`](src/pair_scan_test.go) |
| `PAIR_SUMMARY` completes with a saturated task queue | [`TestPairSummaryDrainsSaturatedQueue`](src/pair_scan_test.go) |
| `PAIR_PUT_BATCH`: pairs readable after a batch, indistinguishable from single writes, `x<HEX>` fields, per-item failure counts, stop-at-first-failure vs `continue_on_error`, opt-in assigned keys, malformed-request and item-cap rejection, dispatcher routing | [`pair_batch_test.go`](src/pair_batch_test.go) (8 tests) |
| `PAIR_PUT_BATCH`: pairs readable after a batch, indistinguishable from single writes, `x<HEX>` fields, per-item failure counts, stop-at-first-failure vs `continue_on_error`, opt-in assigned keys, malformed-request and item-cap rejection, dispatcher routing | [`pair_batch_test.go`](src/pair_batch_test.go) (8 tests) |
| Cursor pagination returns every key once, any page size | [`TestPairScanCursorPagination`](src/pair_scan_test.go) |
| `ManagedFile` handle + sector-cache lifecycle under concurrent IO (`-race`) | [`TestManagedFileConcurrentHandleLifecycle`](src/file_manager_test.go) |
| Repeated shutdown: `Database.Close` / `Engine.Close` are idempotent | [`TestDatabaseCloseIsIdempotent`](src/lifecycle_test.go), [`TestEngineCloseIsIdempotent`](src/lifecycle_test.go) |
| Throughput / concurrency under load | [`TestCheetahDBBenchmark`](src/benchmark_test.go) (gated by `CHEETAHDB_BENCH=1`) |
| Per-command latency/allocations and parallel read scaling | [`BenchmarkCommandMix`, `BenchmarkCommandMixParallel`](src/command_perf_bench_test.go) (`-bench`) |
| Graph lookup validity, cursor/budget parity and concurrent rebinding | [`TestGraphLookupTracksMutations`, `TestGraphLookupPageParity`, `TestGraphLookupConcurrentRebinding`](src/graph_test.go) |
| Distinct multihop expansions and direct final-hop lookup | [`TestGraphMultiHopFindsDistinctBranchesAndBoundTarget`](src/graph_test.go) |
| Graph edge lifecycle + query | [`TestGraphEdgeLifecycleAndQuery`](src/graph_test.go) |
| Batched node reads (`GRAPH_NODE_GET ids=`: order, repeats, missing ids, 256-id cap) | [`TestGraphNodeGetBatch`](src/graph_test.go) |
| `GRAPH_QUERY` parser rules | [`TestParseGraphQueryRules`](src/graph_test.go), [`TestGraphQueryRelationalParserRejectsUnboundedOrMalformedPlans`](src/graph_query_test.go) |
| SQL-like WHERE, JOIN, INCLUDE/EXCLUDE, projection, streamed GROUP BY and bounds | [`graph_query_test.go`](src/graph_query_test.go) |
| GrailQA query primitives: @field comparison, joined continuation/completion, aliases, global DISTINCT, exact count/extrema and state bounds | [`graph_query_conversion_test.go`](src/graph_query_conversion_test.go) |
| SQL association repeat admission, epoch invalidation and aging | [`TestGraphQueryAssociationCacheAdmissionInvalidationAndAging`](src/graph_query_test.go) |
| Batch edge upsert (+ continue-on-error) | [`TestGraphEdgeSetBatchAndDegree`](src/graph_test.go), [`TestGraphEdgeSetBatchContinueOnError`](src/graph_test.go) |
| Multi-hop bounds + cost limits | [`TestGraphQueryMultiHopBoundsAndCost`](src/graph_test.go) |
| Reverse (`<-[:t]-`) single hop matches `direction=in` adjacency | [`TestGraphQueryReverseSingleHopMatchesInAdjacency`](src/graph_test.go) |
| Confidence/modality round trip, default `certain`, persistence across partial upserts | [`TestGraphConfidence*`](src/graph_uncertainty_test.go) |
| Modality predicates compare by rank; ambiguity groups set/get/resolve/drop and share distribution | [`TestGraphModalityPredicateOrdering`/`TestGraphAmbiguity*`](src/graph_uncertainty_test.go) |
| Batch edge upsert carries confidence (number or word) and group tags | [`TestGraphEdgeBatchCarriesUncertainty`](src/graph_uncertainty_test.go) |
| Multi-seed convergence outranks single-seed neighbours; `min_sources=2` keeps only bridges | [`TestGraphRecallConvergenceAcrossSeeds`](src/graph_recall_test.go) |
| Novelty prefers a distant multi-seed node over a near single-seed one | [`TestGraphRecallNoveltyPrefersDistantConvergence`](src/graph_recall_test.go) |
| Hubs are damped only when passed through; a budget keeps the strongest paths; a sentence resolves to the entity it names | [`TestGraphRecallDampsActivationThroughHubs`, `TestGraphRecallSpendsItsBudgetOnTheStrongestPaths`, `TestGraphRecallResolvesEntitiesInsideAPhrase`](src/graph_recall_test.go) |
| Directional similarity and shared relation profiles | [`TestGraphSimilarDirectionalPeers`, `TestGraphSimilarRelationProfile`](src/graph_recall_test.go) |
| Similarity weighs relation and rarity | [`TestGraphSimilarWeighsRelationAndRarity`](src/graph_recall_test.go) |
| An edge update rewrites only changed property indexes and reads back current | [`TestGraphEdgeUpdateKeepsIndexesAndReadsCurrent`](src/graph_recall_test.go) |
| Recall relevance on held-out data, load rate and latency | [`TestGraphQualityBenchmark`, `TestGraphSimilarHeldOutFacts`](src/graph_quality_bench_test.go) (`CHEETAHDB_GRAPH_BENCH=1`) |
| Free-text seeds resolve lexically + through alias edges; `expand=exact` disables both | [`TestGraphRecallResolvesLexicalTermsAndSynonyms`](src/graph_recall_test.go) |
| Unicode words, accent-free lookup, separators, names | [`text_unicode_test.go`](src/text_unicode_test.go) |
| Learned words lead to the same context from any language; ambiguity lowers the association; phrases | [`TestGraphWordsLeadToTheSameContextInAnyLanguage`, `TestGraphWordsAmbiguityLowersTheAssociation`, `TestGraphWordsPhrases`](src/graph_words_test.go) |
| Untaught senses weaken an association; a word the graph says leans less on its stand-ins; comparing texts | [`TestGraphWordsOtherSensesWeakenAnAssociation`, `TestGraphWordsAlreadySaidByTheGraphLeanLessOnSynonyms`, `TestGraphWordsCompareTexts`, `TestGraphWordsCompareRefusesBadInput`](src/graph_words_test.go) |
| `GRAPH_WORDS` lessons: idempotent, additive, refused whole, forgotten, kept across reopen/export | [`TestGraphWordsLessonsAreIdempotentAdditiveAndForgettable`, `TestGraphWordsRefusesBadLessonsWhole`, `TestGraphWordsLearnConcurrentlyAndSurviveReopen`, `TestGraphWordsTravelWithAnExport`](src/graph_words_test.go) |
| Recall precision gates on declared edge confidence; `via` carries the modality | [`TestGraphRecallHonoursPrecisionAndConfidence`](src/graph_recall_test.go) |
| Cache record is fixed-width and refuses a truncated read | [`TestGraphCacheEntryCodecRoundTrip`, `TestGraphCacheHeaderIsFixedWidth`](src/graph_cache_test.go) |
| Admission is sampled but reinforcement never is; distance and strength bias it | [`TestGraphCacheAdmissionIsSampledButReinforcementIsNot`, `TestGraphCacheAdmissionPrefersDistantAssociations`](src/graph_cache_test.go) |
| A shortcut is directed: `a→b` does not answer for `b` | [`TestGraphCacheLinksAreDirected`](src/graph_cache_test.go) |
| `hits` and `observations` stay apart, giving a usage probability | [`TestGraphCacheHitsAndObservationsAreCountedApart`](src/graph_cache_test.go) |
| Stored strength is the path's own; a shortcut never reinforces itself; `serve` respects limit and seed grouping; the strongest shortcuts answer | [`TestGraphCacheStoresPathStrengthNotSeedScore`, `TestGraphCacheShortcutsAreReinforcedOnlyByRealPaths`, `TestGraphCacheServeRespectsLimitAndSeedGrouping`, `TestGraphCacheLinksReturnsTheStrongest`](src/graph_cache_test.go) |
| Counter updates wait in memory, survive a clean close, stay bounded and never resurrect a deleted row | [`TestGraphCacheCounterUpdatesAreBatched`](src/graph_cache_test.go) |
| Decay prunes; a completed lap halves survivors' counters | [`TestGraphCachePruneDropsDecayedEntries`, `TestGraphCacheAgingHalvesCounters`](src/graph_cache_test.go) |
| A graph write makes a stored convergence stale, counted apart from a miss | [`TestGraphCacheCommonGoesStaleOnGraphWrite`](src/graph_cache_test.go) |
| The comparison signature ignores seed order but not the parameters | [`TestGraphCacheSignatureIsCanonical`](src/graph_cache_test.go) |
| A cached shortcut reaches what one hop could not; `cache=off` restores the old behavior | [`TestGraphRecallInjectsCachedShortcut`](src/graph_cache_test.go) |
| A recall writes back shortcuts + convergences; `cache=serve` answers from them | [`TestGraphRecallWritesBackWhatItDiscovered`](src/graph_cache_test.go) |
| A truncated run never memoises its comparison | [`TestGraphRecallDoesNotMemoriseTruncatedComparisons`](src/graph_cache_test.go) |
| The maintainer prunes with no command issued | [`TestGraphCacheMaintainerRunsWithoutBeingAsked`](src/graph_cache_test.go) |
| Per-query-shape admission bias follows the observed hit rate | [`TestGraphCacheClassBiasFollowsHitRate`](src/graph_cache_test.go) |
| Per-query-shape cache hit rates become a bounded quantized recall-decay factor; `cache=off` is neutral | [`TestGraphCacheHitRateFeedsRecallDecayByQueryShape`](src/graph_decay_test.go) |
| Complete `graph_recall_decay` carry/stop rows alter relations, training changes signatures, and the profile survives reopen | [`TestGraphRecallReadsRelationSpecificDecayFromPredictionTable`, `TestGraphRecallDecayPredictionProfileSurvivesReopen`](src/graph_decay_test.go) |
| Cache rows stay hidden from ordinary scans; the epoch survives a reopen | [`TestGraphCacheEntriesStayHidden`, `TestGraphCacheEpochSurvivesReopen`](src/graph_cache_test.go) |
| A post-reopen cache lap restores the count; a concurrent admission invalidates the lap and a quiet retry converges | [`TestGraphCacheSweepRecountsAfterReopenAndEnforcesCapacity`, `TestGraphCacheSweepCensusRetriesAfterConcurrentMutation`](src/graph_cache_test.go) |
| Scoped graph-cache deletion preserves the other family's entry count | [`TestGraphCacheScopedDeletePreservesRemainingEntryCount`](src/graph_cache_test.go) |
| The Engine-wide cache budget caps concurrent cross-database admissions, returns deleted slots, and lazily charges reopened rows | [`TestGraphCacheGlobalBudgetCapsAdmissionsAcrossDatabases`, `TestGraphCacheGlobalBudgetReservationsAreConcurrent`, `TestGraphCacheGlobalBudgetReconcilesLazyReopenCounts`](src/graph_cache_test.go) (`-race`) |
| Process graph-cache capacity reads from its dedicated environment override | [`TestGraphCacheGlobalCapacityEnvironment`](src/graph_cache_test.go) |
| `GRAPH_CACHE` surface + `DEL graph_cache` + `CHEETAH_GRAPH_CACHE=0` | [`TestGraphCacheCommandSurface`, `TestGraphCacheRejectsUnknownTargets`, `TestGraphCacheCanBeDisabledByEnv`](src/graph_cache_test.go) |
| `GRAPH_CACHE config` survives a reopen through `settings.ini` | [`TestGraphCacheConfigPersistsThroughDatabaseSettings`](src/engine_control_test.go) |
| Exhausted recall budget answers `truncated=1` on one line instead of stalling | [`TestGraphRecallBudgetDegradesInsteadOfStalling`](src/graph_recall_test.go) |
| Distributional similarity: shared neighbours and shared id words | [`TestGraphSimilarSharesContextAndWords`](src/graph_recall_test.go) |
| Term index maintained on write, dropped with the node, rebuildable, switchable | [`TestGraphTermIndexLifecycle`](src/graph_recall_test.go) |
| Rare terms outweigh generic ones; bounded typo repair is explicit and disappears with the last token row | [`TestGraphTermIndexWeightsRareTermsAndRepairsMisspellings`](src/graph_recall_test.go) |
| A paged rebuild upgrades legacy rows and publishes counts only at completion; concurrent writes retain exact frequencies | [`TestGraphTermIndexRebuildUpgradesLegacyRowsResumably`, `TestGraphTermIndexSerializesConcurrentFrequencyUpdates`](src/graph_recall_test.go) (`-race`) |
| Complete node references round-trip, preserve/clear, and feed lexical lookup | [`TestGraphNodeReferencesRoundTripAndFeedTheTermIndex`](src/graph_recall_test.go) |
| Recall hydrates bounded node sentences + episodic `edge.props.src` payloads | [`TestGraphRecallHydratesCompleteNodeAndEpisodeReferences`](src/graph_recall_test.go) |
| Record tables: define/set/get, partial update, projection, error wordings | [`TestRecordTableMultiFieldLifecycle`](src/record_test.go) |
| Schema evolution: a stale row reads `null` for a field it predates; a drop leaves the survivors' offsets alone | [`TestRecordTableAddAndDropField`](src/record_test.go) |
| Compaction reclaims dead bytes, preserves values and `null`s, purges the old generation | [`TestRecordTableCompactReclaimsHoles`](src/record_test.go) |
| Record row paging by key prefix + cursor; `DEL records key=`/`drop=1` | [`TestRecordTableScanAndDelete`](src/record_test.go) |
| Concurrent partial updates on one row keep every field | [`TestRecordConcurrentPartialUpdates`](src/record_test.go) (`-race`) |
| Record schema round-trips through the `CHRS` file across a reopen | [`TestRecordSchemaSurvivesReopen`](src/record_test.go) |
| Every field type at every declared width, encode → decode | [`TestRecordFieldWidthsAndTypes`](src/record_test.go) |
| Record predicates: bounded unindexed reduction, sortable numeric indexes, cursor paging, stale-candidate verification, lifecycle | [`TestRecordSelectUsesFieldReducerAndOptionalIndexes`](src/record_test.go) |
| Record indexes survive compaction/reopen/drop; v1 schema flags migrate safely to v2 | [`TestRecordIndexesSurviveCompactionReopenAndDrop`, `TestRecordSchemaV1LoadsWithoutIndexFlagsAndWritesV2`](src/record_test.go) |
| `DB_CREATE` ad-hoc settings apply to one database and survive a restart | [`TestDatabaseCreateWithAdHocSettings`](src/engine_control_test.go) |
| `DB_CONFIG` applies cache fields hot, reports trie reset, and handles unloaded databases | [`TestDatabaseConfigAppliesHotSettingsAndReportsTrieReset`, `TestDatabaseConfigReportsOnOpenForUnloadedDatabase`](src/engine_control_test.go) |
| `DATABASE key=value` overrides persist next to the data | [`TestDatabaseOverridesFromDatabaseCommandPersist`](src/engine_control_test.go) |
| `DB_LIST` reports effective settings + `ad_hoc_settings` | [`TestDatabaseListReportsSettings`](src/engine_control_test.go) |
| A database name cannot escape `data_dir` | [`TestDatabaseNameStaysInsideDataDir`](src/engine_control_test.go) |
| `LOG_FLUSH` answers on one line and leaves the next response aligned | [`TestLogFlush*`](src/logger_test.go) |
| Filtered graph query pagination never skips unconsumed rows (both strides) | [`TestGraphQueryFilteredPagination`](src/graph_test.go) |
| Edge-property secondary index | [`TestGraphPropertySecondaryIndexAndPredicate`](src/graph_test.go) |
| Graph reducers (degree/triangle/pagerank_seed) | [`TestGraphReducersDegreeTriangleAndPageRankSeed`](src/graph_test.go) |
| WebNLG loader/identity/sampling/reference caps and LLM exact extraction metrics | [`TestLoadAndIdentity`/`TestRejectMalformedDatasets`/`TestExtractionScores`/`TestConfigurationBounds`](demo/graph-web_nlg/main_test.go) |
| End-to-end WebNLG graph validation over TCP (concurrent ingest/rewrite, adjacency paging, recall, delete, restart, both strides) | [`TestWebNLGEndToEnd`](demo/graph-web_nlg/main_test.go) (`CHEETAH_WEBNLG_E2E=1`) |
| Node binder: response grammar, `value=` to end of line, `x<HEX>` escaping, verbatim cursors; binary transcoding preserves latin1-spelled UTF-8 payload bytes | [`binders/nodejs/test/protocol.test.js`](binders/nodejs/test/protocol.test.js), [`binders/nodejs/test/binary.test.js`](binders/nodejs/test/binary.test.js) (`node --test`) |
| Node binder: fixed-width hex ordering, integer bucketing and tolerance sweeps | [`binders/nodejs/test/keys.test.js`](binders/nodejs/test/keys.test.js) |
| Node binder: graph command shapes, recall evidence/merging, detached recall retrieval by id, query completion/aliases | [`binders/nodejs/test/graph.test.js`](binders/nodejs/test/graph.test.js) |
| Node binder: `CheetahDatabase` layout guard, owned-pool binary transport forwarding, mutation chain, id allocation, accounting | [`binders/nodejs/test/database.test.js`](binders/nodejs/test/database.test.js) |
| Node/Python server launchers select `cheetah-server.exe` on Windows | [`binders/nodejs/test/server.test.js`](binders/nodejs/test/server.test.js), [`binders/python/tests/test_server.py`](binders/python/tests/test_server.py) |
| Node binder against a live server (KV, batch, scan paging, recall, reset, pipelining, text/binary query completion/distinct/count) | [`binders/nodejs/test/integration.test.js`](binders/nodejs/test/integration.test.js) (`CHEETAH_INTEGRATION=1`) |
| Python binder: response grammar, `value=` to end of line, `x<HEX>` escaping, verbatim cursors | [`binders/python/tests/test_protocol.py`](binders/python/tests/test_protocol.py) (`python3 -m unittest`) |
| Python binder: fixed-width hex ordering, integer bucketing and tolerance sweeps | [`binders/python/tests/test_keys.py`](binders/python/tests/test_keys.py) |
| Python binder: ordered JSON batch reads, two-step write, `PAIR_PUT_BATCH` item escaping and partial-batch refusal, cursor paging | [`binders/python/tests/test_kv.py`](binders/python/tests/test_kv.py) |
| Python binder: `GRAPH_*` encoding, clamped recall bounds, batched noisy-OR merge, detached recall retrieval by id, query completion/aliases | [`binders/python/tests/test_graph.py`](binders/python/tests/test_graph.py) |
| Python binder: `JOB` submit/poll/fetch, consumed job, failure and timeout | [`binders/python/tests/test_jobs.py`](binders/python/tests/test_jobs.py) |
| Python binder: socket handshake, reconnect, inactivity grace, block reads and split lines, thread-local pool and post-reset close ownership | [`binders/python/tests/test_client.py`](binders/python/tests/test_client.py) |
| Python binder: `CheetahDatabase` layout guard, per-key mutation lock, id allocation, accounting | [`binders/python/tests/test_database.py`](binders/python/tests/test_database.py) |
| Python binder against a live server (KV, binary, batch, hidden pairs, paging, recall, jobs, reset, text/binary query completion/distinct/count) | [`binders/python/tests/test_integration.py`](binders/python/tests/test_integration.py) (`CHEETAH_INTEGRATION=1`) |

**Known test gaps:** no focused coverage for prediction-table train/inherit, cluster
scheduling/gossip, or remaining cursor pagination edge cases (filtered graph paging is covered). Jump split/promote cycles are
now exercised indirectly by the randomized overlap tests, not by a targeted unit test. Add tests alongside changes in those areas. The graph subsystem now has both in-process unit
coverage ([`graph_test.go`](src/graph_test.go)) and a gated real-execution path over TCP
([`demo/graph-web_nlg/main_test.go`](demo/graph-web_nlg/main_test.go)).

---

## Data, security, privacy, and compatibility boundaries

- **Canonical vs. derived:** everything under `cheetah_data/<db>/` is canonical database state written
  by the engine; the `cheetah-server` binary, benchmark logs, and demo `reports/` are derived.
  `cheetah_data/*`, the binary and WebNLG demo `reports/` are `.gitignore`d.
- **On-disk compatibility:** the byte formats in [`types.go`](src/types.go) and the `CHPREDTB` prediction
  format are unversioned wire contracts. The pair-node container **is** versioned (`"CHPT"` header +
  `PairFormatVersion`) and pinned per database by `pairs/format.dat` (`"CHPF"` for one file per node,
  `"CHPK"` for shared files; `PAIR_PACK` goes from the first to the second, never back). An export file is
  versioned (`"CHDB"`) and an unknown version is refused. The main-key mode is
  pinned separately by `main_keys.format.dat` (`"CHKS"`); an old unsharded database gains that marker
  on open, while requesting sharding over its single file is refused. Record-table schemas
  are versioned too (`"CHRS"` + `RecordFormatVersion`, [`record_schema.go`](src/record_schema.go));
  v1 loads with no index flags and the next schema mutation writes v2, while unknown versions are
  refused rather than guessed. Legacy migrations
  that *do* exist: per-file `.jump` → `pair_jumps/*.bin` ([`jump_store.go`](src/jump_store.go)), and
  prediction `.json` → binary ([`prediction_table.go`](src/prediction_table.go)). The pre-header pair
  format has **no** migration: such a directory is refused at open and must be rebuilt with
  `RESET_DB`. New format changes need an explicit version byte and a read-old/write-new path.
- **Trust / validation:** the protocol is unauthenticated plaintext over TCP on `0.0.0.0:4455` by
  default. There is **no auth, TLS, or access control** — bind it to a trusted network or loopback.
  The one place where wire input reaches the filesystem as a *path* is the database name, which
  `validateDatabaseName` ([`config.go`](src/config.go)) keeps to a single component; record-table names
  are constrained the same way (`validateRecordTableName`), and so are export file names
  (`validateExportFileName`) and the names inside an export. Anyone who can reach the port can export a
  database into `export_dir` and import what is there. Any new name-to-path mapping must
  validate before joining.
  `CLUSTER_GOSSIP` accepts base64 JSON from peers and applies fork payloads; only enable clustering
  among trusted nodes.
- **Secrets:** none are stored or expected. Do not add credentials to `config.ini` or this handbook.
- **Resource limits:** open pair-table handles are capped at `RLIMIT_NOFILE` less a proportional
  eighth, at most 65536 (`CHEETAH_MAX_PAIR_TABLES` overrides); opens that still hit `EMFILE` evict
  idle handles and retry;
  caches shed under memory pressure. New unbounded caches or handle pools violate the degradation
  principle.

---

## Current status and known gaps

### Shipped

- Shared trie-node files with lock-free in-memory node views (`packed_pair_nodes`, new databases), and
  `PAIR_PACK` to convert an existing one in place.
- One-file database export and import (`DB_EXPORT`/`DB_IMPORT`), rebuilt without dead space.
- KV store, pair-trie namespaces with jump-node compression, cursored `PAIR_SCAN`/`PAIR_SUMMARY`/
  `PAIR_PURGE`.
- Optional contention-adaptive main-key slot files with per-lane recycling and pinned geometry.
- Atomic per-value-table slot reservation and serialized pair-trie mutations for concurrent ingest.
- Reducers: `counts`/`probabilities`/`continuations` + graph `degree`/`triangle`/`pagerank_seed`,
  sync and async.
- Graph store with batch upsert and bounded multi-hop `GRAPH_QUERY`, plus streaming single-hop boolean filtering, endpoint joins,
  relationship filters, grouping, field projection and repeat-admitted association memos. Joined
  bindings now resume with full-path cursors and explicit completion; `@field` comparisons,
  aliased/global-distinct answer selection and exact COUNT/MIN/MAX provide generic conversion
  primitives. RDF import/datatype evaluation and the SPARQL converter remain unimplemented.
- Associative recall: multi-seed `GRAPH_RECALL` with noisy-OR convergence, bounded complete node/
  episodic reference hydration, `GRAPH_SIMILAR`, `GRAPH_SUGGEST`, and the `\x05gt:` lexical term index behind
  `GRAPH_TERM_INDEX`, including IDF frequencies and bounded typo repair. Recall decay adapts from
  quantized per-query-shape cache evidence and optional relation-specific prediction rows.
- Unicode text: words in any script, found with or without accents, and Unicode names
  ([`text_unicode.go`](src/text_unicode.go)).
- Learned words under `\x09gw:`: `GRAPH_WORDS` teaches synonyms and translations, `GRAPH_RECALL` follows
  them while resolving seeds, weighted by ambiguity. `GRAPH_WORDS compare` scores how much texts say
  the same with them. `DEL graph_words`.
- Real-time association cache under `\x07gc:`: `GRAPH_RECALL` writes back the shortcuts and the
  convergences it discovers and reads them again for free, with sampled admission, `hits`/
  `observations` recurrence, and a resource-aware maintainer that prunes and compresses continuously
  without being asked. Each completed lap also repairs the entry estimate after reopen, so capacity
  enforcement resumes without an explicit recount. `GRAPH_CACHE` + `DEL graph_cache`.
- Multi-field record tables: declared per-field byte widths, rows packed into one payload, add/drop a
  field on a live table without rewriting rows, explicit `RECORD compact` to reclaim dead space.
- Per-database ad-hoc settings (`DB_CONFIG`/`DB_CREATE`/`DB_LIST`, persisted in `<db>/settings.ini`),
  live cache re-tuning, and a
  database-name guard that keeps a name inside `data_dir`.
- **Byte-wise (binary) protocol over TCP**: a connection declared by its first byte (`0xC7`), a
  handshake fixing the default numeric widths, commands as 2-byte indices and values in their own
  type (string/bytes/uint/int/float/bool/enum/null). Implemented as a codec over the canonical
  command line, so every command — present and future — is reachable through it unchanged.
  Per-table numeric widths are persisted per database, and `ALIAS` publishes the command index, the
  argument-key dictionary and those widths with digests to verify a cached copy.
- Prediction tables with context-matrix train/query/inherit and CPU merge path.
- Managed-file layer, payload cache, resource monitor, `SYSTEM_STATS`/`LOG_FLUSH`/`FILE_CHECKPOINT`.
- Cluster topology registration, fork assignment, gossip, and `CLUSTER_MOVE` payload transfer.
- **Node.js binder** ([`binders/nodejs/`](binders/nodejs/)) — dependency-free client: codec, pooled
  TCP client, KV/graph/record/job/prediction/admin helpers, key primitives, token vocabulary,
  subclassable `CheetahDatabase`, the binary transport and the `ALIAS` discovery layer, and a
  test-server launcher. Verified by its own suite (158 passing unit tests, one gated integration test) plus a live round-trip against a spawned server (`CHEETAH_INTEGRATION=1`, 23 subtests: KV,
  UTF-8 payloads, batch writes, cursor paging, the `continuations` reducer, vocabulary allocation,
  `GRAPH_RECALL` convergence, a record table through define/partial-write/add/drop/compact/drop,
  `DB_CREATE` with its own settings, a detached `JOB` reduce, server gauges, subclass lifecycle,
  layout-mismatch refusal, `RESET_DB` across a pool, one-file export/import plus `PAIR_PACK`, pipelining, text/binary joined projection,
  distinct continuation and exact count).
- **Python binder** ([`binders/python/`](binders/python/)) — standard-library-only client covering
  the same surface, with the differences that follow from a synchronous host (no pipelining; one
  socket per thread; binary payloads base64 rather than latin1). Verified by its own suite (195 passing
  tests against an in-memory stand-in, 19 gated integration skips) plus a live round-trip against a spawned server
  (`CHEETAH_INTEGRATION=1`, 18 tests: UTF-8 and binary payloads, `PAIR_PUT_BATCH`, hidden pairs,
  cursor paging, the `continuations` reducer, graph write/degree/recall, record-table lifecycle and
  schema evolution, `DB_CREATE` settings, a detached `JOB` reduce,
  one-file export/import plus `PAIR_PACK`, `SYSTEM_STATS`/`FILE_CHECKPOINT`, vocabulary allocation, layout guard, `RESET_DB` and text/binary
  joined projection, distinct continuation and exact count).
- **Both binders wrap the same command inventory.** A command added on the Go side is not finished
  until both spell it: that parity is the point of keeping them in this repository.

### Experimental / scaffold

- **`webgpu-simulated` prediction backend** — CPU fan-out standing in for real WebGPU
  ([`prediction_table.go`](src/prediction_table.go)).
- **[`gold/basic.go`](gold/basic.go)** — reference prototype with stubbed `Read`/`Edit`; not wired to
  the server.
- **The job manager** ([`jobs.go`](src/jobs.go)) is in-memory only; jobs vanish on restart.

<a id="known-gaps"></a>
### Known gaps

- **Cluster fork overrides are not persisted** — `CLUSTER_MOVE` reassignments are lost on restart
  ([`cluster_scheduler.go`](src/cluster_scheduler.go) `load`). First open item in
  [`NEXT_STEPS.md`](NEXT_STEPS.md) after the roadmap items that shipped.
- **Command-surface redundancy, partly factored out.** `JOB` now backs all three async trios and `DEL`
  backs the five erasures, each historical name kept as an alias
  ([`command_alias.go`](src/command_alias.go)). Still redundant: the `_BATCH` forms, the four
  hydration levels of one adjacency/trie walk (`SCAN` + `view=`), and the point read/write pairs
  (`GET`/`SET`). Documented per command in
  [`README.md`](README.md#telling-the-look-alikes-apart); the remaining plan is in
  [`NEXT_STEPS.md`](NEXT_STEPS.md).
- **Thin tests** for prediction, cluster, and the payload cache (see test gaps above).

### Near-term priorities (from [`NEXT_STEPS.md`](NEXT_STEPS.md))

1. Persist cluster fork overrides + gossip snapshots so reassignments survive restarts.
2. Ship full fork *data* (not just the current metadata/payload subset) when reassigning shards.
3. Optional reducer digests (entropy/CDF/rolling hashes) and trie-level rolling-hash mirrors.

---

## Task start and handoff checklist

**Before editing:**

1. Read the file's subsection above and the [critical contracts](#critical-implementation-contracts)
   it touches; check `git status` and preserve unrelated changes.
2. If touching the protocol, read [`ExecuteCommand`](src/database.go) — it is the command source of truth,
   not [`README.md`](README.md).
3. If touching on-disk formats/`types.go`, plan a format version + migration; do not edit constants in
   place.
4. For trie/jump changes, walk [`database.go`](src/database.go) mutation paths and
   [`jump_store.go`](src/jump_store.go); for graph changes, read [`graph.go`](src/graph.go) and its tests.

**Before committing:**

1. `go build ./...`, `go vet ./...`, `go test ./src` pass; run `CHEETAHDB_BENCH=1 go test -run
   TestCheetahDBBenchmark` if you touched hot paths.
2. `gofmt -w` the files you changed.
3. Update this handbook's affected sections (source tree, interface map, features, status, config) in
   the same commit; record new roadmap work in [`NEXT_STEPS.md`](NEXT_STEPS.md).
4. Confirm no `cheetah_data/`, binaries, or logs are staged.

<a id="update-triggers"></a>
### Update triggers

| Change made | Required handbook update |
| --- | --- |
| Add/move/rename/delete a `.go` file | Add/rewrite/remove its subsection in [source tree](#linked-source-tree-and-file-reference); fix the [interface map](#interface-ownership-map). |
| Add/change a command | Update `ExecuteCommand` note, [interface map](#interface-ownership-map), and (if connection-scoped) both front-ends. |
| Add/change a reducer | Update [`reducers.go`](src/reducers.go) subsection + reducer feature entry. |
| Add/change a feature | Update [Features](#features-and-recurring-development-pitfalls) with status/owners/tests/gaps. |
| Add a config key / env var | Update [`config.go`](src/config.go) subsection + [Configuration reference](#configuration-reference). |
| Change an on-disk format | Update [contracts](#critical-implementation-contracts) + [data boundaries](#data-security-privacy-and-compatibility-boundaries) + migration note. |
| Add/move a test | Update [test ownership map](#test-ownership-map) and known gaps. |
| Change a command's response shape or argument encoding | Update every [client binder](#client-binders) that spells it, and run the binder's own tests — the Go suite will not catch a client that still parses the old line. |
| Add a binder, or change a binder's public surface | Add/rewrite its subsection under [Client binders](#client-binders) + its own README; list its tests in the [test ownership map](#test-ownership-map). |
| Fix/discover a recurring bug | Add or consolidate a pitfall entry; keep active defects under [Known Gaps](#known-gaps). |
| Implement a `NEXT_STEPS.md` item | Move it to Shipped only after code + test verification. |
