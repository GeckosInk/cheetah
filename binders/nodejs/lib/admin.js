// Server, database and cluster operations — the commands *about* the server.
//
// Everything here answers a question about the process or the registry of
// databases rather than about the data in one of them: how loaded it is, what
// it has been logging, when it last flushed, which databases exist and with
// what settings, and which node owns which fork. They are cheap enough to poll
// between phases of a long ingest, which is what most of them exist for.
//
// Two scopes are deliberately kept apart here, because the server keeps them
// apart:
//
//   - `DB_CREATE`/`DB_CONFIG`/`DB_LIST`/`DB_EXPORT`/`DB_IMPORT` address the **engine** —
//     the registry — and change nothing about the connection that issues them.
//   - `DATABASE`/`RESET_DB` are **connection-scoped**: they change what *this*
//     socket is pointing at, so on a pool they must be broadcast or the pool
//     must be constructed with the database it should open.

const { CheetahError } = require('./client');
const { buildKeyValueCommand, decodePayload, numericField } = require('./protocol');

/**
 * The per-database settings `DB_CONFIG`/`DB_CREATE`/`DATABASE`/`RESET_DB` accept. They
 * override the server's own `[database]` section for that database alone and
 * are persisted next to its data (`<db>/settings.ini`), so they survive a
 * restart. Trie and main-key geometry only bite when the directory is
 * *created*: their format markers win on every ordinary open, which is why
 * adopting a new stride or key-slot split means `resetDatabase`.
 */
const DATABASE_SETTINGS = Object.freeze([
    'pair_bytes',
    'pair_index_bytes',
    'sharded_key_slots',
    'key_slot_bits',
    'adaptive_pair_index',
    'packed_pair_nodes',
    'pair_list_max_bytes',
    'pair_list_max_fill_percent',
    'payload_cache_entries',
    'payload_cache_mb',
    'payload_cache_bytes',
    'graph_cache_enabled',
    'graph_cache_sample',
    'graph_cache_capacity',
    'graph_cache_half_life',
    'graph_cache_min_utility',
    'graph_cache_budget',
    'graph_cache_interval',
    'graph_cache_page',
    'graph_cache_page_size',
]);

function settingTokens(settings) {
    const tokens = [];
    for (const [key, value] of Object.entries(settings || {})) {
        if (value === undefined || value === null) continue;
        if (!DATABASE_SETTINGS.includes(key)) {
            throw new CheetahError(
                `cheetah database setting not understood: ${key}; ` +
                `expected one of ${DATABASE_SETTINGS.join(', ')}`
            );
        }
        tokens.push(`${key}=${typeof value === 'boolean' ? (value ? 1 : 0) : value}`);
    }
    return tokens;
}

async function sendOrThrow(conn, line, what) {
    const response = await conn.send(line);
    if (!response.ok) {
        throw new CheetahError(`cheetah ${what} failed: ${response.error || response.raw}`, {
            command: line,
            response,
        });
    }
    return response;
}

// ---------------------------------------------------------------------------
// Databases
// ---------------------------------------------------------------------------

function buildCreateDatabase(name, settings) {
    return ['DB_CREATE', String(name), ...settingTokens(settings)].join(' ');
}

function buildConfigureDatabase(name, settings) {
    return ['DB_CONFIG', String(name), ...settingTokens(settings)].join(' ');
}

/**
 * `DB_CREATE` — a **new** database, optionally with settings of its own.
 *
 * Unlike `useDatabase`, which opens-or-creates, this refuses a name that
 * already exists: a creation that silently adopted a populated directory would
 * also silently ignore the settings passed, since trie geometry is decided when
 * the directory is made. It does not point the connection at the new database.
 *
 * Returns the settings the database was actually created with.
 */
async function createDatabase(conn, name, settings) {
    const response = await sendOrThrow(conn, buildCreateDatabase(name, settings), `DB_CREATE ${name}`);
    const created = { ...response.fields };
    delete created.database_created;
    return { name: response.fields.database_created || String(name), settings: created, response };
}

/**
 * Persist settings for an existing database. Cache settings apply immediately
 * when loaded; trie/key-slot geometry is reported in `reset` and remains
 * pinned until `RESET_DB` rebuilds the database.
 */
async function configureDatabase(conn, name, settings) {
    const response = await sendOrThrow(conn, buildConfigureDatabase(name, settings), `DB_CONFIG ${name}`);
    const actions = (field) => !field || field === '-' ? [] : field.split(';').filter(Boolean);
    const effective = { ...response.fields };
    for (const key of ['database_configured', 'loaded', 'applied', 'on_open', 'reopen', 'reset']) {
        delete effective[key];
    }
    return {
        name: response.fields.database_configured || String(name),
        loaded: response.fields.loaded === '1',
        applied: actions(response.fields.applied),
        onOpen: actions(response.fields.on_open),
        reopen: actions(response.fields.reopen),
        reset: actions(response.fields.reset),
        settings: effective,
        response,
    };
}

/**
 * `DB_LIST` — every database under `data_dir` and how it would open. Reads the
 * disk rather than the registry, so a database never opened in this process is
 * still listed.
 */
async function listDatabases(conn) {
    const response = await sendOrThrow(conn, 'DB_LIST', 'DB_LIST');
    const payload = decodePayload(response.fields) || [];
    return payload.map((entry) => ({
        name: entry.name,
        path: entry.path,
        loaded: Boolean(entry.loaded),
        adHoc: Boolean(entry.ad_hoc_settings),
        settings: entry.settings || {},
    }));
}

/**
 * `DATABASE` — point **this connection** at a database, creating it if new.
 * Settings given here are recorded and persisted for that name exactly as with
 * `createDatabase`.
 */
async function useDatabase(conn, name, settings) {
    const line = ['DATABASE', String(name), ...settingTokens(settings)].join(' ');
    return sendOrThrow(conn, line, `DATABASE ${name}`);
}

/**
 * `RESET_DB` — delete the directory and reopen it empty. The only way to adopt
 * new trie or main-key geometry, since their markers are authoritative on
 * every ordinary open. Destructive and not confirmable.
 */
async function resetDatabase(conn, name = null, settings = null) {
    const tokens = settingTokens(settings);
    if (tokens.length > 0 && !name) {
        throw new CheetahError('cheetah RESET_DB needs an explicit database name to carry settings');
    }
    const line = ['RESET_DB', ...(name ? [String(name)] : []), ...tokens].join(' ');
    return sendOrThrow(conn, line, 'RESET_DB');
}

function buildExportDatabase(name, { file = null, overwrite = false } = {}) {
    const parts = ['DB_EXPORT', String(name)];
    if (file) parts.push(`file=${file}`);
    if (overwrite) parts.push('overwrite=1');
    return parts.join(' ');
}

function buildImportDatabase(name, { file = null, replace = false, settings = null } = {}) {
    const parts = ['DB_IMPORT', String(name)];
    if (file) parts.push(`file=${file}`);
    if (replace) parts.push('replace=1');
    return [...parts, ...settingTokens(settings)].join(' ');
}

/**
 * `DB_EXPORT` — write a whole database into one compact file.
 *
 * The file lives **on the server**, in its `export_dir`: `file` is a plain name
 * (default `<name>.cheetah`), never a path. An existing file is refused unless
 * `overwrite`. Reads go on while it runs, writes to that database wait
 * (`writePauseMs`), so on a large one submit it as a job instead of holding a
 * connection past its timeout:
 *
 *     const id = await jobs.submit(conn, admin.buildExportDatabase('bench'));
 *     const done = admin.parseExport(await jobs.awaitJob(conn, id));
 */
async function exportDatabase(conn, name, options) {
    return parseExport(await sendOrThrow(conn, buildExportDatabase(name, options), `DB_EXPORT ${name}`));
}

function parseExport(response) {
    const count = (field) => numericField(response.fields, field, 0);
    return {
        name: response.fields.database_exported,
        file: response.fields.file,
        bytes: count('bytes'),
        pairs: count('pairs'),
        values: count('values'),
        payloadBytes: count('payload_bytes'),
        writePauseMs: count('write_pause_ms'),
        elapsedMs: count('elapsed_ms'),
        response,
    };
}

/**
 * `DB_IMPORT` — rebuild a database from a `DB_EXPORT` file, absolute keys included.
 *
 * The name must be free unless `replace`, which drops the database that holds it
 * once the new one is complete; other connections move to the new one by
 * themselves. `settings` override the exported ones, trie geometry included, but
 * not the main-key slots: the keys are already assigned. As a job it cannot
 * replace the database the job runs in.
 */
async function importDatabase(conn, name, options) {
    return parseImport(await sendOrThrow(conn, buildImportDatabase(name, options), `DB_IMPORT ${name}`));
}

function parseImport(response) {
    const count = (field) => numericField(response.fields, field, 0);
    return {
        name: response.fields.database_imported,
        file: response.fields.file,
        source: response.fields.source,
        pairs: count('pairs'),
        values: count('values'),
        payloadBytes: count('payload_bytes'),
        elapsedMs: count('elapsed_ms'),
        response,
    };
}

/**
 * `PAIR_PACK` — move the trie nodes of **the current database** from one file each
 * into shared files, in place and without a restart. Answers `converted: false`
 * when there was nothing to do. Also a job: `jobs.submit(conn, 'PAIR_PACK')`.
 */
async function packPairNodes(conn) {
    return parsePairPack(await sendOrThrow(conn, 'PAIR_PACK', 'PAIR_PACK'));
}

function parsePairPack(response) {
    const count = (field) => numericField(response.fields, field, 0);
    return {
        converted: response.fields.converted === '1',
        nodes: count('nodes'),
        ownFile: count('own_file'),
        filesRemoved: count('files_removed'),
        cleanupPending: response.fields.cleanup_pending === '1',
        writePauseMs: count('write_pause_ms'),
        elapsedMs: count('elapsed_ms'),
        response,
    };
}

// ---------------------------------------------------------------------------
// Server gauges and maintenance
// ---------------------------------------------------------------------------

/**
 * `SYSTEM_STATS` — live gauges, a cheap heartbeat between ingest and reduce
 * loops. Only the fields every build reports are named; `fields` keeps the whole
 * line so a newer server's additions are not lost on the way through. A metric
 * the platform cannot measure reads `NA`, which parses to null rather than 0.
 */
async function systemStats(conn) {
    const response = await sendOrThrow(conn, 'SYSTEM_STATS', 'SYSTEM_STATS');
    const hits = numericField(response.fields, 'payload_cache_hits', null);
    const misses = numericField(response.fields, 'payload_cache_misses', null);
    return {
        logicalCores: numericField(response.fields, 'logical_cores', null),
        gomaxprocs: numericField(response.fields, 'gomaxprocs', null),
        goroutines: numericField(response.fields, 'goroutines', null),
        processCpuPct: numericField(response.fields, 'process_cpu_pct', null),
        systemCpuPct: numericField(response.fields, 'system_cpu_pct', null),
        payloadCacheEntries: numericField(response.fields, 'payload_cache_entries', null),
        payloadCacheBytes: numericField(response.fields, 'payload_cache_bytes', null),
        payloadCacheHits: hits,
        payloadCacheMisses: misses,
        cacheHitRatio: hits === null || misses === null || hits + misses === 0 ? null : hits / (hits + misses),
        fields: { ...response.fields },
        response,
    };
}

/**
 * `LOG_FLUSH` — dump **and clear** the in-memory log ring. Clearing is the point
 * and the trap: two readers of the same ring each see half the history, so keep
 * one flusher. The entries travel as a base64 JSON array because the protocol
 * is one line per command.
 */
async function logFlush(conn, limit = 0) {
    const line = limit > 0 ? `LOG_FLUSH ${limit}` : 'LOG_FLUSH';
    const response = await sendOrThrow(conn, line, 'LOG_FLUSH');
    const payload = decodePayload(response.fields);
    return Array.isArray(payload) ? payload.map(String) : [];
}

/**
 * `FILE_CHECKPOINT` — force the managed-file layer to act now: flush,
 * optionally drop the sector cache and close idle handles. The manual form of
 * what shutdown does. Its own small dialect (bare uppercase flags) is spelled
 * here so callers do not have to remember it.
 */
async function fileCheckpoint(conn, { idle = null, dropCache = false, closeHandles = false } = {}) {
    const parts = ['FILE_CHECKPOINT'];
    if (idle) parts.push(`IDLE=${idle}`);
    if (dropCache) parts.push('DROP_CACHE');
    if (closeHandles) parts.push('CLOSE_HANDLES');
    const response = await sendOrThrow(conn, parts.join(' '), 'FILE_CHECKPOINT');
    for (const flag of response.flags) {
        if (flag.startsWith('file_checkpoint_flushed=')) {
            const parsed = Number.parseInt(flag.slice('file_checkpoint_flushed='.length), 10);
            return Number.isFinite(parsed) ? parsed : 0;
        }
    }
    return numericField(response.fields, 'file_checkpoint_flushed', 0);
}

// ---------------------------------------------------------------------------
// Cluster placement
// ---------------------------------------------------------------------------

/**
 * `CLUSTER_UPDATE` — register the topology: who exists, where, and how many
 * replicas a fork wants. `nodes` maps a node id to `host:port/weight`. The
 * topology is persisted; the placement *overrides* made with `clusterMove` are
 * not.
 */
async function clusterUpdate(conn, { replication, nodes = {} } = {}) {
    const parts = ['CLUSTER_UPDATE', `replication=${Number(replication)}`];
    for (const [id, address] of Object.entries(nodes || {})) parts.push(`${id}=${address}`);
    return sendOrThrow(conn, parts.join(' '), 'CLUSTER_UPDATE');
}

async function clusterStatus(conn) {
    const response = await sendOrThrow(conn, 'CLUSTER_STATUS', 'CLUSTER_STATUS');
    return { fields: { ...response.fields }, payload: decodePayload(response.fields), response };
}

/** Which fork a prefix hashes to, and which nodes own it. */
async function forkAssign(conn, prefix = null) {
    const target = prefix === null || prefix === '' ? '*' : prefix;
    const response = await sendOrThrow(conn, `FORK_ASSIGN ${target}`, 'FORK_ASSIGN');
    return {
        forkId: response.fields.fork_id || null,
        nodes: (response.fields.nodes || '').split('|').filter(Boolean),
        response,
    };
}

/** Force a fork onto a node and gossip the transfer. The override is in memory only. */
async function clusterMove(conn, { node, prefix = null, fork = null } = {}) {
    if (!prefix && !fork) throw new CheetahError('cheetah CLUSTER_MOVE requires a prefix or a fork id');
    const line = buildKeyValueCommand('CLUSTER_MOVE', fork ? { node, fork } : { node, prefix });
    return sendOrThrow(conn, line, 'CLUSTER_MOVE');
}

module.exports = {
    DATABASE_SETTINGS,
    buildConfigureDatabase,
    buildCreateDatabase,
    buildExportDatabase,
    buildImportDatabase,
    clusterMove,
    clusterStatus,
    clusterUpdate,
    createDatabase,
    configureDatabase,
    exportDatabase,
    fileCheckpoint,
    forkAssign,
    importDatabase,
    listDatabases,
    logFlush,
    packPairNodes,
    parseExport,
    parseImport,
    parsePairPack,
    resetDatabase,
    systemStats,
    useDatabase,
};
