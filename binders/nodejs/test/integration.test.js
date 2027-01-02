// Live round-trip against a spawned cheetah-server.
//
// Skipped unless CHEETAH_INTEGRATION=1, because it needs a Go toolchain and
// builds the server binary. Run it with:
//
//   npm run test:integration
//
// This is the test that proves the client, the codec and `CheetahDatabase`
// agree with the real server rather than with the handbook.

const test = require('node:test');
const assert = require('node:assert/strict');
const os = require('node:os');
const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');

const ENABLED = process.env.CHEETAH_INTEGRATION === '1';

const { CheetahClient, CheetahDatabase, CheetahPool, TokenVocabulary, startServer } = require('..');
const kv = require('../lib/kv');
const graph = require('../lib/graph');
const records = require('../lib/records');
const admin = require('../lib/admin');
const jobs = require('../lib/jobs');
const aliasCommands = require('../lib/alias');
const { hex } = require('../lib/keys');

/** An ephemeral port the OS just told us is free. */
function freePort() {
    return new Promise((resolve, reject) => {
        const server = net.createServer();
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            const { port } = server.address();
            server.close(() => resolve(port));
        });
    });
}

class NoteStore extends CheetahDatabase {
    constructor(options) {
        super({ ...options, layout: { key: 'cfg:note_layout', version: 1 } });
        this.notes = new Map();
    }

    clearCaches() {
        this.notes.clear();
    }

    noteKey(id) {
        return `note:${hex(id, 8, 'noteId')}`;
    }

    async put(text) {
        const id = await this.allocateRandomId((candidate) => this.noteKey(candidate));
        await this.putJson(this.noteKey(id), { text, at: this.timestamp() }, { upsert: true });
        this.notes.set(id, text);
        return id;
    }
}

test('cheetah binder round-trip', { skip: ENABLED ? false : 'set CHEETAH_INTEGRATION=1 to run' }, async (t) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cheetah-binder-test-'));
    const dataDir = path.join(root, 'data');
    const port = await freePort();
    const server = await startServer({ port, dataDir, graphTermIndex: false, pairIndexBytes: 2 });
    const database = 'binder_test';
    const pool = new CheetahPool({
        port,
        size: 2,
        database,
        // Trie geometry is adopted only when the directory is created, so the
        // override has to be recorded on the name before anything is written.
        databaseOptions: { pair_bytes: 2 },
    });

    t.after(async () => {
        await pool.close();
        await server.stop();
        fs.rmSync(root, { recursive: true, force: true });
    });
    await pool.connect();

    await t.test('a value round-trips through INSERT + PAIR_SET', async () => {
        await kv.putValue(pool, 'k:plain', 'hello');
        assert.equal(await kv.getValue(pool, 'k:plain'), 'hello');
        assert.equal(await kv.getValue(pool, 'k:absent'), null);
    });

    await t.test('a UTF-8 payload survives the latin1 wire', async () => {
        await kv.putJson(pool, 'k:accents', { name: 'Café Ünicode — ok' }, { upsert: true });
        assert.deepEqual(await kv.getJson(pool, 'k:accents'), { name: 'Café Ünicode — ok' });
    });

    await t.test('text of any script means the same in both transports, alone or in a burst', async () => {
        const graph = require('../lib/graph');
        const records = require('../lib/records');
        for (const binary of [false, true]) {
            const conn = new CheetahPool({ port, size: 1, database, databaseOptions: { pair_bytes: 2 }, binary });
            await conn.connect();
            try {
                const id = `equìvoco-${binary}`;
                await graph.setNode(conn, { id, labels: ['città', '東京'] });
                const found = await graph.getNodes(conn, [id]);
                assert.deepEqual(found.get(id).labels, ['città', '東京']);

                const names = Array.from({ length: 40 }, (unused, index) => `perché 東京 ${index}`);
                await Promise.all(names.map((name, index) =>
                    kv.putJson(conn, `u:${binary}:${index}`, { name }, { upsert: true })));
                for (const index of [0, 20, 39]) {
                    assert.deepEqual(await kv.getJson(conn, `u:${binary}:${index}`), { name: names[index] });
                }
                const burst = await Promise.all(names.map((unused, index) => kv.getJson(conn, `u:${binary}:${index}`)));
                assert.deepEqual(burst.map((row) => row.name), names);

                // Two keys that used to be cut down to the same byte.
                await kv.putValue(conn, `s:${binary}:東`, 'east', { upsert: true });
                await kv.putValue(conn, `s:${binary}:q`, 'latin', { upsert: true });
                assert.equal(await kv.getValue(conn, `s:${binary}:東`), 'east');

                const table = `città_${binary}`;
                await records.define(conn, table, ['qualità:string:16']);
                await records.setRow(conn, table, 'perché', { qualità: 'più 東' });
                assert.equal((await records.getRow(conn, table, 'perché')).qualità, 'più 東');
            } finally {
                await conn.close();
            }
        }
    });

    await t.test('an upsert edits in place and keeps the absolute key', async () => {
        const first = await kv.putValue(pool, 'k:edit', 'one', { upsert: true });
        const second = await kv.putValue(pool, 'k:edit', 'two-longer', { upsert: true });
        assert.equal(second, first);
        assert.equal(await kv.getValue(pool, 'k:edit'), 'two-longer');
    });

    await t.test('a batched write binds every key in one request', async () => {
        const entries = Array.from({ length: 64 }, (unused, index) => ({
            key: `b:${hex(index, 4, 'index')}`,
            payload: { index },
        }));
        assert.equal(await kv.putJsonBatch(pool, entries), 64);
        assert.deepEqual(await kv.getJson(pool, 'b:0007'), { index: 7 });
    });

    await t.test('a scan pages through a prefix and stops', async () => {
        // 64 rows against a page of 10: the cursor is what makes this whole.
        const items = await kv.scanAll(pool, 'b:', { limit: 10 });
        assert.equal(items.length, 64);
        const keys = new Set(items.map((item) => item.key));
        assert.equal(keys.size, 64);
        assert.ok(keys.has('b:003f'));
    });

    await t.test('the continuations reducer hydrates payloads during the scan', async () => {
        const items = await kv.scanAll(pool, 'b:', { limit: 10, reducer: 'continuations' });
        assert.equal(items.length, 64);
        for (const item of items) {
            const payload = JSON.parse(Buffer.from(item.payloadBase64, 'base64').toString('utf8'));
            assert.equal(typeof payload.index, 'number');
        }
    });

    await t.test('deletePair unbinds a name and is idempotent afterwards', async () => {
        await kv.putValue(pool, 'k:doomed', 'bye');
        assert.equal(await kv.deletePair(pool, 'k:doomed'), 1);
        assert.equal(await kv.getValue(pool, 'k:doomed'), null);
        assert.equal(await kv.deletePair(pool, 'k:doomed'), 0);
    });

    await t.test('the vocabulary allocates each name exactly one token', async () => {
        const vocabulary = new TokenVocabulary(pool);
        const names = Array.from({ length: 40 }, (unused, index) => `descriptor-${index}`);
        const tokens = await vocabulary.tokensFor(names);
        assert.equal(new Set(tokens).size, 40);
        // Re-resolving is stable, and the reverse direction agrees.
        assert.deepEqual(await vocabulary.tokensFor(names), tokens);
        assert.equal(await new TokenVocabulary(pool).nameFor(tokens[9]), names[9]);
    });

    await t.test('structured traversal returns full edge provenance in both transports', async () => {
        await graph.setEdge(pool, { from: 'tr:a', to: 'tr:b', type: 'located_in', props: { quote: 'A is located in B.' } });
        for (const binary of [false, true]) {
            const conn = new CheetahClient({ port, database, binary });
            try {
                const first = await conn.send(graph.buildTraversal({ id: 'tr:a', type: 'located_in' }));
                assert.equal(first.ok, true, first.raw);
                const rows = JSON.parse(Buffer.from(first.fields.payload, 'base64').toString());
                assert.equal(rows[0].props.quote, 'A is located in B.');
                const reverse = await conn.send(graph.buildTraversal({ id: 'tr:b', direction: 'in' }));
                assert.equal(reverse.ok, true, reverse.raw);
                assert.equal(Number(reverse.fields.matches), 1);
            } finally { await conn.close(); }
        }
    });

    await t.test('recall finds what several seeds have in common', async () => {
        await graph.setNode(pool, { id: 'mdoc1', labels: ['doc'], props: { title: 'a doc' } });
        await graph.setNode(pool, { id: 'mdoc2', labels: ['doc'] });
        const applied = await graph.setEdgeBatch(pool, [
            { from: 'wapple', to: 'mdoc1', weight: 1 },
            { from: 'wpear', to: 'mdoc1', weight: 1 },
            { from: 'wpear', to: 'mdoc2', weight: 1 },
        ], { type: 'mention', directed: 1 });
        assert.equal(applied.failed, 0);
        assert.equal(applied.applied, 3);

        assert.equal((await graph.degree(pool, { id: 'wpear', type: 'mention' })).degree, 2);
        assert.equal((await graph.degree(pool, { id: 'wnever', type: 'mention' })).degree, 0);
        assert.equal((await graph.getNode(pool, 'mdoc1')).props.title, 'a doc');
        assert.equal(await graph.getNode(pool, 'mabsent'), null);
        const both = await graph.getNodes(pool, ['mdoc1', 'mabsent', 'mdoc2']);
        assert.deepEqual([...both.keys()], ['mdoc1', 'mdoc2']);

        const hits = await graph.recallBatched(pool, {
            seeds: ['wapple', 'wpear'],
            hops: 1,
            decay: 1,
            type: 'mention',
        });
        const ranked = hits.filter((hit) => hit.id.startsWith('mdoc'));
        assert.equal(ranked[0].id, 'mdoc1', 'the document both seeds reach ranks first');
        assert.equal(ranked[0].sourceCount, 2);

        await graph.setEdge(pool, { from: 'wapple', to: 'kfruit', type: 'kind' });
        const { suggestions, peers } = await graph.suggest(pool, { id: 'wpear', types: ['kind'] });
        assert.equal(peers, 1);
        assert.deepEqual(suggestions.map(({ type, id, support, peers: voters }) => ({ type, id, support, voters })),
            [{ type: 'kind', id: 'kfruit', support: 1, voters: ['wapple'] }]);
    });

    await t.test('joined answer projection, continuation and exact count work in both transports', async () => {
        await graph.setEdge(pool, { from: 'ql:a', to: 'ql:b', type: 't' });
        for (const to of ['ql:c', 'ql:d']) await graph.setEdge(pool, { from: 'ql:b', to, type: 'u' });
        for (const binary of [false, true]) {
            const conn = new CheetahClient({ port, database, binary });
            try {
                const base = "MATCH (id='ql:a')-[:t]->(*) JOIN (to)-[:u]->(*) WHERE from.id != @join1.to.id ";
                const clause = base + 'RETURN DISTINCT join1.to.id AS value LIMIT 1';
                const first = await graph.query(conn, clause);
                assert.equal(first.complete, false);
                const second = await graph.query(conn, `${clause} CURSOR ${first.nextCursor}`);
                assert.equal(second.complete, true);
                assert.deepEqual([...first.payload, ...second.payload].map((row) => row.value).sort(), ['ql:c', 'ql:d']);
                const exact = await graph.query(conn, base + 'RETURN COUNT(DISTINCT join1.to.id) AS value LIMIT 1');
                assert.equal(exact.complete, true);
                assert.deepEqual(exact.payload, [{ value: 2 }]);
            } finally { await conn.close(); }
        }
    });

    await t.test('a record table round-trips and survives a schema change', async () => {
        await records.define(pool, 'ngram', 'cnt:uint:4,prob:float:8,label:string:12', {
            ifNotExists: true,
        });
        await records.setRow(pool, 'ngram', 'berlin', { cnt: 42, prob: 0.25, label: 'city' });
        await records.setRow(pool, 'ngram', 'lisbon', { cnt: 7 });
        assert.deepEqual(await records.getRow(pool, 'ngram', 'berlin'), {
            cnt: 42,
            prob: 0.25,
            label: 'city',
        });

        // A partial write leaves the other fields alone.
        await records.setRow(pool, 'ngram', 'berlin', { cnt: 43 });
        assert.equal((await records.getRow(pool, 'ngram', 'berlin')).label, 'city');

        // A field added later reads null on the rows that predate it.
        await records.alter(pool, 'ngram', { add: 'novelty:float:8', drop: 'label' });
        assert.equal((await records.getRow(pool, 'ngram', 'berlin')).novelty, null);
        const schema = await records.schema(pool, 'ngram', { rows: true });
        assert.equal(schema.deadBytes, 12);
        assert.equal(schema.rows, 2);

        const compacted = await records.compact(pool, 'ngram');
        assert.equal(compacted.rewritten, 2);
        assert.equal(compacted.deadBytes, 0);
        assert.equal((await records.getRow(pool, 'ngram', 'berlin')).cnt, 43);

        const rows = await records.scanAll(pool, 'ngram', { limit: 1 });
        assert.deepEqual(rows.map((row) => row.key).sort(), ['berlin', 'lisbon']);
        assert.equal(await records.deleteRow(pool, 'ngram', 'berlin'), true);
        assert.equal(await records.dropTable(pool, 'ngram'), 1);
        assert.equal(await records.schema(pool, 'ngram'), null);
    });

    await t.test('a database can be created with settings of its own', async () => {
        const created = await admin.createDatabase(pool, 'binder_adhoc', { payload_cache_mb: 8 });
        assert.equal(created.name, 'binder_adhoc');
        assert.equal(created.settings.payload_cache_bytes, String(8 * 1024 * 1024));
        // Creating it twice is an error, not a silent adoption of the directory.
        await assert.rejects(() => admin.createDatabase(pool, 'binder_adhoc'), /database_exists/);
        const listed = await admin.listDatabases(pool);
        const adhoc = listed.find((entry) => entry.name === 'binder_adhoc');
        assert.ok(adhoc, 'DB_LIST reports the database that was just created');
        assert.equal(adhoc.adHoc, true);
        assert.equal(adhoc.settings.payload_cache_bytes, 8 * 1024 * 1024);
        const configured = await admin.configureDatabase(pool, 'binder_adhoc', {
            payload_cache_entries: 17,
            graph_cache_sample: 0.5,
        });
        assert.equal(configured.loaded, true);
        assert.deepEqual(configured.applied, ['payload_cache_entries', 'graph_cache_sample']);
    });

    await t.test('a database goes into one file and comes back whole', async () => {
        await kv.putValue(pool, 'export:probe', 'città');
        const id = await jobs.submit(pool, admin.buildExportDatabase(database, { file: 'binder_node' }));
        const exported = admin.parseExport(await jobs.awaitJob(pool, id, { pollIntervalMs: 100, timeoutMs: 30000 }));
        assert.equal(exported.name, database);
        assert.ok(exported.bytes > 0 && exported.pairs > 0);
        await assert.rejects(() => admin.exportDatabase(pool, database, { file: 'binder_node' }), /export_file_exists/);
        const imported = await admin.importDatabase(pool, 'binder_restored', {
            file: 'binder_node', settings: { pair_bytes: 2, packed_pair_nodes: false },
        });
        assert.equal(imported.source, database);
        assert.equal(imported.pairs, exported.pairs);
        assert.equal(imported.values, exported.values);
        const restored = new CheetahClient({ port, database: 'binder_restored' });
        try {
            assert.equal(await kv.getValue(restored, 'export:probe'), 'città');
            assert.equal((await admin.packPairNodes(restored)).converted, true);
            assert.equal((await admin.packPairNodes(restored)).converted, false);
            assert.equal(await kv.getValue(restored, 'export:probe'), 'città');
        } finally {
            await restored.close();
        }
    });

    await t.test('a detached reduce runs through the JOB envelope', async () => {
        assert.equal(await jobs.supportsJobApi(pool), true);
        const jobId = await jobs.submit(pool, 'PAIR_REDUCE continuations b: 256');
        const result = await jobs.awaitJob(pool, jobId, { pollIntervalMs: 100, timeoutMs: 30000 });
        assert.equal(Number(result.fields.count), 64);
    });

    await t.test('the server gauges and the log ring are readable', async () => {
        const stats = await admin.systemStats(pool);
        assert.ok((stats.logicalCores || 0) >= 1);
        assert.ok(Array.isArray(await admin.logFlush(pool)));
        assert.ok((await admin.fileCheckpoint(pool)) >= 0);
    });

    await t.test('a subclass inherits connect, ids and accounting', async () => {
        const notes = new NoteStore({ pool });
        await notes.connect();
        assert.equal(await notes.getValue('cfg:note_layout'), '1');

        const id = await notes.put('remember this');
        assert.equal((await notes.getJson(notes.noteKey(id))).text, 'remember this');

        const summary = await notes.namespaceSummary(['note:', 'b:']);
        assert.equal(summary.namespaces['note:'].count, 1);
        assert.equal(summary.namespaces['b:'].count, 64);
        assert.ok(summary.totalPayloadBytes > 0);

        // Closing a store that borrowed the pool must leave the pool usable.
        await notes.close();
        assert.equal(await kv.getValue(pool, 'k:plain'), 'hello');
    });

    await t.test('a mismatched layout version is refused on connect', async () => {
        const newer = new CheetahDatabase({
            pool,
            layout: { key: 'cfg:note_layout', version: 2, label: 'note layout' },
        });
        await assert.rejects(() => newer.connect(), /note layout 1 is incompatible with codec 2/);
    });

    await t.test('mutateJson survives concurrent increments of one key', async () => {
        const counter = new CheetahDatabase({ pool });
        await counter.connect();
        await Promise.all(Array.from({ length: 20 }, () =>
            counter.mutateJson('c:hits', { count: 0 }, (record) => ({ count: record.count + 1 }))
        ));
        assert.deepEqual(await counter.getJson('c:hits'), { count: 20 });
    });

    await t.test('reset drops the database on every connection', async () => {
        const store = new NoteStore({ pool, database });
        await store.connect();
        await store.put('gone after the reset');

        await store.reset();
        assert.equal(store.notes.size, 0, 'reset clears caches describing the old database');
        assert.equal(await kv.getValue(pool, 'k:plain'), null);
        // Every connection must still be usable, not just the one that reset.
        for (let round = 0; round < 4; round += 1) {
            await kv.putValue(pool, `after:${round}`, 'ok');
            assert.equal(await kv.getValue(pool, `after:${round}`), 'ok');
        }
    });

    await t.test('a single client pipelines without losing a response', async () => {
        // The protocol has no request ids: responses match commands by arrival
        // order. Issuing more commands than `maxInFlight` at once is the case
        // where a queue that reordered writes would show up as answers matched
        // to the wrong command.
        const single = new CheetahClient({ port, database, maxInFlight: 4 });
        await single.connect();
        const written = await Promise.all(
            Array.from({ length: 40 }, (unused, index) =>
                kv.putValue(single, `p:${hex(index, 4, 'index')}`, `value-${index}`))
        );
        assert.equal(new Set(written).size, 40, 'every INSERT got its own absolute key');
        const read = await Promise.all(
            Array.from({ length: 40 }, (unused, index) => kv.getValue(single, `p:${hex(index, 4, 'index')}`))
        );
        read.forEach((value, index) => assert.equal(value, `value-${index}`));
        await single.close();
    });

    await t.test('a binary connection speaks the same protocol as a text one', async () => {
        // The point of the binary mode: the transport changes, nothing above it
        // does. The same free-function layers run over a socket that carries
        // 2-byte command indices and typed values.
        const bin = new CheetahClient({ port, database, binary: { uint: 4, float: 4 } });
        await bin.connect();
        try {
            assert.ok(bin.binary, 'the handshake left a session behind');
            assert.equal(bin.binary.widths.uint, 4);
            assert.equal(bin.binary.widths.int, 8, 'a width left at 0 keeps the server default');
            assert.ok(bin.binary.commandId('RECORD') > 0, 'the ack carried the command index');
            assert.ok(bin.binary.keyId('table') > 0, 'the ack carried the argument keys');

            // The index the ack delivered must be the one ALIAS reports.
            const digest = await aliasCommands.aliasDigest(bin);
            assert.ok(bin.binary.matchesDigest(digest.digest));

            await kv.putValue(bin, 'bin:plain', 'hello');
            assert.equal(await kv.getValue(bin, 'bin:plain'), 'hello');

            // A payload full of the characters the response grammar uses is
            // where the framing earns its keep: commas and spaces are data,
            // not delimiters.
            const awkward = 'a,b c,,d  e';
            await kv.putValue(bin, 'bin:awkward', awkward);
            assert.equal(await kv.getValue(bin, 'bin:awkward'), awkward);
            await kv.putJson(bin, 'bin:json', { name: 'Berlin, DE', n: 42 }, { upsert: true });
            assert.deepEqual(await kv.getJson(bin, 'bin:json'), { name: 'Berlin, DE', n: 42 });

            await records.define(bin, 'bin_rows', ['cnt:uint:4', 'prob:float:4']);
            await records.setRow(bin, 'bin_rows', 'berlin', { cnt: 42, prob: 0.25 });
            const row = await records.getRow(bin, 'bin_rows', 'berlin');
            assert.equal(row.cnt, 42);
            assert.equal(row.prob, 0.25);

            // Per-table widths are a property of the database, so they are set
            // once and every client reads the same resolved answer.
            const written = await aliasCommands.tableProfile(bin, 'bin_rows', { uint: 4, float: 4 });
            assert.equal(written.updated, true);
            assert.equal(written.uint, 4);
            const text = new CheetahClient({ port, database });
            await text.connect();
            try {
                const seen = await aliasCommands.tableProfile(text, 'bin_rows');
                assert.equal(seen.uint, 4);
                assert.equal(seen.float, 4);
                assert.equal(seen.declared, true);
            } finally {
                await text.close();
            }

            // And an error still arrives as an error, reason intact.
            const missing = await bin.send('RECORD get table=bin_rows key=nope');
            assert.equal(missing.ok, false);
            assert.match(missing.error, /not_found/);
        } finally {
            await bin.close();
        }
    });
});
