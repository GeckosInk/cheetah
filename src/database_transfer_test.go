package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTransferEngine(t *testing.T, dataDir string, configure func(*Config)) *Engine {
	t.Helper()
	cfg := defaultConfig()
	cfg.DataDir = dataDir
	if configure != nil {
		configure(&cfg)
	}
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	t.Cleanup(func() {
		engine.Close()
		engine.waitDiscarded()
	})
	return engine
}

func mustDatabase(t *testing.T, engine *Engine, name string) *Database {
	t.Helper()
	db, err := engine.GetDatabase(name)
	if err != nil {
		t.Fatalf("GetDatabase(%s): %v", name, err)
	}
	return db
}

func mustControl(t *testing.T, engine *Engine, command, args string) string {
	t.Helper()
	resp := controlCommand(t, engine, command, args)
	if !strings.HasPrefix(resp, "SUCCESS,") {
		t.Fatalf("%s %s = %q", command, args, resp)
	}
	return resp
}

// databaseContents è tutto ciò che si può chiedere a un database, in una forma
// confrontabile: nomi con chiave e visibilità, valori per chiave assoluta. Senza le
// righe della cache del grafo, che cambiano da sole.
func databaseContents(t *testing.T, db *Database) (pairs []string, values map[uint64]string) {
	t.Helper()
	cached := map[uint64]bool{}
	if err := db.eachPairSorted(func(page []PairScanResult) error {
		for _, pair := range page {
			if bytes.HasPrefix(pair.Value, []byte("\x07gc:")) {
				cached[pair.Key] = true
				continue
			}
			pairs = append(pairs, fmt.Sprintf("%x=%d/%v", pair.Value, pair.Key, pair.Hidden))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	lanes, err := db.keyLanes()
	if err != nil {
		t.Fatal(err)
	}
	values = make(map[uint64]string)
	for _, lane := range lanes {
		if err := lane.eachRow(func(sequence uint64, entry []byte) error {
			key, err := db.keyFormat.encode(lane.slot, sequence)
			if err != nil || cached[key] {
				return err
			}
			resp, err := db.Read(key)
			if err != nil {
				return fmt.Errorf("READ %d: %w", key, err)
			}
			values[key] = resp
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return pairs, values
}

func requireSameContents(t *testing.T, got, want *Database) {
	t.Helper()
	gotPairs, gotValues := databaseContents(t, got)
	wantPairs, wantValues := databaseContents(t, want)
	if !slices.Equal(gotPairs, wantPairs) {
		t.Errorf("%d pairs, want %d; or different ones", len(gotPairs), len(wantPairs))
	}
	for key, value := range wantValues {
		if gotValues[key] != value {
			t.Errorf("value %d = %.60q, want %.60q", key, gotValues[key], value)
		}
	}
	if len(gotValues) != len(wantValues) {
		t.Errorf("%d values, want %d", len(gotValues), len(wantValues))
	}
}

// fillEverything usa ogni parte del server che lascia qualcosa su disco, con
// abbastanza cancellazioni da lasciare buchi ovunque.
func fillEverything(t *testing.T, db *Database, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	var keys []uint64
	for i := 0; i < 1500; i++ {
		payload := make([]byte, 1+rng.Intn(300))
		rng.Read(payload)
		key, failure, err := db.persistPayload(payload, 0)
		if failure != "" || err != nil {
			t.Fatalf("persistPayload: %s %v", failure, err)
		}
		keys = append(keys, key)
		if err := db.setPairValue([]byte(packedKey(rng)), key, i%5 == 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 400; i++ {
		at := rng.Intn(len(keys))
		if i%4 != 0 { // un valore cancellato può lasciare nomi che non portano a niente
			mustDeleteKey(t, db, keys[at])
		} else if _, err := db.Edit(keys[at], bytes.Repeat([]byte{byte(i)}, 1+rng.Intn(500))); err != nil {
			t.Fatal(err)
		}
		if i%4 != 0 {
			keys = slices.Delete(keys, at, at+1)
		}
	}
	for i := 0; i < 300; i++ {
		mustCommand(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=n%d to=n%d type=knows weight=0.%d", rng.Intn(60), rng.Intn(60), 1+rng.Intn(9)))
	}
	mustCommand(t, db, "GRAPH_NODE_DEL id=n3")
	mustCommand(t, db, "GRAPH_RECALL seeds=n1,n2 hops=2")
	mustCommand(t, db, "RECORD define table=people fields=age:uint:2,name:string:12")
	for i := 0; i < 40; i++ {
		mustCommand(t, db, fmt.Sprintf("RECORD set table=people key=p%02d age=%d name=u%d", i, i, i))
	}
	mustCommand(t, db, "RECORD index table=people field=age")
	mustCommand(t, db, "DEL records table=people key=p07")
	mustCommand(t, db, "PREDICT_SET key=apple value=fruit prob=0.75 table=words")
	mustCommand(t, db, "ALIAS profile table=words float=8")
}

func TestExportImportRoundTrip(t *testing.T) {
	for _, variant := range []struct {
		name, settings string
	}{
		{"stride1", "pair_bytes=1"},
		{"stride2", "pair_bytes=2 graph_cache_capacity=1234"},
		{"file nodes", "pair_bytes=2 packed_pair_nodes=0"},
		{"sharded keys", "pair_bytes=1 sharded_key_slots=1 key_slot_bits=5"},
	} {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			engine := newTransferEngine(t, filepath.Join(root, "data"), nil)
			mustControl(t, engine, "DB_CREATE", "source "+variant.settings)
			source := mustDatabase(t, engine, "source")
			fillEverything(t, source, 1)
			// Un database aperto da un vecchio server ha già passato una chiusura.
			engine.Close()

			engine = newTransferEngine(t, filepath.Join(root, "data"), nil)
			resp := mustControl(t, engine, "DB_EXPORT", "source")
			if !strings.HasPrefix(resp, "SUCCESS,database_exported=source,file=source.cheetah,bytes=") {
				t.Fatalf("DB_EXPORT = %q", resp)
			}
			resp = mustControl(t, engine, "DB_IMPORT", "copy file=source.cheetah")
			if !strings.HasPrefix(resp, "SUCCESS,database_imported=copy,file=source.cheetah,source=source,pairs=") {
				t.Fatalf("DB_IMPORT = %q", resp)
			}
			source, imported := mustDatabase(t, engine, "source"), mustDatabase(t, engine, "copy")
			requireSameContents(t, imported, source)
			for _, line := range []string{
				"PREDICT_QUERY key=apple table=words",
				"RECORD select table=people field=age op=ge value=30",
				"RECORD schema table=people",
				"ALIAS profile table=words",
				"GRAPH_NEIGHBORS id=n1 direction=out",
				"GRAPH_QUERY MATCH (id='n1')-[:knows]->(*) RETURN edges",
				"GRAPH_RECALL seeds=n1,n2 hops=2 cache=off",
				"GRAPH_TERM_INDEX action=stats",
			} {
				if got, want := mustCommand(t, imported, line), mustCommand(t, source, line); got != want {
					t.Errorf("%s\n got %s\nwant %s", line, got, want)
				}
			}
			if got, want := imported.settings.PairIndexBytes, source.settings.PairIndexBytes; got != want {
				t.Errorf("stride %d, want %d", got, want)
			}
			if got, want := imported.keyFormat, source.keyFormat; got != want {
				t.Errorf("key format %+v, want %+v", got, want)
			}
			if strings.Contains(variant.settings, "1234") && imported.settings.GraphCacheCapacity != 1234 {
				t.Errorf("settings.ini not carried over: %+v", imported.settings)
			}

			// Un nuovo valore prende una chiave cancellata, non una in uso.
			_, before := databaseContents(t, imported)
			for i := 0; i < 50; i++ {
				key := mustInsertPayload(t, imported, fmt.Sprintf("new-%d", i))
				if _, used := before[key]; used {
					t.Fatalf("INSERT reused live key %d", key)
				}
			}
			_, after := databaseContents(t, imported)
			for key, value := range before {
				if after[key] != value {
					t.Fatalf("value %d changed after new writes", key)
				}
			}
			mustCommand(t, imported, "GRAPH_EDGE_SET from=n1 to=brand_new type=knows")
			mustCommand(t, imported, "GRAPH_EDGE_GET from=n1 to=brand_new type=knows")
			if partial, _ := filepath.Glob(filepath.Join(root, "data_exports", "*"+exportPartialSuffix)); len(partial) != 0 {
				t.Errorf("partial files left: %v", partial)
			}
		})
	}
}

// Ciò che un import costruisce non ha né slot né jump abbandonati, per quanto
// l'originale ne avesse.
func TestImportLeavesNoDeadSpace(t *testing.T) {
	root := t.TempDir()
	engine := newTransferEngine(t, filepath.Join(root, "data"), nil)
	mustControl(t, engine, "DB_CREATE", "source pair_bytes=2 graph_cache_enabled=0")
	source := mustDatabase(t, engine, "source")
	rng := rand.New(rand.NewSource(3))
	churnPairs(t, source, rng, map[string]uint64{}, 20000)
	for i := 0; i < 400; i++ {
		key := mustInsertPayload(t, source, fmt.Sprintf("%0*d", 1+i%7, i%7))
		if i%2 == 0 {
			mustDeleteKey(t, source, key)
		}
	}
	nodes, _ := reachableTrie(t, source)
	if int(source.nextPairTableID.Load()) <= nodes {
		t.Fatal("the source has no dead nodes: this test proves nothing")
	}
	mustControl(t, engine, "DB_EXPORT", "source")

	dir := filepath.Join(root, "built")
	imp := databaseImporter{name: "built", dir: dir, defaults: engine.cfg.DatabaseDefaults}
	file, err := os.Open(filepath.Join(root, "data_exports", "source.cheetah"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := os.MkdirAll(filepath.Join(dir, "records"), 0755); err != nil {
		t.Fatal(err)
	}
	info, _ := file.Stat()
	imp.values = &valueFileWriter{dir: dir, sizes: make(map[uint32]*valueFile)}
	if err := runOrdered(2, func(emit func(sealedExportBlock) bool) error {
		return readExportBlocks(file, info.Size(), emit, func(int, int) {})
	}, openExportBlock, imp.apply); err != nil {
		t.Fatal(err)
	}
	defer imp.db.Close()
	// Contato prima di chiudere, quando i contatori sono ancora esatti.
	checkNoDeadSpace(t, imp.db)
	total := int64(0)
	tables, _ := filepath.Glob(filepath.Join(dir, "values_*_*.table"))
	for _, table := range tables {
		info, err := os.Stat(table)
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	if total != int64(imp.counts.payloadBytes) {
		t.Errorf("value tables hold %d bytes for %d bytes of payload", total, imp.counts.payloadBytes)
	}
}

func TestImportGeometry(t *testing.T) {
	engine := newTransferEngine(t, filepath.Join(t.TempDir(), "data"), func(cfg *Config) {
		cfg.DatabaseDefaults.PairIndexBytes = 1
	})
	// La geometria viene da DATABASE: nel settings.ini c'è solo ciò che è chiesto.
	mustControl(t, engine, "DB_CREATE", "asked pair_bytes=2")
	fillEverything(t, mustDatabase(t, engine, "asked"), 2)
	mustControl(t, engine, "DB_CREATE", "sharded sharded_key_slots=1 key_slot_bits=4")
	mustInsertPayload(t, mustDatabase(t, engine, "sharded"), "x")
	mustInsertPayload(t, mustDatabase(t, engine, "plain"), "x")
	for _, name := range []string{"asked", "sharded", "plain"} {
		mustControl(t, engine, "DB_EXPORT", name)
	}
	for _, step := range []struct {
		args          string
		stride        int
		sharded, pack bool
	}{
		{"a file=asked.cheetah", 2, false, true},
		{"b file=asked.cheetah pair_bytes=1", 1, false, true},
		{"c file=asked.cheetah pair_bytes=1 packed_pair_nodes=0", 1, false, false},
		{"d file=plain.cheetah", 1, false, true},
		{"e file=sharded.cheetah", 1, true, true},
	} {
		mustControl(t, engine, "DB_IMPORT", step.args)
		name := strings.Fields(step.args)[0]
		db := mustDatabase(t, engine, name)
		if db.settings.PairIndexBytes != step.stride || db.keyFormat.sharded != step.sharded || (db.pairNodes.Load().pack != nil) != step.pack {
			t.Errorf("%s: stride %d sharded %v packed %v", step.args, db.settings.PairIndexBytes, db.keyFormat.sharded, db.pairNodes.Load().pack != nil)
		}
		if strings.Contains(step.args, "asked") {
			requireSameContents(t, db, mustDatabase(t, engine, "asked"))
		}
	}
	for _, args := range []string{
		"x file=plain.cheetah sharded_key_slots=1",
		"x file=sharded.cheetah sharded_key_slots=0",
		"x file=sharded.cheetah key_slot_bits=6",
	} {
		if resp := controlCommand(t, engine, "DB_IMPORT", args); !strings.HasPrefix(resp, "ERROR,cannot_db_import:key_slots_cannot_change") {
			t.Errorf("DB_IMPORT %s = %q", args, resp)
		}
	}
	// Gli override del comando restano: valgono anche dopo un riavvio.
	engine.Close()
	engine = newTransferEngine(t, engine.basePath, nil)
	if db := mustDatabase(t, engine, "c"); db.settings.PairIndexBytes != 1 || db.settings.PackedPairNodes {
		t.Errorf("command overrides lost on reopen: %+v", db.settings)
	}
}

func TestImportRefusesDamagedFiles(t *testing.T) {
	root := t.TempDir()
	engine := newTransferEngine(t, filepath.Join(root, "data"), nil)
	fillEverything(t, mustDatabase(t, engine, "source"), 4)
	mustControl(t, engine, "DB_EXPORT", "source")
	mustInsertPayload(t, mustDatabase(t, engine, "victim"), "still here")
	good, err := os.ReadFile(filepath.Join(root, "data_exports", "source.cheetah"))
	if err != nil {
		t.Fatal(err)
	}
	var blocks [][]byte
	for at := exportFileHeaderSize; at < len(good); {
		size := exportBlockHeaderSize + int(binary.BigEndian.Uint64(good[at+24:]))
		blocks = append(blocks, good[at:at+size])
		at += size
	}
	if len(blocks) < 6 {
		t.Fatalf("only %d blocks", len(blocks))
	}
	join := func(blocks ...[]byte) []byte {
		return append(slices.Clone(good[:exportFileHeaderSize]), bytes.Join(blocks, nil)...)
	}
	damaged := map[string][]byte{
		"empty":            {},
		"not an export":    []byte("PK\x03\x04 something else entirely"),
		"newer version":    append([]byte("CHDB\x02\x00\x00\x00"), good[exportFileHeaderSize:]...),
		"header only":      good[:exportFileHeaderSize],
		"last byte gone":   good[:len(good)-1],
		"last block gone":  join(blocks[:len(blocks)-1]...),
		"trailing bytes":   append(slices.Clone(good), 0),
		"block missing":    join(append(slices.Clone(blocks[:2]), blocks[3:]...)...),
		"block repeated":   join(append(slices.Clone(blocks[:3]), blocks[2:]...)...),
		"blocks swapped":   join(append([][]byte{blocks[0], blocks[2], blocks[1]}, blocks[3:]...)...),
		"two files joined": append(slices.Clone(good), good...),
	}
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < 24; i++ {
		flipped := slices.Clone(good)
		at := rng.Intn(len(good))
		if i < len(blocks) { // almeno un bit nell'intestazione di ogni blocco
			at = exportFileHeaderSize
			for _, block := range blocks[:i] {
				at += len(block)
			}
			at += rng.Intn(exportBlockHeaderSize)
		}
		if at >= 5 && at < exportFileHeaderSize {
			continue // riservati
		}
		flipped[at] ^= 1 << rng.Intn(8)
		damaged[fmt.Sprintf("bit flipped at %d", at)] = flipped
		cut := rng.Intn(len(good))
		damaged[fmt.Sprintf("cut at %d", cut)] = good[:cut]
	}
	listing := func() []string {
		engine.waitDiscarded()
		entries, err := os.ReadDir(engine.basePath)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		return names
	}
	before := listing()
	bad := filepath.Join(root, "data_exports", "bad.cheetah")
	for name, data := range damaged {
		if err := os.WriteFile(bad, data, 0644); err != nil {
			t.Fatal(err)
		}
		for _, args := range []string{"fresh file=bad.cheetah", "victim file=bad.cheetah replace=1"} {
			resp := controlCommand(t, engine, "DB_IMPORT", args)
			if !strings.HasPrefix(resp, "ERROR,cannot_db_import:") {
				t.Errorf("%s: DB_IMPORT %s = %q", name, args, resp)
			}
		}
	}
	if after := listing(); !slices.Equal(before, after) {
		t.Errorf("data dir = %v, want %v", after, before)
	}
	assertStoredValue(t, mustDatabase(t, engine, "victim"), 1, []byte("still here"))
}

// Un file con CRC giusti ma contenuti impossibili non deve scrivere fuori dalla
// sua cartella né passare per buono.
func TestImportRefusesForgedContents(t *testing.T) {
	root := t.TempDir()
	engine := newTransferEngine(t, filepath.Join(root, "data"), nil)
	exports := filepath.Join(root, "data_exports")
	if err := os.MkdirAll(exports, 0755); err != nil {
		t.Fatal(err)
	}
	info := exportTask{kind: exportBlockInfo, raw: exportInfo{stride: 1, keys: keyFormat{slotBits: defaultKeySlotBits}, name: "forged"}.encode()}
	file := func(name string) exportTask {
		return exportTask{kind: exportBlockFile, raw: append(appendUvarintBytes(nil, []byte(name)), "data"...)}
	}
	values := func(pairs ...uint64) exportTask {
		var raw []byte
		for _, delta := range pairs {
			raw = appendUvarintBytes(binary.AppendUvarint(raw, delta), []byte("payload"))
		}
		return exportTask{kind: exportBlockValues, raw: raw}
	}
	end := func(counts exportCounts) exportTask { return exportTask{kind: exportBlockEnd, raw: counts.encode()} }
	pair := func(value string, key uint64) PairScanResult { return PairScanResult{Value: []byte(value), Key: key} }
	pairs := func(page ...PairScanResult) exportTask {
		return exportTask{kind: exportBlockPairs, raw: encodeExportPairs(page)}
	}
	forged := map[string][]exportTask{
		"path outside":        {info, file("../../escaped"), end(exportCounts{files: 1})},
		"path outside record": {info, file("records/../../escaped.schema"), end(exportCounts{files: 1})},
		"path outside table":  {info, file("prediction_/../../escaped.table"), end(exportCounts{files: 1})},
		"unknown file":        {info, file("main_keys.table"), end(exportCounts{files: 1})},
		"broken schema":       {info, file("records/people.schema"), end(exportCounts{files: 1})},
		"no info":             {end(exportCounts{})},
		"two infos":           {info, info, end(exportCounts{})},
		"wrong totals":        {info, values(1), end(exportCounts{values: 2, payloadBytes: 14})},
		"key zero":            {info, values(0), end(exportCounts{values: 1, payloadBytes: 7})},
		"repeated key":        {info, values(4, 0), end(exportCounts{values: 2, payloadBytes: 14})},
		"key too wide":        {info, values(1 << 50), end(exportCounts{values: 1, payloadBytes: 7})},
		"values after pairs":  {info, pairs(pair("a", 1)), values(1), end(exportCounts{pairs: 1, values: 1, payloadBytes: 7})},
		"unsorted pairs":      {info, pairs(pair("b", 1), pair("a", 1)), end(exportCounts{pairs: 2})},
		"repeated pair":       {info, pairs(pair("b", 1)), pairs(pair("b", 1)), end(exportCounts{pairs: 2})},
		"stride 3":            {{kind: exportBlockInfo, raw: append([]byte{3}, info.raw[1:]...)}, end(exportCounts{})},
		"truncated pair":      {info, {kind: exportBlockPairs, raw: []byte{0, 200, 'a'}}, end(exportCounts{pairs: 1})},
		"unknown kind":        {info, {kind: 9}, end(exportCounts{})},
	}
	write := func(tasks []exportTask) {
		out := bytes.NewBuffer([]byte("CHDB\x01\x00\x00\x00"))
		for i, task := range tasks {
			if _, err := writeExportBlock(out, exportBlock{kind: task.kind, rawLen: len(task.raw), data: task.raw}, uint32(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(exports, "forged.cheetah"), out.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for name, tasks := range forged {
		write(tasks)
		if resp := controlCommand(t, engine, "DB_IMPORT", "forged"); !strings.HasPrefix(resp, "ERROR,cannot_db_import:") {
			t.Errorf("%s: DB_IMPORT = %q", name, resp)
		}
	}
	engine.waitDiscarded()
	if entries, _ := os.ReadDir(engine.basePath); len(entries) != 0 {
		t.Errorf("data dir not empty: %v", entries)
	}
	if escaped, _ := filepath.Glob(filepath.Join(root, "escaped*")); len(escaped) != 0 {
		t.Errorf("files written outside: %v", escaped)
	}
	// Lo stesso file, detto bene, si importa: i rifiuti sopra non vengono da altro.
	write([]exportTask{info, values(1, 1), pairs(pair("a", 1), pair("b", 2)), end(exportCounts{values: 2, payloadBytes: 14, pairs: 2})})
	mustControl(t, engine, "DB_IMPORT", "forged")
	assertStoredValue(t, mustDatabase(t, engine, "forged"), 2, []byte("payload"))
}

func TestExportIsOneInstantUnderWrites(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		engine := newTransferEngine(t, filepath.Join(t.TempDir(), "data"), func(cfg *Config) {
			cfg.DatabaseDefaults.PairIndexBytes = stride
		})
		db := mustDatabase(t, engine, "live")
		const writers = 4
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					// Due nomi in un comando solo: un export non ne vede mai uno.
					items, _ := json.Marshal([]map[string]string{
						{"k": fmt.Sprintf("a/%d/%06d", w, i), "v": fmt.Sprintf("v%d", i)},
						{"k": fmt.Sprintf("b/%d/%06d", w, i), "v": fmt.Sprintf("v%d", i)},
					})
					resp, err := db.ExecuteCommand("PAIR_PUT_BATCH items=" + base64.StdEncoding.EncodeToString(items))
					if err != nil || !strings.Contains(resp, "applied=2") {
						t.Errorf("PAIR_PUT_BATCH = %q, %v", resp, err)
						return
					}
				}
			}()
		}
		for i := 0; i < 5; i++ {
			time.Sleep(30 * time.Millisecond)
			mustControl(t, engine, "DB_EXPORT", fmt.Sprintf("live file=shot%d", i))
		}
		close(stop)
		wg.Wait()
		for i := 0; i < 5; i++ {
			mustControl(t, engine, "DB_IMPORT", fmt.Sprintf("shot%d file=shot%d", i, i))
			shot := mustDatabase(t, engine, fmt.Sprintf("shot%d", i))
			for w := 0; w < writers; w++ {
				a := scanAll(t, shot, fmt.Sprintf("a/%d/", w))
				b := scanAll(t, shot, fmt.Sprintf("b/%d/", w))
				if len(a) != len(b) || (i == 4 && len(a) == 0) {
					t.Fatalf("shot %d writer %d: %d and %d names", i, w, len(a), len(b))
				}
				for n, pair := range a {
					if want := fmt.Sprintf("a/%d/%06d", w, n); string(pair.Value) != want {
						t.Fatalf("shot %d: name %d is %q, want %q", i, n, pair.Value, want)
					}
					assertStoredValue(t, shot, pair.Key, []byte(fmt.Sprintf("v%d", n)))
				}
			}
		}
	})
}

// Con la porta delle scritture chiusa, come durante un export, ogni lettura deve
// rispondere e ogni scrittura aspettare.
func TestReadsAnswerWhileAnExportRuns(t *testing.T) {
	engine := newTransferEngine(t, filepath.Join(t.TempDir(), "data"), nil)
	db := mustDatabase(t, engine, "live")
	fillEverything(t, db, 6)
	forceGraphCache(t, db, true)
	db.writeGate.Lock()
	release := sync.OnceFunc(db.writeGate.Unlock)
	defer release()
	answer := func(line string) chan string {
		out := make(chan string, 1)
		go func() {
			resp, err := db.ExecuteCommand(line)
			if err != nil {
				resp = "ERROR," + err.Error()
			}
			out <- resp
		}()
		return out
	}
	batch := base64.StdEncoding.EncodeToString([]byte(`["n1","n2"]`))
	for _, line := range []string{
		"READ 5", "PAIR_GET ctx:0000", "PAIR_SCAN * 10", "PAIR_SUMMARY ctx:", "PAIR_REDUCE counts ctx:",
		"GRAPH_NODE_GET id=n1", "GRAPH_EDGE_GET from=n1 to=n2 type=knows", "GRAPH_NEIGHBORS id=n1", "GRAPH_DEGREE id=n1",
		"GRAPH_NEIGHBOR_TYPES id=n1", "GRAPH_QUERY MATCH (id='n1')-[:knows]->(*) RETURN edges",
		"GRAPH_RECALL seeds=n1,n5 hops=3", "GRAPH_RECALL seeds=n1,n5 hops=3", "GRAPH_SIMILAR id=n1",
		"GRAPH_CACHE stats", "GRAPH_WORDS stats", "GRAPH_WORDS get word=n1", "GRAPH_CACHE links id=n1", "GRAPH_CACHE config sample=0.5",
		"RECORD get table=people key=p01", "RECORD scan table=people", "RECORD select table=people field=age op=eq value=4",
		"RECORD tables", "RECORD schema table=people", "PREDICT_QUERY key=apple table=words",
		"SYSTEM_STATS", "LOG_FLUSH", "CLUSTER_STATUS", "ALIAS digest",
		"BATCH GRAPH_DEGREE items=" + base64.StdEncoding.EncodeToString([]byte(`["id=n1","id=n2"]`)),
		"JOB submit PAIR_REDUCE counts ctx:", "JOB status id=reduce_1", "GRAPH_RECALL_ASYNC seeds=n1",
	} {
		select {
		case resp := <-answer(line):
			if strings.HasPrefix(resp, "ERROR,unknown") || strings.HasPrefix(resp, "ERROR,internal") {
				t.Errorf("%s = %q", line, resp)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waits for the export", line)
		}
	}
	waiting := map[string]chan string{}
	for _, line := range []string{
		"INSERT hello", "PAIR_SET zz 1", "GRAPH_EDGE_SET from=n1 to=n9 type=likes", "RECORD set table=people key=p99 age=1",
		"PREDICT_SET key=pear value=fruit prob=0.5 table=words", "GRAPH_CACHE put from=n1 to=n40 score=0.5",
		"GRAPH_WORDS learn concept=c words=dog,cane",
		"BATCH GRAPH_NODE_DEL items=" + batch,
	} {
		waiting[line] = answer(line)
	}
	time.Sleep(100 * time.Millisecond)
	for line, out := range waiting {
		select {
		case resp := <-out:
			t.Errorf("%s did not wait: %q", line, resp)
		default:
		}
	}
	release()
	for line, out := range waiting {
		select {
		case resp := <-out:
			if strings.HasPrefix(resp, "ERROR,unknown") || strings.HasPrefix(resp, "ERROR,internal") {
				t.Errorf("%s = %q", line, resp)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s never answered", line)
		}
	}
}

func TestReplacedDatabaseServesOtherConnections(t *testing.T) {
	engine := newTransferEngine(t, filepath.Join(t.TempDir(), "data"), nil)
	db := mustDatabase(t, engine, "shared")
	mine, other := &connSession{engine: engine, db: db}, &connSession{engine: engine, db: db}
	mine.execute("PAIR_SET kept 1")
	if resp := mine.execute("DB_EXPORT shared"); !strings.HasPrefix(resp, "SUCCESS,") {
		t.Fatal(resp)
	}
	other.execute("PAIR_SET later 2")
	if resp := mine.execute("DB_IMPORT shared"); resp != "ERROR,database_exists:shared" {
		t.Fatalf("DB_IMPORT over an existing database = %q", resp)
	}
	if resp := mine.execute("DB_IMPORT shared replace=1"); !strings.HasPrefix(resp, "SUCCESS,") {
		t.Fatal(resp)
	}
	for _, session := range []*connSession{other, mine} {
		if resp := session.execute("PAIR_GET kept"); !strings.HasPrefix(resp, "SUCCESS,") {
			t.Errorf("PAIR_GET kept = %q", resp)
		}
		if resp := session.execute("PAIR_GET later"); !strings.HasPrefix(resp, "ERROR,") {
			t.Errorf("PAIR_GET later = %q", resp)
		}
	}
	// Un comando già in viaggio sul vecchio handle non tocca i file nuovi.
	if resp, err := db.ExecuteCommand("PAIR_SET stale 3"); err != nil || resp != databaseClosedResponse {
		t.Errorf("write on the old handle = %q, %v", resp, err)
	}
	other.execute("PAIR_SET fresh 4")
	mine.execute("RESET_DB")
	if resp := other.execute("PAIR_GET fresh"); !strings.HasPrefix(resp, "ERROR,") {
		t.Errorf("after RESET_DB: PAIR_GET fresh = %q", resp)
	}
	if resp := other.execute("PAIR_SET again 5"); !strings.HasPrefix(resp, "SUCCESS") {
		t.Errorf("after RESET_DB: PAIR_SET = %q", resp)
	}
	if resp := mine.execute("PAIR_GET again"); !strings.HasPrefix(resp, "SUCCESS") {
		t.Errorf("after RESET_DB: PAIR_GET = %q", resp)
	}
	// Con l'engine chiuso nessuna connessione riapre un database.
	engine.Close()
	if resp := other.execute("PAIR_SET x 1"); resp != databaseClosedResponse {
		t.Errorf("after Engine.Close: %q", resp)
	}
	if len(engine.databases) != 0 {
		t.Error("a closed engine reopened a database")
	}
}

func TestInterruptedImportIsFinishedOrDropped(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	engine := newTransferEngine(t, dataDir, nil)
	for _, name := range []string{"one", "two"} {
		mustCommand(t, mustDatabase(t, engine, name), "PAIR_SET old_"+name+" 1")
		mustControl(t, engine, "DB_EXPORT", name)
		mustControl(t, engine, "DB_IMPORT", "new_"+name+" file="+name+".cheetah")
	}
	engine.Close()
	// one: il vecchio ha già lasciato il nome. two: non ancora, vale lui.
	// three: import mai arrivato in fondo.
	for from, to := range map[string]string{
		"one":     discardedDatabasePrefix + "one-1",
		"new_one": restoredDatabasePrefix + "one",
		"new_two": restoredDatabasePrefix + "two",
	} {
		if err := os.Rename(filepath.Join(dataDir, from), filepath.Join(dataDir, to)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dataDir, discardedDatabasePrefix+"three-1", "pairs"), 0755); err != nil {
		t.Fatal(err)
	}
	engine = newTransferEngine(t, dataDir, nil)
	engine.waitDiscarded()
	infos, err := engine.ListDatabases()
	if err != nil || len(infos) != 2 || infos[0].Name != "one" || infos[1].Name != "two" {
		t.Fatalf("databases = %+v, %v", infos, err)
	}
	if entries, _ := os.ReadDir(dataDir); len(entries) != 2 {
		t.Errorf("leftovers in data dir: %v", entries)
	}
	for _, name := range []string{"one", "two"} {
		mustCommand(t, mustDatabase(t, engine, name), "PAIR_GET old_"+name)
	}
	for _, name := range []string{restoredDatabasePrefix + "one", discardedDatabasePrefix + "one"} {
		if _, err := engine.GetDatabase(name); err == nil {
			t.Errorf("%s can be opened by name", name)
		}
	}
}

func TestExportStopsWhenTheDatabaseCloses(t *testing.T) {
	root := t.TempDir()
	engine := newTransferEngine(t, filepath.Join(root, "data"), nil)
	db := mustDatabase(t, engine, "busy")
	fillEverything(t, db, 7)
	path := filepath.Join(root, "busy.cheetah")
	reached := make(chan struct{})
	var once sync.Once
	done := make(chan error, 1)
	go func() {
		_, err := db.exportTo(path, func(int, int) {
			once.Do(func() { close(reached) })
			for !db.closing.Load() {
				time.Sleep(time.Millisecond)
			}
		})
		done <- err
	}()
	<-reached
	if _, err := db.exportTo(path+"2", func(int, int) {}); !errors.Is(err, errExportRunning) {
		t.Errorf("second export = %v", err)
	}
	if err := engine.ResetDatabase("busy"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, errDatabaseClosing) {
		t.Errorf("export during RESET_DB = %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(root, "busy.cheetah*")); len(left) != 0 {
		t.Errorf("files left: %v", left)
	}
}

func TestTransferCommandSurface(t *testing.T) {
	root := t.TempDir()
	engine := newTransferEngine(t, filepath.Join(root, "data"), func(cfg *Config) {
		cfg.ExportDir = filepath.Join(root, "elsewhere")
	})
	db := mustDatabase(t, engine, "main")
	mustCommand(t, db, "PAIR_SET a 1")
	mustDatabase(t, engine, "empty")
	mustControl(t, engine, "DB_EXPORT", "main")
	mustControl(t, engine, "DB_EXPORT", "empty file=nothing.bin")
	if _, err := os.Stat(filepath.Join(root, "elsewhere", "nothing.bin")); err != nil {
		t.Error(err)
	}
	mustControl(t, engine, "DB_IMPORT", "empty2 file=nothing.bin")
	mustCommand(t, mustDatabase(t, engine, "empty2"), "PAIR_SET first 1")
	for _, step := range []struct{ command, args, want string }{
		{"DB_EXPORT", "", "ERROR,missing database name"},
		{"DB_EXPORT", "ghost", "ERROR,database_not_found:ghost"},
		{"DB_EXPORT", "main", "ERROR,export_file_exists:main.cheetah"},
		{"DB_EXPORT", "main overwrite=0", "ERROR,export_file_exists:main.cheetah"},
		{"DB_EXPORT", "main overwrite=1", "SUCCESS,database_exported=main,"},
		{"DB_EXPORT", "main overwrite=yes", "ERROR,invalid_overwrite:yes"},
		{"DB_EXPORT", "main file=../out", "ERROR,invalid_export_file:../out"},
		{"DB_EXPORT", "main file=/tmp/out", "ERROR,invalid_export_file:/tmp/out"},
		{"DB_EXPORT", "main file=.hidden", "ERROR,invalid_export_file:.hidden"},
		{"DB_EXPORT", "main file=x.partial", "ERROR,invalid_export_file:x.partial"},
		{"DB_EXPORT", "main file=x pair_bytes=2", "ERROR,db_export_takes_no_settings"},
		{"DB_EXPORT", "../main", "ERROR,"},
		{"DB_IMPORT", "fresh", "ERROR,export_file_not_found:fresh.cheetah"},
		{"DB_IMPORT", "main", "ERROR,database_exists:main"},
		{"DB_IMPORT", "../x file=main.cheetah", "ERROR,"},
		{"DB_IMPORT", "x file=main.cheetah no_such=1", "ERROR,"},
		{"DB_IMPORT", ".imported-x file=main.cheetah", "ERROR,"},
	} {
		if resp := controlCommand(t, engine, step.command, step.args); !strings.HasPrefix(resp, step.want) || strings.Contains(resp, "\n") {
			t.Errorf("%s %s = %q, want %q", step.command, step.args, resp, step.want)
		}
	}
	if entries, _ := os.ReadDir(engine.basePath); len(entries) != 3 {
		t.Errorf("data dir = %v", entries)
	}

	// La forma job: stessi controlli prima, stessi campi alla fine.
	resp := mustCommand(t, db, "JOB submit DB_EXPORT main file=job")
	if !strings.HasPrefix(resp, "SUCCESS,job=db_export_1,") {
		t.Fatalf("JOB submit DB_EXPORT = %q", resp)
	}
	waitForJobState(t, db, "JOB status id=db_export_1")
	if resp := mustCommand(t, db, "JOB fetch id=db_export_1"); !strings.Contains(resp, "database_exported=main,file=job,") {
		t.Errorf("JOB fetch = %q", resp)
	}
	mustCommand(t, db, "JOB submit DB_IMPORT copy file=job")
	waitForJobState(t, db, "JOB status id=db_import_1")
	if resp := mustCommand(t, db, "JOB fetch id=db_import_1"); !strings.Contains(resp, "database_imported=copy,file=job,source=main,pairs=1,") {
		t.Errorf("JOB fetch = %q", resp)
	}
	mustCommand(t, mustDatabase(t, engine, "copy"), "PAIR_GET a")
	assertResponse(t, db, "JOB submit DB_IMPORT main file=job replace=1", "ERROR,job_database_cannot_be_replaced:main")
	assertResponse(t, db, "JOB submit DB_EXPORT ghost", "ERROR,database_not_found:ghost")
	loose := openPackedTestDB(t, filepath.Join(root, "loose"), 1)
	defer loose.Close()
	assertResponse(t, loose, "JOB submit DB_EXPORT main", "ERROR,engine_unavailable")
}
