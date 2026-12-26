package main

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// openFileNodeDB apre (o crea) un database con un file per nodo.
func openFileNodeDB(t *testing.T, dir string, stride int, adaptive bool) *Database {
	t.Helper()
	db, err := NewDatabase("convert_test", dir, nil, DatabaseConfig{
		PairIndexBytes:    stride,
		AdaptivePairIndex: adaptive,
		PairListMaxBytes:  defaultPairListMaxBytes,
	}, 0)
	if err != nil {
		t.Fatalf("NewDatabase(stride=%d): %v", stride, err)
	}
	return db
}

// churnPairs scrive e cancella chiavi a caso tenendo want allineato.
func churnPairs(t *testing.T, db *Database, rng *rand.Rand, want map[string]uint64, steps int) {
	t.Helper()
	for i := 0; i < steps; i++ {
		key := packedKey(rng)
		if _, exists := want[key]; exists && rng.Intn(2) == 0 {
			if deleted, err := db.deletePairValue([]byte(key)); err != nil || !deleted {
				t.Fatalf("deletePairValue(%q) = %v, %v", key, deleted, err)
			}
			delete(want, key)
			continue
		}
		value := uint64(rng.Intn(1<<30) + 1)
		if err := db.setPairValue([]byte(key), value, false); err != nil {
			t.Fatalf("setPairValue(%q): %v", key, err)
		}
		want[key] = value
	}
}

func mustConvert(t *testing.T, db *Database) pairConvertResult {
	t.Helper()
	res, err := db.convertPairNodes(nil)
	if err != nil {
		t.Fatalf("convertPairNodes: %v", err)
	}
	if !res.converted || res.leftover {
		t.Fatalf("convertPairNodes = %+v", res)
	}
	return res
}

// checkConvertedDir verifica che di ciò che c'era prima resti solo il dovuto: i
// file dei nodi DENSE, nessun marcatore, nessuna copia a metà.
func checkConvertedDir(t *testing.T, db *Database) int {
	t.Helper()
	if _, err := os.Stat(filepath.Join(db.pairDir, pairConvertMarkerFile)); !os.IsNotExist(err) {
		t.Fatalf("conversion marker still there: %v", err)
	}
	marker, err := os.ReadFile(pairFormatPath(db.pairDir))
	if err != nil || string(marker[:4]) != PairPackedFormatMagic {
		t.Fatalf("format marker = %q, %v", marker, err)
	}
	if tmp, _ := filepath.Glob(filepath.Join(db.pairDir, "*.tmp")); len(tmp) != 0 {
		t.Fatalf("temporary files left: %v", tmp)
	}
	ids, err := listPairNodeFiles(db.pairDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		header, _, err := db.pairNodes.Load().pack.header(id)
		if err != nil || header.class != pairPackClassDense {
			t.Fatalf("node %x still has a file but is class %d (%v)", id, header.class, err)
		}
	}
	return len(ids)
}

// copyLiveDir copia una cartella mentre il processo ci scrive: quello che un
// kill -9 lascerebbe. Un file sparito fra l'elenco e la copia non è un errore.
func copyLiveDir(from, to string) error {
	return filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0755)
		}
		data, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), data, 0644)
	})
}

// Un database convertito deve contenere esattamente le stesse chiavi, restare
// scrivibile e riaprirsi uguale: con i nodi già aperti e con nessuno aperto, a
// entrambi gli stride, e anche dal profilo sempre DENSE.
func TestPairConvertMatchesModel(t *testing.T) {
	for _, tc := range []struct {
		stride         int
		adaptive, warm bool
	}{{1, true, true}, {1, true, false}, {2, true, true}, {2, true, false}, {2, false, false}} {
		t.Run(fmt.Sprintf("stride%d_adaptive%v_warm%v", tc.stride, tc.adaptive, tc.warm), func(t *testing.T) {
			dir := t.TempDir()
			rng := rand.New(rand.NewSource(int64(tc.stride)))
			want := make(map[string]uint64)
			db := openFileNodeDB(t, dir, tc.stride, tc.adaptive)
			steps := 4000
			if !tc.adaptive {
				steps = 600 // ogni nodo è un array da 700 KB
			}
			churnPairs(t, db, rng, want, steps)
			if !tc.warm {
				db.Close()
				db = openFileNodeDB(t, dir, tc.stride, tc.adaptive)
			}
			res := mustConvert(t, db)
			own := checkConvertedDir(t, db)
			if own != res.ownFile || res.nodes == 0 {
				t.Fatalf("result %+v, %d nodes with a file", res, own)
			}
			if tc.stride == 1 && own != 0 {
				t.Fatalf("a stride-1 node always fits a slot, %d kept a file", own)
			}
			checkPairs(t, db, want)
			churnPairs(t, db, rng, want, steps)
			checkPairs(t, db, want)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// La configurazione dice ancora "un file per nodo": vale il marcatore.
			db = openFileNodeDB(t, dir, tc.stride, tc.adaptive)
			defer db.Close()
			if db.pairNodes.Load().pack == nil {
				t.Fatal("the converted database reopened in the old layout")
			}
			checkPairs(t, db, want)
			churnPairs(t, db, rng, want, steps)
			checkPairs(t, db, want)
			checkConvertedDir(t, db)

			again, err := db.convertPairNodes(nil)
			if err != nil || again.converted {
				t.Fatalf("second conversion = %+v, %v; want a no-op", again, err)
			}
		})
	}
}

// Una lista in un file proprio arriva a 292 record, lo slot più grande ne tiene
// 291: i nodi a cavallo del limite devono passare tutti, da una parte o
// dall'altra. E un array svuotato torna a stare in uno slot.
func TestPairConvertHandlesNodesAroundTheSlotLimit(t *testing.T) {
	db := openFileNodeDB(t, t.TempDir(), 2, true)
	defer db.Close()
	largest := pairPackBodyCapacity(pairPackClassLarge) / (branchKeyWidth(db.branchCodec.branchCount) + PairEntrySize)
	want := make(map[string]uint64)
	// La prima chiave viene dall'altra metà: due consecutive avrebbero in comune
	// un prefisso dispari, e il nodo si spezzerebbe in rami da un byte. Per lo
	// stesso motivo i gruppi si distinguono già dal primo byte.
	fill := func(prefix string, size int) []string {
		keys := make([]string, 0, size)
		for i := -1; i < size-1; i++ {
			at := (i + size) % size
			key := prefix + string([]byte{byte(at>>8) + 1, byte(at)})
			want[key] = uint64(size*1000 + at + 1)
			mustSetPair(t, db, key, want[key])
			keys = append(keys, key)
		}
		return keys
	}
	for size := largest - 1; size <= largest+3; size++ {
		fill(strings.Repeat(string(rune('A'+size-largest+1)), 2), size)
	}
	for _, key := range fill("thin", 400)[10:] {
		if ok, err := db.deletePairValue([]byte(key)); err != nil || !ok {
			t.Fatalf("delete %q: %v %v", key, ok, err)
		}
		delete(want, key)
	}
	res := mustConvert(t, db)
	if res.ownFile != 3 { // 292, 293 e 294 record
		t.Fatalf("%d nodes kept a file, want 3: %+v", res.ownFile, res)
	}
	checkConvertedDir(t, db)
	checkPairs(t, db, want)
}

// Letture e scritture continuano durante la conversione: nessuna chiave stabile
// sparisce mai, e ciò che si scrive o cancella nel mezzo è quello che resta.
func TestPairConvertKeepsUpWithConcurrentWrites(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		dir := t.TempDir()
		db := openFileNodeDB(t, dir, stride, true)
		db.pairNodes.Load().views.limit = 32 << 10 // le viste si rileggono spesso
		stable := make(map[string]uint64)
		for i := 0; i < 1500; i++ {
			key := fmt.Sprintf("stable:%03x:%d", i%700, i)
			stable[key] = uint64(i + 1)
			mustSetPair(t, db, key, uint64(i+1))
		}
		keys := make([]string, 0, len(stable))
		for key := range stable {
			keys = append(keys, key)
		}

		var stop atomic.Bool
		var wg sync.WaitGroup
		fail := func(format string, args ...any) {
			if !stop.Swap(true) {
				t.Errorf(format, args...)
			}
		}
		for r := 0; r < 3; r++ {
			wg.Add(1)
			go func(rng *rand.Rand) {
				defer wg.Done()
				for !stop.Load() {
					key := keys[rng.Intn(len(keys))]
					if got, err := db.getPairValue([]byte(key)); err != nil || got != stable[key] {
						fail("getPairValue(%q) = %d, %v; want %d", key, got, err, stable[key])
					}
					prefix := key[:len("stable:")+2]
					page, _, err := db.PairScanWithOptions([]byte(prefix), 1000, nil, true)
					expected := 0
					for _, candidate := range keys {
						if strings.HasPrefix(candidate, prefix) {
							expected++
						}
					}
					if err != nil || len(page) != expected {
						fail("scan %q = %d keys, %v; want %d", prefix, len(page), err, expected)
					}
				}
			}(rand.New(rand.NewSource(int64(r))))
		}
		churned := make(map[string]uint64)
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(77))
			for !stop.Load() {
				key := packedKey(rng)
				if _, exists := churned[key]; exists && rng.Intn(2) == 0 {
					if ok, err := db.deletePairValue([]byte(key)); err != nil || !ok {
						fail("deletePairValue(%q) = %v, %v", key, ok, err)
					}
					delete(churned, key)
					continue
				}
				value := uint64(rng.Intn(1<<30) + 1)
				if err := db.setPairValue([]byte(key), value, false); err != nil {
					fail("setPairValue(%q): %v", key, err)
				}
				churned[key] = value
			}
		}()
		time.Sleep(50 * time.Millisecond)
		res, err := db.convertPairNodes(nil)
		time.Sleep(50 * time.Millisecond)
		stop.Store(true)
		wg.Wait()
		if err != nil || !res.converted || res.leftover {
			t.Fatalf("convertPairNodes = %+v, %v", res, err)
		}
		if t.Failed() {
			return
		}
		for key, value := range stable {
			churned[key] = value
		}
		checkPairs(t, db, churned)
		checkConvertedDir(t, db)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = openFileNodeDB(t, dir, stride, true)
		defer db.Close()
		checkPairs(t, db, churned)
	})
}

// Un arresto in qualsiasi punto lascia un database intero: prima del commit è
// ancora quello vecchio, dopo è quello nuovo con dei file da cancellare, e la
// riapertura finisce il lavoro.
func TestPairConvertSurvivesInterruption(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		dir := t.TempDir()
		rng := rand.New(rand.NewSource(5))
		want := make(map[string]uint64)
		db := openFileNodeDB(t, dir, stride, true)
		churnPairs(t, db, rng, want, 5000)
		db.Close()
		db = openFileNodeDB(t, dir, stride, true)
		defer db.Close()

		before, after := filepath.Join(t.TempDir(), "before"), filepath.Join(t.TempDir(), "after")
		nodes, err := listPairNodeFiles(db.pairDir)
		if err != nil {
			t.Fatal(err)
		}
		var copyBefore, copyAfter sync.Once
		var beforeErr, afterErr error
		if _, err := db.convertPairNodes(func(done, total int) {
			if done <= len(nodes) {
				copyBefore.Do(func() { beforeErr = copyLiveDir(dir, before) })
			} else {
				copyAfter.Do(func() { afterErr = copyLiveDir(dir, after) })
			}
		}); err != nil {
			t.Fatal(err)
		}
		if beforeErr != nil || afterErr != nil {
			t.Fatal(beforeErr, afterErr)
		}
		checkPairs(t, db, want)

		for _, tc := range []struct {
			name, dir string
			packed    bool
		}{{"before commit", before, false}, {"after commit", after, true}} {
			if _, err := os.Stat(filepath.Join(tc.dir, "pairs", pairConvertMarkerFile)); err != nil {
				t.Fatalf("%s: the copy was not taken mid-conversion: %v", tc.name, err)
			}
			recovered := openFileNodeDB(t, tc.dir, stride, true)
			if got := recovered.pairNodes.Load().pack != nil; got != tc.packed {
				t.Fatalf("%s: packed = %v", tc.name, got)
			}
			checkPairs(t, recovered, want)
			if tc.packed {
				recovered.convertMu.Lock() // attende la pulizia in background
				recovered.convertMu.Unlock()
			} else {
				if packs, _ := filepath.Glob(filepath.Join(tc.dir, "pairs", "pack*")); len(packs) != 0 {
					t.Fatalf("%s: partial copy left behind: %v", tc.name, packs)
				}
				mustConvert(t, recovered)
			}
			checkConvertedDir(t, recovered)
			checkPairs(t, recovered, want)
			mine := make(map[string]uint64, len(want))
			for key, value := range want {
				mine[key] = value
			}
			churnPairs(t, recovered, rng, mine, 1500)
			checkPairs(t, recovered, mine)
			recovered.Close()
		}
	})
}

// Chiudere il database — è ciò che fa RESET_DB — ferma la conversione e aspetta
// che abbia smesso di scrivere: dopo, la cartella può essere di un altro.
func TestPairConvertStopsWhenTheDatabaseCloses(t *testing.T) {
	dir := t.TempDir()
	db := openFileNodeDB(t, dir, 2, true)
	want := make(map[string]uint64)
	churnPairs(t, db, rand.New(rand.NewSource(3)), want, 5000)
	closed := make(chan error, 1)
	var once sync.Once
	_, err := db.convertPairNodes(func(int, int) {
		once.Do(func() {
			go func() { closed <- db.Close() }()
			for !db.closing.Load() {
				time.Sleep(time.Millisecond)
			}
		})
	})
	if !errors.Is(err, errDatabaseClosing) {
		t.Fatalf("convertPairNodes = %v, want %v", err, errDatabaseClosing)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"pack*", pairConvertMarkerFile, "*.tmp"} {
		if left, _ := filepath.Glob(filepath.Join(dir, "pairs", pattern)); len(left) != 0 {
			t.Fatalf("left behind: %v", left)
		}
	}
	db = openFileNodeDB(t, dir, 2, true)
	defer db.Close()
	if db.pairNodes.Load().pack != nil {
		t.Fatal("a stopped conversion must leave the old layout")
	}
	checkPairs(t, db, want)
}

// Un nodo illeggibile ferma la conversione prima del commit: meglio nessuna
// conversione che una che perde chiavi in silenzio.
func TestPairConvertRefusesACorruptNode(t *testing.T) {
	dir := t.TempDir()
	db := openFileNodeDB(t, dir, 2, true)
	want := make(map[string]uint64)
	churnPairs(t, db, rand.New(rand.NewSource(4)), want, 2000)
	db.Close()

	// Un nodo in più, che nessuna chiave raggiunge, con i rami in disordine.
	bad := make([]byte, PairHeaderSize+2*14)
	copy(bad, PairFileMagic)
	bad[4], bad[5], bad[6], bad[11] = PairFormatVersion, PairModeList, 3, 2
	bad[PairHeaderSize+2], bad[PairHeaderSize+3] = 9, FlagIsTerminal
	bad[PairHeaderSize+16], bad[PairHeaderSize+17] = 4, FlagIsTerminal
	path := filepath.Join(dir, "pairs", "fffff.table")
	if err := os.WriteFile(path, bad, 0644); err != nil {
		t.Fatal(err)
	}
	db = openFileNodeDB(t, dir, 2, true)
	defer db.Close()
	if resp := mustCommandLine(t, db, "PAIR_PACK"); !strings.HasPrefix(resp, "ERROR,pair_pack_failed:pair_node_fffff:corrupt_pair_node") {
		t.Fatalf("PAIR_PACK = %q", resp)
	}
	if db.pairNodes.Load().pack != nil {
		t.Fatal("the failed conversion switched layout")
	}
	checkPairs(t, db, want)
	churnPairs(t, db, rand.New(rand.NewSource(8)), want, 500)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	mustConvert(t, db)
	checkPairs(t, db, want)
}

func mustCommandLine(t *testing.T, db *Database, line string) string {
	t.Helper()
	resp, err := db.ExecuteCommand(line)
	if err != nil {
		t.Fatalf("%s: %v", line, err)
	}
	return resp
}

func TestPairPackCommand(t *testing.T) {
	db := openFileNodeDB(t, t.TempDir(), 2, true)
	defer db.Close()
	for i := 0; i < 200; i++ {
		mustInsertPair(t, db, fmt.Sprintf("ctx:%d:%d", i%20, i))
	}
	if resp := mustCommandLine(t, db, "PAIR_PACK now"); resp != "ERROR,pair_pack_takes_no_arguments" {
		t.Fatalf("PAIR_PACK now = %q", resp)
	}
	db.convertMu.Lock()
	if resp := mustCommandLine(t, db, "PAIR_PACK"); resp != "ERROR,conversion_running" {
		t.Fatalf("concurrent PAIR_PACK = %q", resp)
	}
	db.convertMu.Unlock()

	if resp := mustCommandLine(t, db, "JOB submit PAIR_PACK"); !strings.HasPrefix(resp, "SUCCESS,job=pair_pack_1") {
		t.Fatalf("submit = %q", resp)
	}
	if resp := waitForJobState(t, db, "JOB status id=pair_pack_1"); !strings.Contains(resp, "state=completed") || !strings.Contains(resp, "progress=100.00") {
		t.Fatalf("status = %q", resp)
	}
	resp := mustCommandLine(t, db, "JOB fetch id=pair_pack_1")
	if !strings.Contains(resp, "converted=1") || !strings.Contains(resp, "cleanup_pending=0") {
		t.Fatalf("fetch = %q", resp)
	}
	checkConvertedDir(t, db)
	if resp := mustCommandLine(t, db, "PAIR_SCAN ctx: 500"); !strings.Contains(resp, "count=200") {
		t.Fatalf("scan after conversion = %.120q", resp)
	}
	if resp := mustCommandLine(t, db, "PAIR_PACK"); !strings.HasPrefix(resp, "SUCCESS,converted=0,nodes=0") {
		t.Fatalf("repeated PAIR_PACK = %q", resp)
	}
}

// Un flush rimasto in coda per un file ritirato non deve farlo ricomparire.
func TestDiscardedFileIsNeverRecreated(t *testing.T) {
	manager := NewFileManager(0, nil)
	defer manager.Close()
	path := filepath.Join(t.TempDir(), "node.table")
	file, err := NewManagedFile(manager, path, ManagedFileOptions{CacheEnabled: true, FlushInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte("stale"), 0); err != nil {
		t.Fatal(err)
	}
	file.discard()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the discarded file came back: %v", err)
	}
	if _, err := file.WriteAt([]byte("late"), 0); !errors.Is(err, errFileDiscarded) {
		t.Fatalf("write after discard = %v", err)
	}
}
