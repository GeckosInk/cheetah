package main

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func openPackedTestDB(t *testing.T, dir string, stride int) *Database {
	t.Helper()
	db, err := NewDatabase("packed_test", dir, nil, DatabaseConfig{
		PairIndexBytes:    stride,
		AdaptivePairIndex: true,
		PackedPairNodes:   true,
		PairListMaxBytes:  defaultPairListMaxBytes,
	}, 0)
	if err != nil {
		t.Fatalf("NewDatabase(stride=%d): %v", stride, err)
	}
	return db
}

func forBothStrides(t *testing.T, fn func(t *testing.T, stride int)) {
	for _, stride := range []int{1, 2} {
		t.Run(fmt.Sprintf("stride%d", stride), func(t *testing.T) { fn(t, stride) })
	}
}

func checkPairs(t *testing.T, db *Database, want map[string]uint64) {
	t.Helper()
	keys := make([]string, 0, len(want))
	for key, value := range want {
		keys = append(keys, key)
		if got, err := db.getPairValue([]byte(key)); err != nil || got != value {
			t.Fatalf("getPairValue(%q) = %d, %v; want %d", key, got, err, value)
		}
	}
	sort.Strings(keys)
	var got []string
	var cursor []byte
	for {
		page, next, err := db.PairScanWithOptions(nil, 97, cursor, true)
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		for _, item := range page {
			got = append(got, string(item.Value))
		}
		if len(next) == 0 {
			break
		}
		cursor = next
	}
	if len(got) != len(keys) {
		t.Fatalf("scan returned %d keys, want %d", len(got), len(keys))
	}
	for i := range keys {
		if got[i] != keys[i] {
			t.Fatalf("scan[%d] = %q, want %q", i, got[i], keys[i])
		}
	}
}

// packedKey mescola prefissi condivisi, chiavi corte e byte qualsiasi, così i
// nodi passano per tutte le classi di slot e, a stride 2, anche per DENSE.
func packedKey(rng *rand.Rand) string {
	switch rng.Intn(4) {
	case 0:
		return fmt.Sprintf("ctx:%04x", rng.Intn(1<<16))
	case 1:
		return fmt.Sprintf("n:%d/%d", rng.Intn(40), rng.Intn(40))
	case 2:
		return "ww" + string([]byte{byte(rng.Intn(256)), byte(rng.Intn(256))})
	default:
		return strings.Repeat("a", 1+rng.Intn(12))
	}
}

// Il contenitore condiviso deve comportarsi come una mappa ordinata, anche
// attraverso cancellazioni, riaperture e una cache che non tiene quasi niente.
func TestPackedNodesMatchModelAcrossReopen(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		dir := t.TempDir()
		rng := rand.New(rand.NewSource(int64(stride)))
		want := make(map[string]uint64)
		for round := 0; round < 3; round++ {
			db := openPackedTestDB(t, dir, stride)
			db.pairNodes.Load().views.limit = 16 << 10
			for i := 0; i < 2500; i++ {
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
			checkPairs(t, db, want)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
		db := openPackedTestDB(t, dir, stride)
		defer db.Close()
		checkPairs(t, db, want)

		files, err := filepath.Glob(filepath.Join(dir, "pairs", "*.table"))
		if err != nil {
			t.Fatal(err)
		}
		if stride == 1 && len(files) != 0 {
			t.Fatalf("a stride-1 node always fits a slot, found node files %v", files)
		}
		if stride == 2 && (len(files) == 0 || len(files) > 8) {
			t.Fatalf("expected only the widest nodes to own a file, found %d", len(files))
		}
	})
}

// Ogni nodo passa da slot a slot crescendo: a ogni passo ciò che è su disco
// deve bastare a rileggerlo, e nessuno slot deve attraversare due settori.
func TestPackedNodeGrowsThroughSlotClasses(t *testing.T) {
	for class, size := range pairPackSlotSize {
		if int64(defaultSectorSize)%size != 0 {
			t.Fatalf("class %d slots of %d bytes straddle sectors", class, size)
		}
	}
	db := openPackedTestDB(t, t.TempDir(), 2)
	defer db.Close()
	table, err := db.getPairTable(4242)
	if err != nil {
		t.Fatal(err)
	}
	classes := make(map[uint8]bool)
	const total = 400
	for i := 0; i < total; i++ {
		entry := make([]byte, PairEntrySize)
		setEntryTerminal(entry, uint64(i+1), false)
		if err := table.WriteEntry(uint32((i*7919)%65792), entry); err != nil {
			t.Fatalf("WriteEntry %d: %v", i, err)
		}
		if table.mode == PairModeDense {
			classes[pairPackClassDense] = true
		} else {
			classes[table.class] = true
		}
		if i%37 != 0 && i != total-1 {
			continue
		}
		// Rilettura da file, come dopo uno sfratto.
		table.dropView()
		table.loaded = false
		indices, err := table.PopulatedBranchIndices()
		if err != nil || len(indices) != i+1 {
			t.Fatalf("after %d writes the node holds %d entries (%v)", i+1, len(indices), err)
		}
	}
	if len(classes) != 4 {
		t.Fatalf("the node skipped a container: %v", classes)
	}
	if free := len(db.pairNodes.Load().pack.free[pairPackClassMedium]); free != 1 {
		t.Fatalf("the outgrown medium slot must be free again, got %d", free)
	}
}

// Un nodo il cui slot di crescita appartiene a un altro si legge vuoto: non
// deve mai prestare le chiavi altrui.
func TestPackedNodeRejectsForeignSlot(t *testing.T) {
	manager := NewFileManager(1, nil)
	defer manager.Close()
	store, err := openPairPackStore(manager, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte{1}, 40*(1+PairEntrySize))
	class, slot, err := store.store(7, pairPackClassPrimary, 0, 1, body)
	if err != nil || class != pairPackClassMedium {
		t.Fatalf("store: class=%d err=%v", class, err)
	}
	if _, got, err := store.load(7); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("load(7): %d bytes, %v", len(got), err)
	}
	var redirect [pairPackHeaderSize]byte
	pairPackSlotHeader{class: class, keyWidth: 1, owner: 8, slot: slot}.encodeInto(redirect[:])
	if err := store.writeSlot(pairPackClassPrimary, 8, redirect[:]); err != nil {
		t.Fatal(err)
	}
	if _, got, err := store.load(8); err != nil || len(got) != 0 {
		t.Fatalf("node 8 borrowed %d bytes from node 7 (%v)", len(got), err)
	}
}

// Gli ID liberati tornano in uso solo dopo una chiusura pulita, e la lista
// sparisce appena letta: un crash può perdere spazio, mai riassegnare due volte.
func TestPackedNodeIDsAreReusedOnlyAfterCleanClose(t *testing.T) {
	dir := t.TempDir()
	db := openPackedTestDB(t, dir, 1)
	fill := func(db *Database, prefix string) {
		for i := 0; i < 300; i++ {
			mustSetPair(t, db, fmt.Sprintf("%s:%d:%d", prefix, i%17, i), uint64(i+1))
		}
	}
	fill(db, "old")
	if _, err := db.PairPurgeWithOptions([]byte("old:"), 0, false); err != nil {
		t.Fatal(err)
	}
	retired := len(db.pairNodes.Load().pack.retired)
	if retired == 0 || len(db.pairNodes.Load().pack.reusable) != 0 {
		t.Fatalf("retired=%d reusable=%d: ids must wait for the next open", retired, len(db.pairNodes.Load().pack.reusable))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openPackedTestDB(t, dir, 1)
	defer db.Close()
	if got := len(db.pairNodes.Load().pack.reusable); got != retired {
		t.Fatalf("reopened with %d reusable ids, want %d", got, retired)
	}
	if _, err := os.Stat(filepath.Join(dir, "pairs", pairPackFreeFile)); !os.IsNotExist(err) {
		t.Fatalf("the free list must not outlive the open that consumed it: %v", err)
	}
	next := db.nextPairTableID.Load()
	fill(db, "new")
	if grew := int(db.nextPairTableID.Load() - next); grew >= retired {
		t.Fatalf("allocated %d fresh ids with %d available", grew, retired)
	}
	for i := 0; i < 300; i++ {
		if got := mustGetPair(t, db, fmt.Sprintf("new:%d:%d", i%17, i)); got != uint64(i+1) {
			t.Fatalf("new key %d = %d", i, got)
		}
	}
}

// Una copia della cartella presa dopo un checkpoint, senza Close, è lo stato
// che un crash lascia su disco: deve riaprirsi con tutto ciò che era confermato.
func TestPackedDatabaseOpensAfterCrash(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		dir, crashed := t.TempDir(), filepath.Join(t.TempDir(), "copy")
		db := openPackedTestDB(t, dir, stride)
		defer db.Close()
		want := make(map[string]uint64)
		rng := rand.New(rand.NewSource(9))
		for i := 0; i < 3000; i++ {
			key := packedKey(rng)
			want[key] = uint64(i + 1)
			mustSetPair(t, db, key, uint64(i+1))
		}
		if resp, err := db.ExecuteCommand("FILE_CHECKPOINT"); err != nil || !strings.HasPrefix(resp, "SUCCESS") {
			t.Fatalf("FILE_CHECKPOINT = %q, %v", resp, err)
		}
		if err := os.CopyFS(crashed, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		recovered := openPackedTestDB(t, crashed, stride)
		defer recovered.Close()
		checkPairs(t, recovered, want)
		// Gli ID e gli slot prenotati prima del crash non vengono ridati.
		for i := 0; i < 500; i++ {
			key := fmt.Sprintf("after:%d", i)
			want[key] = uint64(i + 1)
			mustSetPair(t, recovered, key, uint64(i+1))
		}
		checkPairs(t, recovered, want)
	})
}

// Il contenitore si fissa alla creazione: un database a file resta a file con
// il default nuovo, uno condiviso resta condiviso anche a opzione spenta.
func TestPackedFormatIsPinnedAtCreation(t *testing.T) {
	for _, packed := range []bool{false, true} {
		dir := t.TempDir()
		cfg := DatabaseConfig{PairIndexBytes: 2, AdaptivePairIndex: true, PackedPairNodes: packed}
		open := func() *Database {
			db, err := NewDatabase("pinned", dir, nil, cfg, 0)
			if err != nil {
				t.Fatal(err)
			}
			return db
		}
		db := open()
		mustSetPair(t, db, "alpha", 1)
		mustSetPair(t, db, "alto", 2)
		db.Close()

		cfg.PackedPairNodes = !packed
		db = open()
		if got := db.pairNodes.Load().pack != nil; got != packed {
			t.Fatalf("created packed=%v, reopened packed=%v", packed, got)
		}
		if mustGetPair(t, db, "alpha") != 1 || mustGetPair(t, db, "alto") != 2 {
			t.Fatal("keys changed across the reopen")
		}
		db.Close()

		marker, err := os.ReadFile(filepath.Join(dir, "pairs", pairFormatFileName))
		if err != nil {
			t.Fatal(err)
		}
		want := PairFormatFileMagic
		if packed {
			want = PairPackedFormatMagic
		}
		if string(marker[:4]) != want {
			t.Fatalf("packed=%v wrote marker %q", packed, marker[:4])
		}
	}
}

func TestPairFormatRefusesUnknownVersion(t *testing.T) {
	dir := t.TempDir()
	openPackedTestDB(t, dir, 1).Close()
	path := filepath.Join(dir, "pairs", pairFormatFileName)
	marker, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	marker[4]++
	if err := os.WriteFile(path, marker, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewDatabase("future", dir, nil, DatabaseConfig{PairIndexBytes: 1}, 0); err == nil || !strings.Contains(err.Error(), "unsupported_pair_format_version") {
		t.Fatalf("a newer marker must be refused, got %v", err)
	}
}

// Letture e scansioni senza lock mentre altri inseriscono e cancellano intorno
// alle stesse chiavi, con una cache così piccola da sfrattare di continuo. Le
// chiavi stabili non devono mai mancare. Da eseguire con -race.
func TestPackedReadsStayConsistentDuringChurn(t *testing.T) {
	forBothStrides(t, func(t *testing.T, stride int) {
		db := openPackedTestDB(t, t.TempDir(), stride)
		defer db.Close()
		db.pairNodes.Load().views.limit = 8 << 10
		stable := make([]string, 200)
		for i := range stable {
			stable[i] = fmt.Sprintf("s:%03d:stable", i)
			mustSetPair(t, db, stable[i], uint64(i+1))
		}
		var stop atomic.Bool
		var readers, writers sync.WaitGroup
		for w := 0; w < 2; w++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				rng := rand.New(rand.NewSource(int64(w)))
				for i := 0; i < 1500; i++ {
					key := []byte(fmt.Sprintf("s:%03d:%d%d", rng.Intn(200), w, rng.Intn(4)))
					var err error
					if rng.Intn(2) == 0 {
						err = db.setPairValue(key, 9999, false)
					} else {
						_, err = db.deletePairValue(key)
						if errors.Is(err, errPairNotFound) {
							err = nil
						}
					}
					if err != nil {
						t.Errorf("churn %q: %v", key, err)
						return
					}
				}
			}()
		}
		for r := 0; r < 3; r++ {
			readers.Add(1)
			go func() {
				defer readers.Done()
				rng := rand.New(rand.NewSource(int64(100 + r)))
				for !stop.Load() {
					i := rng.Intn(len(stable))
					if got, err := db.getPairValue([]byte(stable[i])); err != nil || got != uint64(i+1) {
						t.Errorf("stable key %q = %d, %v", stable[i], got, err)
						return
					}
					if r > 0 {
						continue
					}
					results, _, err := db.PairScanWithOptions([]byte(stable[i][:6]), 64, nil, false)
					if err != nil {
						t.Errorf("scan: %v", err)
						return
					}
					seen := false
					for _, item := range results {
						seen = seen || string(item.Value) == stable[i]
					}
					if !seen {
						t.Errorf("scan of %q lost its stable key", stable[i][:6])
						return
					}
				}
			}()
		}
		writers.Wait()
		stop.Store(true)
		readers.Wait()
	})
}

// Il tetto della cache dei nodi è in byte e si rispetta senza cambiare risposta.
func TestPairNodeViewsStayWithinBudget(t *testing.T) {
	db := openPackedTestDB(t, t.TempDir(), 1)
	defer db.Close()
	const limit = 64 << 10
	db.pairNodes.Load().views.limit = limit
	for i := 0; i < 4000; i++ {
		mustSetPair(t, db, fmt.Sprintf("%05d", i*7), uint64(i+1))
	}
	for i := 0; i < 4000; i++ {
		if got := mustGetPair(t, db, fmt.Sprintf("%05d", i*7)); got != uint64(i+1) {
			t.Fatalf("key %d = %d", i, got)
		}
	}
	if total := db.pairNodes.Load().views.total.Load(); total > 2*limit || total < 0 {
		t.Fatalf("views hold %d bytes with a limit of %d", total, limit)
	}
}
