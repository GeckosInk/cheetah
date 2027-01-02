package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
)

func testPayloadCacheKey(id uint16) payloadCacheKey {
	return payloadCacheKey{size: 4, tableID: 1, entryID: id}
}

func TestPayloadCacheResizeDisableAndReenable(t *testing.T) {
	cache := newPayloadCache(2, 16)
	original := []byte("one")
	cache.Add(testPayloadCacheKey(1), original)
	original[0] = 'X'

	got, ok := cache.Get(testPayloadCacheKey(1))
	if !ok || string(got) != "one" {
		t.Fatalf("cached clone = %q, %v", got, ok)
	}
	got[0] = 'Y'
	gotAgain, _ := cache.Get(testPayloadCacheKey(1))
	if string(gotAgain) != "one" {
		t.Fatalf("caller mutated cached payload: %q", gotAgain)
	}

	cache.Add(testPayloadCacheKey(2), []byte("two"))
	cache.Resize(1, 16)
	if stats := cache.Stats(); stats.Entries != 1 || stats.MaxEntries != 1 || stats.Evictions != 1 {
		t.Fatalf("entry resize stats = %+v", stats)
	}

	cache.Resize(0, 16)
	if cache.Enabled() {
		t.Fatal("zero entry budget did not disable the cache")
	}
	if stats := cache.Stats(); stats.Entries != 0 {
		t.Fatalf("disabled cache retained entries: %+v", stats)
	}
	cache.Add(testPayloadCacheKey(3), []byte("ignored"))
	if _, ok := cache.Get(testPayloadCacheKey(3)); ok {
		t.Fatal("disabled cache accepted a value")
	}

	cache.Resize(2, 16)
	if !cache.Enabled() {
		t.Fatal("positive budgets did not re-enable the cache")
	}
	cache.Add(testPayloadCacheKey(4), []byte("back"))
	if got, ok := cache.Get(testPayloadCacheKey(4)); !ok || string(got) != "back" {
		t.Fatalf("re-enabled cache = %q, %v", got, ok)
	}
}

func TestPayloadCacheResizeIsSafeDuringAccess(t *testing.T) {
	cache := newPayloadCache(32, 1024)
	var workers sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			for i := 0; i < 500; i++ {
				key := testPayloadCacheKey(uint16((worker*500+i)%64 + 1))
				cache.Add(key, []byte("data"))
				cache.Get(key)
				if i%25 == 0 {
					cache.Resize(16+(i/25)%16, int64(256+(i%4)*128))
				}
			}
		}(worker)
	}
	workers.Wait()
	stats := cache.Stats()
	if stats.Entries > stats.MaxEntries || stats.Bytes > stats.MaxBytes {
		t.Fatalf("cache escaped resized bounds: %+v", stats)
	}
}

// I due tetti della cache sono indipendenti, e con payload piccoli — i record di
// grafo, i più piccoli che questo motore scriva — quello sulle voci vince sempre
// e il budget in byte resta inutilizzato.
func TestPayloadCacheEntryBudgetFollowsTheByteBudget(t *testing.T) {
	// Default su entrambi: il tetto si deriva dai byte, o 64 MB terrebbero
	// 16 384 voci da ~120 byte, cioè 2 MB.
	derived := payloadCacheEntryBudget(defaultPayloadCacheEntries, defaultPayloadCacheBytes)
	if derived <= defaultPayloadCacheEntries {
		t.Fatalf("the entry cap still binds before the byte budget: %d", derived)
	}
	if int64(derived)*payloadCacheSmallEntryBytes > defaultPayloadCacheBytes {
		t.Fatalf("the derived cap promises more bytes than the budget: %d", derived)
	}

	// Un numero scelto dal chiamante resta quello che ha chiesto.
	if got := payloadCacheEntryBudget(1024, defaultPayloadCacheBytes); got != 1024 {
		t.Fatalf("an explicit entry cap was overridden: %d", got)
	}
	// Un budget in byte piccolo non deve *alzare* il default.
	if got := payloadCacheEntryBudget(defaultPayloadCacheEntries, 1024); got != defaultPayloadCacheEntries {
		t.Fatalf("a small byte budget lowered the entry cap: %d", got)
	}
	if got := payloadCacheEntryBudget(defaultPayloadCacheEntries, 0); got != defaultPayloadCacheEntries {
		t.Fatalf("a disabled byte budget changed the entry cap: %d", got)
	}

	// E la cache costruita dal config lo applica davvero.
	cfg := defaultConfig().DatabaseDefaults
	cache := newPayloadCacheFromConfig(cfg)
	if cache.layout.Load().maxEntries != derived {
		t.Fatalf("newPayloadCacheFromConfig ignored the derived cap: %d vs %d", cache.layout.Load().maxEntries, derived)
	}
}

// Sopra la soglia la cache è divisa in shard: i tetti devono restare quelli
// configurati (somma esatta delle quote), l'invalidazione deve trovare la
// voce nel suo shard, e un Resize che attraversa la soglia deve conservare i
// contatori cumulativi.
func TestPayloadCacheShardedLayoutKeepsTotalsAndCounters(t *testing.T) {
	const entries = payloadCacheShardThreshold * 2
	cache := newPayloadCache(entries, 1<<30)
	if got := len(cache.layout.Load().shards); got != payloadCacheShardCount {
		t.Fatalf("expected %d shards, got %d", payloadCacheShardCount, got)
	}
	sum := 0
	for _, shard := range cache.layout.Load().shards {
		sum += shard.maxEntries
	}
	if sum != entries {
		t.Fatalf("shard shares sum to %d, want %d", sum, entries)
	}
	key := func(i int) payloadCacheKey {
		return payloadCacheKey{size: uint32(4 + i%7), tableID: uint32(i / 65536), entryID: uint16(i)}
	}
	for i := 0; i < entries*2; i++ {
		cache.Add(key(i), []byte("data"))
	}
	stats := cache.Stats()
	if stats.Entries > entries || stats.MaxEntries != entries || stats.Evictions == 0 {
		t.Fatalf("sharded cache escaped its ceiling: %+v", stats)
	}
	last := key(entries*2 - 1)
	if _, ok := cache.Get(last); !ok {
		t.Fatal("most recent entry missing")
	}
	cache.Invalidate(last)
	if _, ok := cache.Get(last); ok {
		t.Fatal("invalidated entry still served")
	}
	before := cache.Stats()
	cache.Resize(100, 1<<30)
	if got := len(cache.layout.Load().shards); got != 1 {
		t.Fatalf("small cache kept %d shards", got)
	}
	after := cache.Stats()
	if after.Hits != before.Hits || after.Misses != before.Misses || after.Evictions < before.Evictions {
		t.Fatalf("resize lost cumulative counters: before %+v after %+v", before, after)
	}
	if after.Entries != 0 || after.MaxEntries != 100 {
		t.Fatalf("relayout kept stale entries or limits: %+v", after)
	}
}

// La cache delle righe di main_keys è write-through: una lettura dopo una
// sovrascrittura deve vedere il valore nuovo, e il file deve averlo già.
func TestMainKeyRowCacheIsWriteThrough(t *testing.T) {
	manager := NewFileManager(0, nil)
	defer manager.Close()
	table, err := NewMainKeysTable(manager, t.TempDir()+"/main_keys.table")
	if err != nil {
		t.Fatalf("NewMainKeysTable: %v", err)
	}
	defer table.Close()
	entry := func(b byte) []byte {
		e := make([]byte, MainKeysEntrySize)
		for i := range e {
			e[i] = b
		}
		return e
	}
	// Due pagine che cadono nella stessa casella si sfrattano a vicenda: la
	// lettura deve comunque restare corretta.
	collider := uint64(1 + mainKeyPages*mainKeyPageRows)
	keys := []uint64{1, 2, 3, collider}
	for i, key := range keys {
		if err := table.WriteEntry(key, entry(byte(i+1))); err != nil {
			t.Fatalf("WriteEntry(%d): %v", key, err)
		}
	}
	for round := 0; round < 4; round++ {
		for i, key := range keys {
			got, err := table.ReadEntry(key)
			if err != nil || got[0] != byte(i+1) {
				t.Fatalf("round %d key %d: got %v err %v", round, key, got, err)
			}
			got[0] = 0xFF // il chiamante può mutare la sua copia
		}
	}
	if err := table.WriteEntry(2, entry(9)); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if got, _ := table.ReadEntry(2); got[0] != 9 {
		t.Fatalf("cached row is stale after overwrite: %v", got)
	}
	raw := make([]byte, MainKeysEntrySize)
	if _, err := table.file.ReadAt(raw, 2*MainKeysEntrySize); err != nil || raw[0] != 9 {
		t.Fatalf("write did not reach the file: %v %v", raw, err)
	}
}

// Una pagina si riempie mentre altre sue righe vengono scritte: ogni lettura
// successiva a una scrittura confermata deve vederla, anche quando la pagina è
// stata letta dal file prima e pubblicata dopo.
func TestMainKeyPagesStayCurrentWhileFilling(t *testing.T) {
	manager := NewFileManager(0, nil)
	defer manager.Close()
	// Una casella sola: due pagine se la contendono di continuo.
	table, err := newMainKeysTableWithCache(manager, t.TempDir()+"/main_keys.table", 1)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer table.Close()
	const writers, rounds = 8, 400
	var wg sync.WaitGroup
	failures := make(chan string, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 1; r <= rounds; r++ {
				// Righe proprie, su due pagine, anche oltre la fine del file.
				key := uint64(w + (r%40)*writers)
				if r%2 == 0 {
					key += mainKeyPageRows
				}
				entry := make([]byte, MainKeysEntrySize)
				binary.BigEndian.PutUint64(entry, uint64(w*rounds+r))
				if err := table.WriteEntry(key, entry); err != nil {
					failures <- err.Error()
					return
				}
				if _, err := table.ReadEntry(uint64(r % (2 * mainKeyPageRows))); err != nil && !errors.Is(err, io.EOF) {
					failures <- err.Error()
					return
				}
				got, err := table.ReadEntry(key)
				if err != nil || !bytes.Equal(got, entry) {
					failures <- fmt.Sprintf("key %d: got %v want %v err %v", key, got, entry, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Fatal(failure)
	}
}
