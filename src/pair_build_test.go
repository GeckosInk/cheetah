package main

import (
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"
)

// reachableTrie conta i nodi e i jump a cui si arriva dalla radice.
func reachableTrie(t *testing.T, db *Database) (nodes, jumps int) {
	t.Helper()
	var walk func(id uint32)
	walk = func(id uint32) {
		nodes++
		table, err := db.getPairTable(id)
		if err != nil {
			t.Fatalf("node %d: %v", id, err)
		}
		if err := table.eachEntry(func(_ uint32, entry []byte) bool {
			next := uint32(0)
			if entryHasJump(entry) {
				jumps++
				node, err := db.sharedJump(entryChildID(entry))
				if err != nil {
					t.Fatalf("jump %d: %v", entryChildID(entry), err)
				}
				next = node.NextTableID
			} else if entryHasChild(entry) {
				next = entryChildID(entry)
			}
			if next != 0 {
				walk(next)
			}
			return true
		}); err != nil {
			t.Fatalf("node %d: %v", id, err)
		}
	}
	walk(0)
	return nodes, jumps
}

// checkNoDeadSpace vale su un trie appena costruito: ogni id assegnato è in uso e
// nessuno slot è stato abbandonato.
func checkNoDeadSpace(t *testing.T, db *Database) {
	t.Helper()
	nodes, jumps := reachableTrie(t, db)
	if used := int(db.nextPairTableID.Load()); used != nodes {
		t.Errorf("%d node ids used for %d nodes", used, nodes)
	}
	if used := int(db.nextJumpID.Load()) - 1; used != jumps {
		t.Errorf("%d jump ids used for %d jumps", used, jumps)
	}
	pack := db.pairNodes.Load().pack
	if pack == nil {
		return
	}
	if len(pack.reusable)+len(pack.retired)+len(pack.free[1])+len(pack.free[2]) != 0 {
		t.Errorf("free ids %d+%d, free slots %d+%d", len(pack.reusable), len(pack.retired), len(pack.free[1]), len(pack.free[2]))
	}
	slots := [pairPackClasses]uint32{}
	for id := 0; id < nodes; id++ {
		header, exists, err := pack.header(uint32(id))
		if err != nil || !exists {
			t.Fatalf("node %d: exists=%v, %v", id, exists, err)
		}
		if header.class < pairPackClasses {
			slots[header.class]++
		}
	}
	for class := 1; class < pairPackClasses; class++ {
		if pack.next[class] != slots[class] {
			t.Errorf("class %d: %d slots taken for %d nodes", class, pack.next[class], slots[class])
		}
	}
}

func buildTestKeys(rng *rand.Rand, count int) []string {
	keys := make(map[string]bool, count)
	for len(keys) < count {
		switch rng.Intn(6) {
		case 0: // prefissi l'uno dell'altro, di lunghezza pari e dispari
			key := fmt.Sprintf("p%d", rng.Intn(20))
			for range rng.Intn(9) {
				key += string([]byte{byte(rng.Intn(2)) * 0xff})
			}
			keys[key] = true
		case 1: // un nodo largo, oltre ogni slot
			keys["wide:"+string([]byte{byte(rng.Intn(256)), byte(rng.Intn(256))})] = true
		default:
			keys[packedKey(rng)] = true
		}
	}
	out := make([]string, 0, count)
	for key := range keys {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

func TestPairBuilderMatchesInsertedTrie(t *testing.T) {
	layouts := map[string]DatabaseConfig{
		"packed":     {AdaptivePairIndex: true, PackedPairNodes: true, PairListMaxBytes: defaultPairListMaxBytes},
		"file nodes": {AdaptivePairIndex: true, PairListMaxBytes: defaultPairListMaxBytes},
		"dense":      {},
	}
	for name, cfg := range layouts {
		for _, stride := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/stride%d", name, stride), func(t *testing.T) {
				t.Parallel()
				count, churn := 6000, 3000
				if name != "packed" { // un file per nodo: ogni nodo costa
					count, churn = 700, 300
				}
				rng := rand.New(rand.NewSource(int64(stride)))
				keys := buildTestKeys(rng, count)
				cfg := cfg
				cfg.PairIndexBytes = stride
				dir := filepath.Join(t.TempDir(), "db")
				db, err := NewDatabase("built", dir, nil, cfg, 0)
				if err != nil {
					t.Fatal(err)
				}
				builder := newPairTrieBuilder(db)
				want := make(map[string]uint64, len(keys))
				hidden := make(map[string]bool)
				for _, key := range keys {
					want[key] = uint64(rng.Int63n(1 << absoluteKeyBits))
					hidden[key] = rng.Intn(3) == 0
					if err := builder.add([]byte(key), want[key], hidden[key]); err != nil {
						t.Fatal(err)
					}
				}
				if err := builder.finish(); err != nil {
					t.Fatal(err)
				}
				checkNoDeadSpace(t, db)

				reopen := func() {
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					if db, err = NewDatabase("built", dir, nil, cfg, 0); err != nil {
						t.Fatal(err)
					}
				}
				reopen()
				checkPairs(t, db, want)
				if err := db.eachPairSorted(func(page []PairScanResult) error {
					for _, pair := range page {
						if key := string(pair.Value); pair.Key != want[key] || pair.Hidden != hidden[key] {
							t.Errorf("%q = %d hidden=%v, want %d hidden=%v", key, pair.Key, pair.Hidden, want[key], hidden[key])
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// Il trie costruito deve reggere le stesse modifiche di uno cresciuto.
				churnPairs(t, db, rng, want, churn)
				checkPairs(t, db, want)
				reopen()
				checkPairs(t, db, want)
				for key := range want {
					if deleted, err := db.deletePairValue([]byte(key)); err != nil || !deleted {
						t.Fatalf("deletePairValue(%q) = %v, %v", key, deleted, err)
					}
				}
				checkPairs(t, db, map[string]uint64{})
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestPairBuilderRefusesUnsortedKeys(t *testing.T) {
	db := openPackedTestDB(t, t.TempDir(), 2)
	defer db.Close()
	for _, second := range []string{"b", "ab", "a", ""} {
		builder := newPairTrieBuilder(db)
		if err := builder.add([]byte("b"), 1, false); err != nil {
			t.Fatal(err)
		}
		err := builder.add([]byte(second), 2, false)
		if err == nil || (second != "" && !errors.Is(err, errPairKeysNotSorted)) {
			t.Errorf("add(%q) after \"b\" = %v", second, err)
		}
	}
}
