package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Un jump è leggibile appena scritto, anche se aspetta ancora in memoria: riscritto
// vale l'ultimo, cancellato non c'è più, e dopo lo scarico su file è lo stesso.
func TestJumpsAreReadableWhileTheyWait(t *testing.T) {
	db := newAdaptiveTestDB(t, 2, true, 4096)
	check := func(stage string, id uint32, want string) {
		t.Helper()
		db.jumpNodes.Store(newJumpCache(defaultJumpCacheEntries)) // costringe a rileggere
		node, err := db.loadJump(id)
		if want == "" {
			if !errors.Is(err, errJumpNodeMissing) {
				t.Fatalf("%s: jump %d = %+v, %v; want missing", stage, id, node, err)
			}
			return
		}
		if err != nil || string(node.Bytes) != want || node.TerminalKey != uint64(len(want)) {
			t.Fatalf("%s: jump %d = %+v, %v; want %q", stage, id, node, err, want)
		}
	}
	want := make(map[uint32]string)
	for i := 0; i < 300; i++ {
		text := strings.Repeat("j", i%40+1) + fmt.Sprint(i)
		id, err := db.createJump([]byte(text), true, uint64(len(text)), false, 0)
		if err != nil {
			t.Fatal(err)
		}
		want[id] = text
		check("created", id, text)
		switch i % 3 {
		case 1:
			want[id] = "rewritten" + text
			if err := db.writeJump(&JumpNode{ID: id, Bytes: []byte(want[id]), HasTerminal: true, TerminalKey: uint64(len(want[id]))}); err != nil {
				t.Fatal(err)
			}
		case 2:
			want[id] = ""
			if err := db.deleteJump(id); err != nil {
				t.Fatal(err)
			}
		}
		check("changed", id, want[id])
		if i%97 == 0 {
			if err := db.flushJumps(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, stage := range []string{"before flush", "after flush"} {
		for id, text := range want {
			check(stage, id, text)
		}
		if err := db.flushJumps(); err != nil {
			t.Fatal(err)
		}
	}
	if db.jumpBuffer.dirty.Load() || len(db.jumpBuffer.data) != 0 || len(db.jumpBuffer.index) != 0 {
		t.Fatalf("a flush left something behind: %+v", &db.jumpBuffer)
	}
}

// Un nodo arriva su disco solo dopo i jump che nomina. Si copia la cartella mentre
// si scrive, prima i nodi e poi i jump: nella copia una chiave può mancare, ma
// nessuna può portare a un jump che non c'è.
func TestJumpsReachDiskBeforeTheNodesThatNameThem(t *testing.T) {
	for _, packed := range []bool{true, false} {
		t.Run(fmt.Sprintf("packed=%v", packed), func(t *testing.T) {
			cfg := DatabaseConfig{PairIndexBytes: 2, AdaptivePairIndex: true, PackedPairNodes: packed}
			dir := t.TempDir()
			db, err := NewDatabase("jumps", dir, nil, cfg, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			key := func(i int) string { return fmt.Sprintf("k%03d/%s-%d", i%53, strings.Repeat("tail", i%5+1), i) }
			written, found := 0, 0
			for round := 0; round < 2; round++ {
				// Con dirty già alto nessuno arma il timer: a portare i jump su
				// disco resta solo la regola sotto esame.
				db.jumpBuffer.dirty.Store(true)
				for end := written + 150; written < end; written++ {
					mustSetPair(t, db, key(written), uint64(written+1))
				}
				db.fileManager.ForceCheckpoint(FileCheckpointOptions{})
				copied := filepath.Join(t.TempDir(), "copy")
				for _, part := range []string{"pairs", "pair_jumps"} {
					if err := os.CopyFS(filepath.Join(copied, part), os.DirFS(filepath.Join(dir, part))); err != nil {
						t.Fatal(err)
					}
				}
				other, err := NewDatabase("copy", copied, nil, cfg, 0)
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < written; i++ {
					value, err := other.getPairValue([]byte(key(i)))
					if errors.Is(err, errJumpNodeMissing) || (err != nil && strings.Contains(err.Error(), "jump")) {
						t.Fatalf("round %d: %s leads to a jump that never reached disk: %v", round, key(i), err)
					}
					if err == nil {
						if found++; value != uint64(i+1) {
							t.Fatalf("round %d: %s = %d, want %d", round, key(i), value, i+1)
						}
					}
				}
				other.Close()
			}
			if found == 0 {
				t.Fatal("no key reached disk: the test proved nothing")
			}
		})
	}
}
