package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestManagedFileConcurrentHandleLifecycle esercita il descrittore mentre
// letture, scritture, Flush e chiusure forzate (FILE_CHECKPOINT close_handles,
// cap sugli fd, idle close) corrono in parallelo, con e senza cache dei
// settori. Va eseguito con -race: prima della protezione di mf.file con
// handleMu segnalava una race fra Flush / ReadAt / WriteAt e forceCloseHandle
// (e la chiusura poteva invalidare un fd già in uso da un'altra goroutine); con
// la cache attiva scopriva anche la race sul contenuto dei settori fra
// writeWithCache e il flusher.
func TestManagedFileConcurrentHandleLifecycle(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "direct"
		if cached {
			name = "cached"
		}
		t.Run(name, func(t *testing.T) { runManagedFileHandleChurn(t, cached) })
	}
}

func runManagedFileHandleChurn(t *testing.T, cached bool) {
	t.Helper()
	manager := NewFileManager(2, nil)
	defer manager.Close()

	path := filepath.Join(t.TempDir(), "handle_race.table")
	mf, err := NewManagedFile(manager, path, ManagedFileOptions{
		CacheEnabled:     cached,
		FlushInterval:    time.Millisecond,
		SectorSize:       512,
		MaxCachedSectors: 4,
	})
	if err != nil {
		t.Fatalf("NewManagedFile: %v", err)
	}

	const sectors = 16
	payload := bytes.Repeat([]byte{0xAB}, 64)
	stop := make(chan struct{})
	var wg sync.WaitGroup

	spawn := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				fn()
			}
		}()
	}

	for i := 0; i < 4; i++ {
		// Due scrittori insistono sullo stesso settore, così la race sul
		// contenuto (non solo quella sul descrittore) ha modo di emergere.
		off := int64(i%2) * 512
		spawn(func() {
			if _, err := mf.WriteAt(payload, off); err != nil {
				t.Errorf("WriteAt(%d): %v", off, err)
			}
		})
	}
	for i := 0; i < 4; i++ {
		off := int64((i+4)%sectors) * 512
		spawn(func() {
			buf := make([]byte, len(payload))
			if _, err := mf.ReadAt(buf, off); err != nil && err.Error() != "EOF" {
				t.Errorf("ReadAt(%d): %v", off, err)
			}
		})
	}
	spawn(func() { mf.Flush() })
	spawn(func() {
		manager.ForceCheckpoint(FileCheckpointOptions{CloseHandles: true})
	})
	spawn(func() { mf.forceCloseHandle() })

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	// I dati scritti devono essere ancora leggibili dopo tutte le chiusure.
	mf.Flush()
	buf := make([]byte, len(payload))
	if _, err := mf.ReadAt(buf, 0); err != nil {
		t.Fatalf("ReadAt after churn: %v", err)
	}
	if !bytes.Equal(buf, payload) {
		t.Fatalf("payload mismatch after handle churn: %x", buf)
	}
}

// Un settore caricato per scriverci era il primo candidato allo sfratto, e se
// usciva prima di essere marcato sporco al suo posto finiva su disco un settore
// di zeri. Scritture piccole su molti più settori di quanti ne stiano in cache
// devono lasciare intatto tutto il resto.
func TestManagedFileKeepsNeighboursUnderSectorPressure(t *testing.T) {
	manager := NewFileManager(2, nil)
	defer manager.Close()
	path := filepath.Join(t.TempDir(), "pressure.table")
	const sector, sectors, slot = 512, 64, 32
	want := bytes.Repeat([]byte{0x5A}, sector*sectors)
	if err := os.WriteFile(path, want, 0644); err != nil {
		t.Fatal(err)
	}
	mf, err := NewManagedFile(manager, path, ManagedFileOptions{
		CacheEnabled: true, FlushInterval: time.Millisecond, SectorSize: sector, MaxCachedSectors: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		for i := 0; i < sectors; i++ {
			copy(want[i*sector+w*slot:], bytes.Repeat([]byte{byte(w + 1)}, slot))
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 20; round++ {
				for i := 0; i < sectors; i++ {
					if _, err := mf.WriteAt(bytes.Repeat([]byte{byte(w + 1)}, slot), int64(i*sector+w*slot)); err != nil {
						t.Errorf("WriteAt: %v", err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	through := make([]byte, len(want)+100)
	if err := mf.readThrough(through, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(through[:len(want)], want) || !bytes.Equal(through[len(want):], make([]byte, 100)) {
		t.Fatal("readThrough must see cached writes and zeros past the end")
	}
	mf.Close()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("a write under cache pressure damaged its neighbours on disk")
	}
}

// Spegnere la cache mentre si scrive non deve perdere ciò che è già confermato.
func TestManagedFileCacheSwitchKeepsWrites(t *testing.T) {
	manager := NewFileManager(2, nil)
	defer manager.Close()
	path := filepath.Join(t.TempDir(), "switch.table")
	mf, err := NewManagedFile(manager, path, ManagedFileOptions{
		CacheEnabled: true, FlushInterval: 50 * time.Millisecond, SectorSize: 512, MaxCachedSectors: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	const writes = 4000
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < writes; i++ {
			if _, err := mf.WriteAt([]byte{byte(i%251 + 1)}, int64(i)); err != nil {
				t.Errorf("WriteAt: %v", err)
				return
			}
		}
	}()
	for on := false; ; on = !on {
		select {
		case <-done:
			mf.Close()
			got, err := os.ReadFile(path)
			if err != nil || len(got) < writes {
				t.Fatalf("file holds %d bytes (%v)", len(got), err)
			}
			for i := 0; i < writes; i++ {
				if got[i] != byte(i%251+1) {
					t.Fatalf("byte %d = %d, lost across a cache switch", i, got[i])
				}
			}
			return
		default:
			mf.SetCacheEnabled(on)
		}
	}
}

// Più scrittori negli stessi settori mentre la cache si accende e si spegne: chi
// scrive rilegge subito il proprio byte, e su disco devono esserci tutti. Una
// scrittura diretta partita prima dell'ultimo flush veniva coperta dalla copia
// del settore che era ancora in cache.
func TestManagedFileCacheSwitchKeepsNeighbours(t *testing.T) {
	manager := NewFileManager(2, nil)
	defer manager.Close()
	path := filepath.Join(t.TempDir(), "switch.table")
	mf, err := NewManagedFile(manager, path, ManagedFileOptions{
		CacheEnabled: true, FlushInterval: time.Millisecond, SectorSize: 512, MaxCachedSectors: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	const writers, size = 4, 8 * 512
	var wg sync.WaitGroup
	stop := make(chan struct{})
	last := make([]byte, size)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 1; ; round++ {
				for at := w; at < size; at += writers {
					select {
					case <-stop:
						return
					default:
					}
					value := byte(round%255 + 1)
					if _, err := mf.WriteAt([]byte{value}, int64(at)); err != nil {
						t.Errorf("WriteAt: %v", err)
						return
					}
					last[at] = value
					got := make([]byte, 1)
					if _, err := mf.ReadAt(got, int64(at)); (err != nil && err != io.EOF) || got[0] != value {
						t.Errorf("byte %d reads %d (%v) right after writing %d", at, got[0], err, value)
						return
					}
				}
			}
		}()
	}
	for until, on := time.Now().Add(1500*time.Millisecond), false; time.Now().Before(until); on = !on {
		mf.SetCacheEnabled(on)
	}
	close(stop)
	wg.Wait()
	mf.Close()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, make([]byte, size)...)
	for at, value := range last {
		if got[at] != value {
			t.Fatalf("byte %d = %d on disk, want %d", at, got[at], value)
		}
	}
}
