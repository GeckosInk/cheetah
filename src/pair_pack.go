// pair_pack.go
//
// Contenitore condiviso dei nodi del trie: molti nodi per file invece di un
// file per nodo.
//
// Con un file per nodo un grafo di dimensioni ordinarie esaurisce i
// descrittori: 80.000 archi scrivevano 182.943 file, e superato il tetto di
// handle ogni inserimento pagava open+close — da 2.400 a 300 archi/s sullo
// stesso caricamento. Lo store dei jump aveva già fatto questo passo.
//
// Un nodo resta indirizzato per aritmetica, senza indice: l'ID dà segmento e
// posizione del suo slot primario da 256 byte. Quasi tutti i nodi stanno lì.
// Chi cresce si sposta in uno slot di classe superiore e lascia nel primario
// solo il rimando; oltre l'ultima classe il nodo diventa DENSE e torna a
// possedere un file proprio, che per un array da ~700 KB è la forma giusta.
package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pairPackSlotMagic  = 0xC1
	pairPackHeaderSize = 16

	// Classi di slot. 0 è lo slot primario, 1 e 2 sono gli slot di crescita,
	// pairPackClassDense dice che il nodo vive in `<id>.table`.
	pairPackClassPrimary = 0
	pairPackClassMedium  = 1
	pairPackClassLarge   = 2
	pairPackClassDense   = 3
	pairPackClasses      = 3

	// Quanti slot di crescita si prenotano per scrittura del contatore: stessa
	// regola di getNewPairTableID, un crash brucia slot e non ne riassegna.
	pairPackReservationChunk = 256

	pairPackStateFile = "pack.dat"
	pairPackFreeFile  = "pack.free"
)

var (
	pairPackStateMagic = [4]byte{'C', 'H', 'P', 'A'}
	pairPackFreeMagic  = [4]byte{'C', 'H', 'P', 'R'}

	// Potenze di due fino al settore: uno slot non ne attraversa mai due, quindi
	// un nodo arriva su disco tutto insieme o per niente.
	pairPackSlotSize = [pairPackClasses]int64{256, 1024, defaultSectorSize}
	pairPackSegShift = [pairPackClasses]uint{16, 14, 12}
	// Settori da 4 KiB tenuti per segmento. Le letture passano dalle viste in
	// memoria di PairTable, quindi qui basta la finestra di scrittura.
	pairPackSectors = [pairPackClasses]int{512, 512, 512}
)

// pairPackBodyCapacity è quanto corpo LIST entra in uno slot della classe.
func pairPackBodyCapacity(class uint8) int {
	return int(pairPackSlotSize[class]) - pairPackHeaderSize
}

// pairPackSlotHeader precede il corpo in ogni slot.
//
//	[0]     magic
//	[1]     classe in cui vive il corpo
//	[2]     larghezza della chiave di ramo nei record LIST
//	[3]     riservato
//	[4:8]   numero di record
//	[8:12]  ID del nodo proprietario
//	[12:16] indice dello slot di crescita (solo nel primario)
//
// Il proprietario è scritto in ogni slot perché la cache è write-back: dopo un
// crash un rimando può indicare uno slot che nel frattempo appartiene a un
// altro nodo. Con il controllo quel nodo si rilegge vuoto; senza, prenderebbe
// in prestito le chiavi di un altro.
type pairPackSlotHeader struct {
	class    uint8
	keyWidth uint8
	count    uint32
	owner    uint32
	slot     uint32
}

func (h pairPackSlotHeader) encodeInto(buf []byte) {
	buf[0] = pairPackSlotMagic
	buf[1] = h.class
	buf[2] = h.keyWidth
	buf[3] = 0
	binary.BigEndian.PutUint32(buf[4:8], h.count)
	binary.BigEndian.PutUint32(buf[8:12], h.owner)
	binary.BigEndian.PutUint32(buf[12:16], h.slot)
}

func decodePairPackSlotHeader(buf []byte) (pairPackSlotHeader, bool) {
	if len(buf) < pairPackHeaderSize || buf[0] != pairPackSlotMagic {
		return pairPackSlotHeader{}, false
	}
	return pairPackSlotHeader{
		class:    buf[1],
		keyWidth: buf[2],
		count:    binary.BigEndian.Uint32(buf[4:8]),
		owner:    binary.BigEndian.Uint32(buf[8:12]),
		slot:     binary.BigEndian.Uint32(buf[12:16]),
	}, true
}

type pairPackStore struct {
	// beforeWrite: vedi ManagedFileOptions.BeforeWrite.
	beforeWrite func() error
	manager     *FileManager
	dir         string

	segMu    sync.Mutex
	segments [pairPackClasses]atomic.Pointer[[]*ManagedFile]

	allocMu  sync.Mutex
	next     [pairPackClasses]uint32
	reserved [pairPackClasses]uint32
	free     [pairPackClasses][]uint32

	// reusable sono gli ID di nodo liberati da un'esecuzione precedente, retired
	// quelli liberati da questa. Un ID appena liberato non si riusa finché il
	// processo vive: una lettura in volo può averlo ancora in mano e finirebbe
	// nel sottoalbero di un'altra chiave. Alla riapertura non c'è più nessuno.
	reusable []uint32
	retired  []uint32
}

func openPairPackStore(manager *FileManager, dir string, beforeWrite func() error) (*pairPackStore, error) {
	store := &pairPackStore{manager: manager, dir: dir, beforeWrite: beforeWrite}
	if err := store.loadState(); err != nil {
		return nil, err
	}
	if err := store.loadFree(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *pairPackStore) loadState() error {
	data, err := os.ReadFile(filepath.Join(s.dir, pairPackStateFile))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(data) < 12 || [4]byte(data[:4]) != pairPackStateMagic {
		return fmt.Errorf("corrupt_pair_pack_state: %q", filepath.Join(s.dir, pairPackStateFile))
	}
	for class := 1; class < pairPackClasses; class++ {
		mark := binary.BigEndian.Uint32(data[4*class:])
		s.next[class], s.reserved[class] = mark, mark
	}
	return nil
}

func (s *pairPackStore) persistStateLocked(marks [pairPackClasses]uint32) error {
	buf := make([]byte, 12)
	copy(buf, pairPackStateMagic[:])
	for class := 1; class < pairPackClasses; class++ {
		binary.BigEndian.PutUint32(buf[4*class:], marks[class])
	}
	path := filepath.Join(s.dir, pairPackStateFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// loadFree legge le liste libere e cancella subito il file: da qui in poi gli
// ID si riusano, e un crash deve trovare "nessuna lista" (si perde spazio), mai
// una lista che offre ID già riassegnati.
func (s *pairPackStore) loadFree() error {
	path := filepath.Join(s.dir, pairPackFreeFile)
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	if len(data) < 4 || [4]byte(data[:4]) != pairPackFreeMagic {
		return nil
	}
	data = data[4:]
	readList := func() []uint32 {
		if len(data) < 4 {
			data = nil
			return nil
		}
		count := int(binary.BigEndian.Uint32(data))
		data = data[4:]
		if count > len(data)/4 {
			data = nil
			return nil
		}
		out := make([]uint32, count)
		for i := range out {
			out[i] = binary.BigEndian.Uint32(data[4*i:])
		}
		data = data[4*count:]
		return out
	}
	s.reusable = readList()
	for class := 1; class < pairPackClasses; class++ {
		s.free[class] = readList()
	}
	return nil
}

// saveFree va chiamata solo a file già scaricati: un ID in lista promette che
// il suo slot primario è azzerato su disco.
func (s *pairPackStore) saveFree() error {
	if s == nil {
		return nil
	}
	s.allocMu.Lock()
	defer s.allocMu.Unlock()
	lists := [][]uint32{append(append([]uint32(nil), s.reusable...), s.retired...)}
	total := len(lists[0])
	for class := 1; class < pairPackClasses; class++ {
		lists = append(lists, s.free[class])
		total += len(s.free[class])
	}
	if total == 0 {
		return nil
	}
	buf := append(make([]byte, 0, 4+4*(len(lists)+total)), pairPackFreeMagic[:]...)
	for _, list := range lists {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(list)))
		for _, id := range list {
			buf = binary.BigEndian.AppendUint32(buf, id)
		}
	}
	path := filepath.Join(s.dir, pairPackFreeFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// takeReusableID consegna un ID liberato prima dell'apertura, se ce n'è uno.
func (s *pairPackStore) takeReusableID() (uint32, bool) {
	if s == nil {
		return 0, false
	}
	s.allocMu.Lock()
	defer s.allocMu.Unlock()
	n := len(s.reusable)
	if n == 0 {
		return 0, false
	}
	id := s.reusable[n-1]
	s.reusable = s.reusable[:n-1]
	return id, true
}

func (s *pairPackStore) segment(class uint8, slot uint32) (*ManagedFile, int64, error) {
	shift := pairPackSegShift[class]
	index := int(slot >> shift)
	offset := int64(slot&(1<<shift-1)) * pairPackSlotSize[class]
	if list := s.segments[class].Load(); list != nil && index < len(*list) && (*list)[index] != nil {
		return (*list)[index], offset, nil
	}
	s.segMu.Lock()
	defer s.segMu.Unlock()
	var current []*ManagedFile
	if list := s.segments[class].Load(); list != nil {
		current = *list
	}
	if index < len(current) && current[index] != nil {
		return current[index], offset, nil
	}
	file, err := NewManagedFile(s.manager, filepath.Join(s.dir, fmt.Sprintf("pack%d_%x.bin", class, index)), ManagedFileOptions{
		CacheEnabled:     true,
		FlushInterval:    25 * time.Millisecond,
		SectorSize:       defaultSectorSize,
		MaxCachedSectors: pairPackSectors[class],
		BeforeWrite:      s.beforeWrite,
	})
	if err != nil {
		return nil, 0, err
	}
	next := make([]*ManagedFile, max(index+1, len(current)))
	copy(next, current)
	next[index] = file
	s.segments[class].Store(&next)
	return file, offset, nil
}

func (s *pairPackStore) readSlot(class uint8, slot uint32, buf []byte) error {
	file, offset, err := s.segment(class, slot)
	if err != nil {
		return err
	}
	return file.readThrough(buf, offset)
}

func (s *pairPackStore) writeSlot(class uint8, slot uint32, data []byte) error {
	file, offset, err := s.segment(class, slot)
	if err != nil {
		return err
	}
	_, err = file.WriteAt(data, offset)
	return err
}

// settleSlot porta subito lo slot al sistema operativo. Serve quando un nodo si
// sposta: la cache scrive i settori in ordine qualsiasi, e un rimando arrivato
// su disco prima del corpo che indica farebbe trovare vuoto, dopo un crash, un
// nodo che era già al sicuro.
func (s *pairPackStore) settleSlot(class uint8, slot uint32, size int) error {
	file, offset, err := s.segment(class, slot)
	if err != nil {
		return err
	}
	file.flushRange(offset, int64(size))
	return nil
}

// header legge la sola intestazione primaria di un nodo; ok è falso se il nodo
// nel contenitore non c'è.
func (s *pairPackStore) header(id uint32) (pairPackSlotHeader, bool, error) {
	var buf [pairPackHeaderSize]byte
	if err := s.readSlot(pairPackClassPrimary, id, buf[:]); err != nil {
		return pairPackSlotHeader{}, false, err
	}
	header, ok := decodePairPackSlotHeader(buf[:])
	if !ok || header.owner != id {
		return pairPackSlotHeader{}, false, nil
	}
	return header, true, nil
}

func (s *pairPackStore) eachSegment(fn func(*ManagedFile) error) error {
	for class := range s.segments {
		list := s.segments[class].Load()
		if list == nil {
			continue
		}
		for _, file := range *list {
			if file == nil {
				continue
			}
			if err := fn(file); err != nil {
				return err
			}
		}
	}
	return nil
}

// persist porta il contenitore su disco con fsync, contatori compresi.
func (s *pairPackStore) persist() error {
	if err := s.eachSegment((*ManagedFile).persist); err != nil {
		return err
	}
	err := syncPath(filepath.Join(s.dir, pairPackStateFile))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (s *pairPackStore) allocateSlot(class uint8) (uint32, error) {
	s.allocMu.Lock()
	defer s.allocMu.Unlock()
	if n := len(s.free[class]); n > 0 {
		slot := s.free[class][n-1]
		s.free[class] = s.free[class][:n-1]
		return slot, nil
	}
	slot := s.next[class]
	if slot >= s.reserved[class] {
		marks := s.reserved
		marks[class] = slot + pairPackReservationChunk
		if err := s.persistStateLocked(marks); err != nil {
			return 0, err
		}
		s.reserved = marks
	}
	s.next[class] = slot + 1
	return slot, nil
}

func (s *pairPackStore) releaseSlot(class uint8, slot uint32) {
	if class == pairPackClassPrimary || class >= pairPackClasses {
		return
	}
	s.allocMu.Lock()
	s.free[class] = append(s.free[class], slot)
	s.allocMu.Unlock()
}

// load legge un nodo. Un nodo mai scritto, cancellato o il cui slot di crescita
// non gli appartiene più è un nodo vuoto.
func (s *pairPackStore) load(id uint32) (pairPackSlotHeader, []byte, error) {
	empty := pairPackSlotHeader{owner: id}
	var primary [256]byte
	if err := s.readSlot(pairPackClassPrimary, id, primary[:]); err != nil {
		return empty, nil, err
	}
	header, ok := decodePairPackSlotHeader(primary[:])
	if !ok || header.owner != id {
		return empty, nil, nil
	}
	bodySize := func(h pairPackSlotHeader) int { return int(h.count) * (int(h.keyWidth) + PairEntrySize) }
	switch header.class {
	case pairPackClassDense:
		return header, nil, nil
	case pairPackClassPrimary:
		size := bodySize(header)
		if size > pairPackBodyCapacity(pairPackClassPrimary) {
			return empty, nil, fmt.Errorf("corrupt_pair_pack_slot: node=%d count=%d", id, header.count)
		}
		return header, append([]byte(nil), primary[pairPackHeaderSize:pairPackHeaderSize+size]...), nil
	case pairPackClassMedium, pairPackClassLarge:
		buf := make([]byte, pairPackSlotSize[header.class])
		if err := s.readSlot(header.class, header.slot, buf); err != nil {
			return empty, nil, err
		}
		grown, ok := decodePairPackSlotHeader(buf)
		if !ok || grown.owner != id || grown.class != header.class {
			logErrorf("pair node %d lost its class-%d slot %d; treating it as empty", id, header.class, header.slot)
			return empty, nil, nil
		}
		size := bodySize(grown)
		if size > pairPackBodyCapacity(header.class) {
			return empty, nil, fmt.Errorf("corrupt_pair_pack_slot: node=%d class=%d count=%d", id, header.class, grown.count)
		}
		grown.slot = header.slot
		return grown, append([]byte(nil), buf[pairPackHeaderSize:pairPackHeaderSize+size]...), nil
	default:
		return empty, nil, fmt.Errorf("corrupt_pair_pack_slot: node=%d class=%d", id, header.class)
	}
}

// store scrive il corpo LIST di un nodo e, se non entra più nel suo slot, lo
// sposta nella classe successiva. Restituisce la posizione aggiornata.
//
// Intestazione e corpo vanno sempre insieme, in una scrittura sola: separati, un
// flush caduto in mezzo lasciava su disco un corpo spostato con il conteggio
// vecchio.
func (s *pairPackStore) store(id uint32, class uint8, slot uint32, keyWidth int, body []byte) (uint8, uint32, error) {
	target := class
	for target < pairPackClasses && len(body) > pairPackBodyCapacity(target) {
		target++
	}
	if target >= pairPackClasses {
		return class, slot, fmt.Errorf("pair_pack_body_too_large: node=%d bytes=%d", id, len(body))
	}
	at := slot
	if target == pairPackClassPrimary {
		at = id
	} else if target != class {
		next, err := s.allocateSlot(target)
		if err != nil {
			return class, slot, err
		}
		at = next
	}
	buf := make([]byte, pairPackHeaderSize+len(body))
	pairPackSlotHeader{
		class:    target,
		keyWidth: uint8(keyWidth),
		count:    uint32(len(body) / (keyWidth + PairEntrySize)),
		owner:    id,
		slot:     at,
	}.encodeInto(buf)
	copy(buf[pairPackHeaderSize:], body)
	if err := s.writeSlot(target, at, buf); err != nil {
		return class, slot, err
	}
	if target == class {
		return class, slot, nil
	}
	// Prima il corpo nuovo, poi il rimando che lo rende raggiungibile, e solo
	// allora il vecchio slot torna disponibile.
	if err := s.settleSlot(target, at, len(buf)); err != nil {
		return class, slot, err
	}
	if err := s.redirect(id, class, slot, buf[:pairPackHeaderSize]); err != nil {
		return class, slot, err
	}
	return target, at, nil
}

// redirect riscrive l'intestazione primaria di un nodo che ha cambiato posto e
// restituisce lo slot che occupava.
func (s *pairPackStore) redirect(id uint32, class uint8, slot uint32, header []byte) error {
	if err := s.writeSlot(pairPackClassPrimary, id, header); err != nil {
		return err
	}
	if class == pairPackClassPrimary {
		return nil
	}
	if err := s.settleSlot(pairPackClassPrimary, id, len(header)); err != nil {
		return err
	}
	s.releaseSlot(class, slot)
	return nil
}

// markDense registra che il corpo del nodo è passato in un file proprio.
func (s *pairPackStore) markDense(id uint32, class uint8, slot uint32, keyWidth int) error {
	var buf [pairPackHeaderSize]byte
	pairPackSlotHeader{class: pairPackClassDense, keyWidth: uint8(keyWidth), owner: id}.encodeInto(buf[:])
	return s.redirect(id, class, slot, buf[:])
}

// remove azzera lo slot primario di un nodo cancellato e ne ritira l'ID.
func (s *pairPackStore) remove(id uint32, class uint8, slot uint32) error {
	var zero [pairPackHeaderSize]byte
	if err := s.redirect(id, class, slot, zero[:]); err != nil {
		return err
	}
	s.allocMu.Lock()
	s.retired = append(s.retired, id)
	s.allocMu.Unlock()
	return nil
}
