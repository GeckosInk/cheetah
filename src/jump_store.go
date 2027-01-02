package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"
)

var errJumpNodeMissing = errors.New("jump_node_missing")

// Quanti ID di jump si prenotano su disco in una volta sola.
//
// Il contatore serve solo a non riassegnare mai un ID: scriverlo a ogni
// allocazione costava un open+write+close per singolo jump, ed era il costo
// dominante di una scrittura sul trie. Si prenota a blocchi e si persiste il
// **fondo** del blocco prima di consegnarne il primo ID, così un crash può al
// più bruciare gli ID non ancora usati — mai riusarne uno vivo. È la stessa
// regola dell'high-water mark di ValuesTable.ReserveEntry.
const jumpIDReservationChunk = 1024

// Quanti nodi jump restano in RAM. Una camminata sul trie ne rilegge gli stessi
// pochi per ogni chiave inserita, e ognuno costava due open+read+close.
const defaultJumpCacheEntries = 1 << 18

type JumpNode struct {
	ID             uint32
	Bytes          []byte
	HasTerminal    bool
	HiddenTerminal bool
	TerminalKey    uint64
	NextTableID    uint32
}

// clone isola la copia in cache dal chiamante: chi modifica un jump
// (insertThroughJump ne riscrive i campi) non può lavorare sul nodo condiviso,
// lo cambierebbe alle spalle di tutti gli altri.
func (n *JumpNode) clone() *JumpNode {
	if n == nil {
		return nil
	}
	copied := *n
	copied.Bytes = append([]byte(nil), n.Bytes...)
	return &copied
}

// jumpCache è una cache a mappatura diretta: la casella di un jump è il suo ID
// modulo la capacità, e contiene un nodo che nessuno modifica più. Una lettura
// sono due load atomiche, senza lock né copia: il jump che porta un prefisso
// comune a tutte le chiavi viene attraversato da ogni lookup, e con una LRU
// tutte le connessioni passavano dal lock del suo shard. Gli ID sono
// sequenziali, quindi due jump si contendono una casella solo quando ce ne sono
// più di quante la cache ne tenga.
//
// La coerenza è garantita dal fatto che ogni riempimento e ogni mutazione passa
// da jumpMu, dopo aver scritto il file.
type jumpCache struct {
	mask  uint32
	slots pagedIndex[JumpNode]
}

func newJumpCache(limit int) *jumpCache {
	size := uint32(1)
	for int(size) < limit {
		size <<= 1
	}
	return &jumpCache{mask: size - 1}
}

// get restituisce il nodo condiviso: è in sola lettura.
func (c *jumpCache) get(id uint32) *JumpNode {
	if c == nil {
		return nil
	}
	if node := c.slots.load(id & c.mask); node != nil && node.ID == id {
		return node
	}
	return nil
}

// put prende possesso del nodo: chi lo passa non deve più toccarlo.
func (c *jumpCache) put(node *JumpNode) {
	if c != nil && node != nil {
		c.slots.slot(node.ID & c.mask).Store(node)
	}
}

func (c *jumpCache) drop(id uint32) {
	if c.get(id) != nil {
		c.slots.slot(id & c.mask).Store(nil)
	}
}

func (db *Database) loadNextJumpID() error {
	data, err := os.ReadFile(db.nextJumpIDPath)
	if err != nil {
		if os.IsNotExist(err) {
			db.nextJumpID.Store(1)
			db.jumpIDReserved.Store(1)
			return nil
		}
		return err
	}
	if len(data) >= 4 {
		stored := binary.BigEndian.Uint32(data)
		db.nextJumpID.Store(stored)
		// Il file contiene il fondo dell'ultima prenotazione: gli ID sotto di
		// esso sono bruciati, non liberi.
		db.jumpIDReserved.Store(stored)
	}
	return nil
}

func (db *Database) getNewJumpID() (uint32, error) {
	newID := db.nextJumpID.Add(1) - 1
	if newID < db.jumpIDReserved.Load() {
		return newID, nil
	}
	db.jumpReserveMu.Lock()
	defer db.jumpReserveMu.Unlock()
	if newID < db.jumpIDReserved.Load() {
		return newID, nil
	}
	target := newID + jumpIDReservationChunk
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, target)
	if err := os.WriteFile(db.nextJumpIDPath, buf, 0644); err != nil {
		return 0, err
	}
	db.jumpIDReserved.Store(target)
	return newID, nil
}

func (db *Database) createJump(bytes []byte, hasTerminal bool, terminalKey uint64, terminalHidden bool, nextTableID uint32) (uint32, error) {
	if len(bytes) == 0 {
		return 0, fmt.Errorf("cannot create jump for empty path")
	}
	id, err := db.getNewJumpID()
	if err != nil {
		return 0, err
	}
	node := &JumpNode{
		ID:             id,
		Bytes:          append([]byte{}, bytes...),
		HasTerminal:    hasTerminal,
		HiddenTerminal: terminalHidden && hasTerminal,
		TerminalKey:    terminalKey,
		NextTableID:    nextTableID,
	}
	if err := db.writeJump(node); err != nil {
		return 0, err
	}
	return id, nil
}

// loadJump restituisce una copia che il chiamante può modificare; chi legge
// soltanto usa sharedJump.
func (db *Database) loadJump(id uint32) (*JumpNode, error) {
	node, err := db.sharedJump(id)
	if err != nil {
		return nil, err
	}
	return node.clone(), nil
}

// sharedJump restituisce il nodo in cache, in sola lettura.
func (db *Database) sharedJump(id uint32) (*JumpNode, error) {
	// Percorso caldo senza jumpMu: la cache è coerente perché chi la
	// riempie o la aggiorna (miss qui sotto, writeJumpLocked, deleteJump) lo
	// fa sotto jumpMu, dopo aver scritto il file. Un lettore concorrente vede
	// il nodo vecchio o quello nuovo, esattamente come quando aspettava il lock.
	if cached := db.jumpNodes.Load().get(id); cached != nil {
		return cached, nil
	}

	db.jumpMu.Lock()
	defer db.jumpMu.Unlock()

	if err := db.ensureJumpStoreLocked(); err != nil {
		return nil, err
	}

	if cached := db.jumpNodes.Load().get(id); cached != nil {
		return cached, nil
	}

	node, err := db.loadJumpFromIndexLocked(id)
	if err == nil {
		db.jumpNodes.Load().put(node)
		return node, nil
	}

	// I file `<id>.jump` sono il formato vecchio: se all'apertura non ce n'era
	// nessuno, non ne comparirà uno adesso e il fallback è solo una open in più
	// per ogni jump che manca davvero.
	if !db.jumpLegacyFiles {
		return nil, err
	}

	legacy, legacyErr := db.loadJumpFromLegacyFileLocked(id)
	if legacyErr != nil {
		if errors.Is(err, errJumpNodeMissing) && errors.Is(legacyErr, errJumpNodeMissing) {
			return nil, fmt.Errorf("jump %d missing: %w", id, errJumpNodeMissing)
		}
		if !errors.Is(err, errJumpNodeMissing) {
			return nil, err
		}
		return nil, legacyErr
	}

	// Backfill into the consolidated store to avoid re-reading legacy files.
	if writeErr := db.writeJumpLocked(legacy); writeErr == nil {
		_ = db.deleteLegacyJumpFileLocked(id)
	}
	db.jumpNodes.Load().put(legacy)
	return legacy, nil
}

func (db *Database) loadJumpFromIndexLocked(id uint32) (*JumpNode, error) {
	offsetRaw, waiting := db.jumpBuffer.index[id]
	if !waiting {
		offsetBuf := make([]byte, 8)
		if _, err := db.jumpIndexFile.ReadAt(offsetBuf, idToIndex(id)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, fmt.Errorf("jump %d missing: %w", id, errJumpNodeMissing)
			}
			return nil, err
		}
		offsetRaw = binary.BigEndian.Uint64(offsetBuf)
	}
	// Index stores offset+1 so zero stays reserved for "missing".
	if offsetRaw == 0 {
		// Backward compatibility: the very first jump written before offset+1 encoding
		// used offset 0. Only attempt that slot when it exists and only for ID 1.
		if id != 1 || db.jumpDataEnd == 0 {
			return nil, fmt.Errorf("jump %d missing: %w", id, errJumpNodeMissing)
		}
		offsetRaw = 1
	}

	offset := int64(offsetRaw - 1)
	if flushed := db.jumpDataEnd - int64(len(db.jumpBuffer.data)); offset >= flushed {
		return decodeJumpAt(bytes.NewReader(db.jumpBuffer.data), offset-flushed, id)
	}
	return decodeJumpAt(db.jumpDataFile, offset, id)
}

// jumpWriteBuffer raccoglie le scritture sui due file dei jump. Un nome nuovo ne
// crea uno o due, e ognuno costava due pwrite da poche decine di byte: un quinto
// del caricamento di un grafo.
//
// L'ordine su disco resta quello di prima, il jump e poi la voce del trie che lo
// indica: i file dei nodi chiamano flushJumps prima di ogni loro scrittura
// (ManagedFileOptions.BeforeWrite). Ciò che nessun nodo fa uscire, come la
// riscrittura di un jump esistente, esce entro jumpFlushInterval: la stessa
// attesa che ha già il settore di un nodo. Tutto è protetto da jumpMu.
type jumpWriteBuffer struct {
	data  []byte            // coda di jumps.bin non ancora scritta
	index map[uint32]uint64 // id -> valore della sua casella in index.bin
	// dirty evita jumpMu a chi scarica quando non c'è niente da scaricare. Torna
	// falso solo a scrittura riuscita, quindi chi lo trova vero aspetta quella.
	dirty atomic.Bool
}

const (
	jumpFlushInterval  = 25 * time.Millisecond
	jumpBufferMaxBytes = 256 << 10
	jumpBufferMaxIndex = 8192
)

// queueJumpLocked mette in coda una casella dell'indice, con il record che indica
// se è nuovo.
func (db *Database) queueJumpLocked(id uint32, slot uint64, record []byte) error {
	buffer := &db.jumpBuffer
	if buffer.index == nil {
		buffer.index = make(map[uint32]uint64)
	}
	buffer.data = append(buffer.data, record...)
	db.jumpDataEnd += int64(len(record))
	buffer.index[id] = slot
	if len(buffer.data) >= jumpBufferMaxBytes || len(buffer.index) >= jumpBufferMaxIndex {
		buffer.dirty.Store(true)
		return db.flushJumpsLocked()
	}
	if !buffer.dirty.Swap(true) {
		db.scheduleJumpFlush()
	}
	return nil
}

func (db *Database) scheduleJumpFlush() {
	time.AfterFunc(jumpFlushInterval, func() {
		if err := db.flushJumps(); err != nil {
			logErrorf("jump flush of %s: %v", db.name, err)
			db.scheduleJumpFlush()
		}
	})
}

// flushJumps dà al sistema operativo tutti i jump scritti finora.
func (db *Database) flushJumps() error {
	if !db.jumpBuffer.dirty.Load() {
		return nil
	}
	db.jumpMu.Lock()
	defer db.jumpMu.Unlock()
	return db.flushJumpsLocked()
}

// flushJumpsLocked scrive prima i record e poi l'indice che li rende
// raggiungibili. Se fallisce la coda resta com'è, e riscriverla è innocuo.
func (db *Database) flushJumpsLocked() error {
	buffer := &db.jumpBuffer
	if !buffer.dirty.Load() || db.jumpDataFile == nil {
		return nil
	}
	if len(buffer.data) > 0 {
		if _, err := db.jumpDataFile.WriteAt(buffer.data, db.jumpDataEnd-int64(len(buffer.data))); err != nil {
			return err
		}
	}
	ids := make([]uint32, 0, len(buffer.index))
	for id := range buffer.index {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	run := make([]byte, 0, 8*len(ids))
	for i, id := range ids {
		run = binary.BigEndian.AppendUint64(run, buffer.index[id])
		if i+1 < len(ids) && ids[i+1] == id+1 {
			continue
		}
		if _, err := db.jumpIndexFile.WriteAt(run, idToIndex(id)+8-int64(len(run))); err != nil {
			return err
		}
		run = run[:0]
	}
	buffer.data = buffer.data[:0]
	clear(buffer.index)
	buffer.dirty.Store(false)
	return nil
}

func (db *Database) writeJump(node *JumpNode) error {
	db.jumpMu.Lock()
	defer db.jumpMu.Unlock()

	if err := db.ensureJumpStoreLocked(); err != nil {
		return err
	}
	return db.writeJumpLocked(node)
}

func (db *Database) writeJumpLocked(node *JumpNode) error {
	if node == nil {
		return fmt.Errorf("nil jump node")
	}

	length := len(node.Bytes)
	buf := make([]byte, 4+length+1+8+4)
	binary.BigEndian.PutUint32(buf[:4], uint32(length))
	copy(buf[4:4+length], node.Bytes)
	flags := byte(0)
	if node.HasTerminal {
		flags |= 0x01
	}
	if node.HiddenTerminal {
		flags |= 0x04
	}
	if node.NextTableID != 0 {
		flags |= 0x02
	}
	offset := 4 + length
	buf[offset] = flags
	offset++
	binary.BigEndian.PutUint64(buf[offset:], node.TerminalKey)
	offset += 8
	binary.BigEndian.PutUint32(buf[offset:], node.NextTableID)

	// Store offset+1 so zero stays reserved for "missing".
	if err := db.queueJumpLocked(node.ID, uint64(db.jumpDataEnd)+1, buf); err != nil {
		return err
	}
	db.jumpNodes.Load().put(node.clone())
	return nil
}

func (db *Database) deleteJump(id uint32) error {
	db.jumpMu.Lock()
	defer db.jumpMu.Unlock()

	if err := db.ensureJumpStoreLocked(); err != nil {
		return err
	}

	if err := db.queueJumpLocked(id, 0, nil); err != nil {
		return err
	}
	db.jumpNodes.Load().drop(id)
	if db.jumpLegacyFiles {
		if err := db.deleteLegacyJumpFileLocked(id); err != nil {
			return err
		}
	}
	return nil
}

// ensureJumpStoreLocked apre lo store una volta sola e tiene i due handle
// aperti per la vita del database. Prima riapriva (e ri-statava) i file a ogni
// load e a ogni write: su un ingest di migliaia di archi era il 50% del tempo
// totale, tutto in open(2).
func (db *Database) ensureJumpStoreLocked() error {
	if db.jumpStoreReady {
		return nil
	}
	if err := os.MkdirAll(db.jumpDir, 0755); err != nil {
		return err
	}
	dataFile, err := os.OpenFile(db.jumpDataPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	indexFile, err := os.OpenFile(db.jumpIndexPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		dataFile.Close()
		return err
	}
	info, err := dataFile.Stat()
	if err != nil {
		dataFile.Close()
		indexFile.Close()
		return err
	}
	db.jumpDataFile = dataFile
	db.jumpIndexFile = indexFile
	db.jumpDataEnd = info.Size()
	db.jumpLegacyFiles = jumpLegacyFilesPresent(db.jumpDir)
	if db.jumpNodes.Load() == nil {
		db.jumpNodes.Store(newJumpCache(defaultJumpCacheEntries))
	}
	db.jumpStoreReady = true
	return nil
}

// closeJumpStore scrive ciò che resta in coda e rilascia gli handle allo
// spegnimento. Non c'è fsync per singolo jump.
func (db *Database) closeJumpStore() error {
	db.jumpMu.Lock()
	defer db.jumpMu.Unlock()
	err := db.flushJumpsLocked()
	if db.jumpDataFile != nil {
		db.jumpDataFile.Close()
		db.jumpDataFile = nil
	}
	if db.jumpIndexFile != nil {
		db.jumpIndexFile.Close()
		db.jumpIndexFile = nil
	}
	db.jumpNodes.Store(nil)
	db.jumpStoreReady = false
	return err
}

// jumpLegacyFilesPresent dice se la cartella contiene ancora jump nel formato a
// file singolo. Si guarda una volta all'apertura: nuovi file di quel formato non
// vengono più creati da nessuna parte.
func jumpLegacyFilesPresent(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		// Non poter leggere la cartella non è una prova che i legacy non ci
		// siano: si tiene il fallback, che è solo più lento.
		return true
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".jump" {
			return true
		}
	}
	return false
}

func (db *Database) loadJumpFromLegacyFileLocked(id uint32) (*JumpNode, error) {
	path := filepath.Join(db.jumpDir, fmt.Sprintf("%x.jump", id))
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("jump %d missing: %w", id, errJumpNodeMissing)
		}
		return nil, err
	}
	if len(data) < 9 {
		return nil, fmt.Errorf("jump %d corrupted", id)
	}
	length := binary.BigEndian.Uint32(data[:4])
	offset := 4
	if int(length) < 0 || offset+int(length) > len(data) {
		return nil, fmt.Errorf("jump %d invalid length", id)
	}
	bytes := make([]byte, length)
	copy(bytes, data[offset:offset+int(length)])
	offset += int(length)
	if offset >= len(data) {
		return nil, fmt.Errorf("jump %d truncated", id)
	}
	flags := data[offset]
	offset++
	if offset+8+4 > len(data) {
		return nil, fmt.Errorf("jump %d truncated header", id)
	}
	terminalKey := binary.BigEndian.Uint64(data[offset : offset+8])
	offset += 8
	nextTableID := binary.BigEndian.Uint32(data[offset : offset+4])
	return &JumpNode{
		ID:             id,
		Bytes:          bytes,
		HasTerminal:    (flags & 0x01) != 0,
		HiddenTerminal: (flags & 0x04) != 0,
		TerminalKey:    terminalKey,
		NextTableID:    nextTableID,
	}, nil
}

func (db *Database) deleteLegacyJumpFileLocked(id uint32) error {
	path := filepath.Join(db.jumpDir, fmt.Sprintf("%x.jump", id))
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func idToIndex(id uint32) int64 {
	if id == 0 {
		return 0
	}
	return int64(id-1) * 8
}

func decodeJumpAt(reader io.ReaderAt, offset int64, id uint32) (*JumpNode, error) {
	header := make([]byte, 4)
	if _, err := reader.ReadAt(header, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("jump %d missing: %w", id, errJumpNodeMissing)
		}
		return nil, err
	}

	length := binary.BigEndian.Uint32(header)
	entrySize := int64(4) + int64(length) + 1 + 8 + 4
	entry := make([]byte, entrySize)
	if _, err := reader.ReadAt(entry, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("jump %d truncated", id)
		}
		return nil, err
	}

	length = binary.BigEndian.Uint32(entry[:4])
	offsetInt := 4
	if int(length) < 0 || offsetInt+int(length) > len(entry) {
		return nil, fmt.Errorf("jump %d invalid length", id)
	}
	bytes := make([]byte, length)
	copy(bytes, entry[offsetInt:offsetInt+int(length)])
	offsetInt += int(length)
	if offsetInt >= len(entry) {
		return nil, fmt.Errorf("jump %d truncated", id)
	}
	flags := entry[offsetInt]
	offsetInt++
	if offsetInt+8+4 > len(entry) {
		return nil, fmt.Errorf("jump %d truncated header", id)
	}
	terminalKey := binary.BigEndian.Uint64(entry[offsetInt : offsetInt+8])
	offsetInt += 8
	nextTableID := binary.BigEndian.Uint32(entry[offsetInt : offsetInt+4])
	return &JumpNode{
		ID:             id,
		Bytes:          bytes,
		HasTerminal:    (flags & 0x01) != 0,
		HiddenTerminal: (flags & 0x04) != 0,
		TerminalKey:    terminalKey,
		NextTableID:    nextTableID,
	}, nil
}
