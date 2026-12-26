// tables.go
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

//const KeyStripeCount = 1024 // in types.go

// --- MainKeysTable ---

// MainKeysTable gestisce l'accesso al file main_keys.table
type MainKeysTable struct {
	file  *ManagedFile
	path  string
	locks []sync.RWMutex // Lock striping

	// rows è una cache write-through delle righe, direct-mapped e divisa per
	// stripe (vedi mainKeyRowCache). Il file resta senza cache di settore di
	// proposito: una riga di main_keys va al sistema operativo *prima* che il
	// nome nel trie che la indica venga scritto, e una cache write-back
	// romperebbe quell'ordine dopo un crash del processo. Qui la scrittura
	// resta un pwrite immediato; la cache risparmia solo la lettura, che
	// senza di essa era una syscall per ogni payload letto (il 40% della CPU
	// di un GRAPH_RECALL).
	rows *mainKeyRowCache
}

// Righe per stripe della cache di main_keys: 1024 stripe × 64 = 65.536 righe
// (~1,5 MiB) per la tabella principale; una corsia del sharding ne tiene
// meno, perché le corsie attive sono tante quante gli scrittori concorrenti.
const (
	mainKeyRowsPerStripe     = 64
	mainKeySlotRowsPerStripe = 8
)

func NewMainKeysTable(manager *FileManager, path string) (*MainKeysTable, error) {
	return newMainKeysTableWithCache(manager, path, mainKeyRowsPerStripe)
}

func newMainKeysTableWithCache(manager *FileManager, path string, rowsPerStripe int) (*MainKeysTable, error) {
	opts := ManagedFileOptions{
		CacheEnabled:     false,
		SectorSize:       defaultSectorSize,
		MaxCachedSectors: 0,
	}
	file, err := NewManagedFile(manager, path, opts)
	if err != nil {
		return nil, err
	}
	return &MainKeysTable{
		file:  file,
		path:  path,
		locks: make([]sync.RWMutex, KeyStripeCount),
		rows:  newMainKeyRowCache(rowsPerStripe),
	}, nil
}

// mainKeyHash è FNV-1a sugli 8 byte big-endian della chiave, la stessa
// funzione che lo striping usava tramite hash/fnv, senza le due allocazioni
// per chiamata (l'hasher e il buffer della chiave).
func mainKeyHash(key uint64) uint64 {
	h := uint64(14695981039346656037)
	for shift := 56; shift >= 0; shift -= 8 {
		h ^= uint64(byte(key >> uint(shift)))
		h *= 1099511628211
	}
	return h
}

func (t *MainKeysTable) getLock(key uint64) *sync.RWMutex {
	return &t.locks[mainKeyHash(key)%KeyStripeCount]
}

func (t *MainKeysTable) ReadEntry(key uint64) ([]byte, error) {
	lock := t.getLock(key)
	lock.RLock()
	defer lock.RUnlock()
	return t.readEntryFromFile(key)
}

func (t *MainKeysTable) WriteEntry(key uint64, entry []byte) error {
	lock := t.getLock(key)
	lock.Lock()
	defer lock.Unlock()
	return t.writeEntryToFile(key, entry)
}

func (t *MainKeysTable) Close() {
	if t != nil && t.file != nil {
		t.file.Close()
	}
}

// Metodi senza lock (per uso interno quando il lock della stripe è già
// acquisito, in lettura o in scrittura). Il lock della stripe esclude le
// scritture sulla stessa riga per tutta la lettura dal file, quindi ciò che
// finisce in cache è sempre il contenuto corrente.
func (t *MainKeysTable) readEntryFromFile(key uint64) ([]byte, error) {
	if entry, ok := t.rows.get(key); ok {
		return entry, nil
	}
	entry := make([]byte, MainKeysEntrySize)
	if _, err := t.file.ReadAt(entry, int64(key)*MainKeysEntrySize); err != nil {
		return entry, err
	}
	t.rows.put(key, entry)
	return entry, nil
}

func (t *MainKeysTable) writeEntryToFile(key uint64, entry []byte) error {
	_, err := t.file.WriteAt(entry, int64(key)*MainKeysEntrySize)
	if err != nil {
		// Lo stato su disco è incerto: meglio rileggerlo che servirne uno
		// presunto.
		t.rows.drop(key)
		return err
	}
	t.rows.put(key, entry)
	return nil
}

// mainKeyRowCache è direct-mapped: ogni riga ha un solo posto possibile, e
// quel posto appartiene alla stessa stripe della riga, così il lock della
// stripe serializza già scritture e letture della riga. Il mutex per stripe
// protegge solo il posto, conteso tra righe diverse della stessa stripe
// (due lettori in RLock possono riempirlo insieme).
type mainKeyRowCache struct {
	perStripe int
	stripes   []mainKeyRowStripe
}

type mainKeyRowStripe struct {
	mu    sync.Mutex
	slots []mainKeyRowSlot
}

type mainKeyRowSlot struct {
	key   uint64
	valid bool
	entry [MainKeysEntrySize]byte
}

func newMainKeyRowCache(perStripe int) *mainKeyRowCache {
	if perStripe <= 0 {
		return nil
	}
	return &mainKeyRowCache{perStripe: perStripe, stripes: make([]mainKeyRowStripe, KeyStripeCount)}
}

func (c *mainKeyRowCache) slotFor(key uint64) (*mainKeyRowStripe, int) {
	h := mainKeyHash(key)
	stripe := &c.stripes[h%KeyStripeCount]
	return stripe, int((h / KeyStripeCount) % uint64(c.perStripe))
}

func (c *mainKeyRowCache) get(key uint64) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	stripe, idx := c.slotFor(key)
	stripe.mu.Lock()
	defer stripe.mu.Unlock()
	if stripe.slots == nil {
		return nil, false
	}
	slot := &stripe.slots[idx]
	if !slot.valid || slot.key != key {
		return nil, false
	}
	entry := make([]byte, MainKeysEntrySize)
	copy(entry, slot.entry[:])
	return entry, true
}

func (c *mainKeyRowCache) put(key uint64, entry []byte) {
	if c == nil || len(entry) != MainKeysEntrySize {
		return
	}
	stripe, idx := c.slotFor(key)
	stripe.mu.Lock()
	if stripe.slots == nil {
		stripe.slots = make([]mainKeyRowSlot, c.perStripe)
	}
	slot := &stripe.slots[idx]
	slot.key = key
	slot.valid = true
	copy(slot.entry[:], entry)
	stripe.mu.Unlock()
}

func (c *mainKeyRowCache) drop(key uint64) {
	if c == nil {
		return
	}
	stripe, idx := c.slotFor(key)
	stripe.mu.Lock()
	if stripe.slots != nil && stripe.slots[idx].key == key {
		stripe.slots[idx].valid = false
	}
	stripe.mu.Unlock()
}

// --- ValuesTable ---
type writeTask struct {
	offset int64
	data   []byte
}

type ValuesTable struct {
	file       *ManagedFile
	writeQueue chan writeTask
	writeWG    sync.WaitGroup
	pendingMu  sync.RWMutex
	pending    map[int64][]byte
	nextEntry  atomic.Uint32
	once       sync.Once
}

func NewValuesTable(manager *FileManager, path string, valueSize uint32) (*ValuesTable, error) {
	if valueSize == 0 {
		return nil, fmt.Errorf("invalid value size 0 for %q", path)
	}
	var nextEntry uint64
	info, statErr := os.Stat(path)
	switch {
	case statErr == nil:
		// Round a partial trailing slot up instead of ever allocating over it.
		// A clean table is always exactly divisible by valueSize; the rounding
		// merely turns a crash-truncated tail into an intentionally leaked slot.
		nextEntry = uint64(info.Size()+int64(valueSize)-1) / uint64(valueSize)
	case !os.IsNotExist(statErr):
		return nil, statErr
	}
	if nextEntry > EntriesPerValueTable {
		return nil, fmt.Errorf("value table %q has %d entries, maximum is %d", path, nextEntry, EntriesPerValueTable)
	}
	opts := ManagedFileOptions{
		CacheEnabled:     false,
		SectorSize:       defaultSectorSize,
		MaxCachedSectors: 0,
	}
	file, err := NewManagedFile(manager, path, opts)
	if err != nil {
		return nil, err
	}
	table := &ValuesTable{
		file:       file,
		writeQueue: make(chan writeTask, 1024),
		pending:    make(map[int64][]byte),
	}
	table.nextEntry.Store(uint32(nextEntry))
	table.writeWG.Add(1)
	go table.writeLoop()
	return table, nil
}

// ReserveEntry hands out one never-before-used slot from this value table.
// The high-water mark is seeded from disk once when the table opens and then
// advances in memory, so asynchronous writes cannot make two inserts observe
// the same stale file size.
func (t *ValuesTable) ReserveEntry() (uint16, bool) {
	for {
		next := t.nextEntry.Load()
		if next >= EntriesPerValueTable {
			return 0, false
		}
		if t.nextEntry.CompareAndSwap(next, next+1) {
			return uint16(next), true
		}
	}
}

func (t *ValuesTable) writeLoop() {
	defer t.writeWG.Done()
	for task := range t.writeQueue {
		if _, err := t.file.WriteAt(task.data, task.offset); err != nil {
			logErrorf("ValuesTable async write failed at offset=%d: %v", task.offset, err)
		}
		t.pendingMu.Lock()
		delete(t.pending, task.offset)
		t.pendingMu.Unlock()
	}
}

func (t *ValuesTable) WriteAt(p []byte, off int64) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}
	buf := make([]byte, len(p))
	copy(buf, p)
	t.pendingMu.Lock()
	t.pending[off] = buf
	t.pendingMu.Unlock()
	t.writeQueue <- writeTask{offset: off, data: buf}
	return len(p), nil
}

func (t *ValuesTable) ReadAt(p []byte, off int64) (n int, err error) {
	// Tieni ferma la vista pending durante il ReadAt. Senza questo lock il file
	// poteva rispondere EOF, il writer completare e rimuovere pending, e la
	// lettura non trovare più né i byte su disco che aveva appena mancato né la
	// loro copia in memoria.
	t.pendingMu.RLock()
	defer t.pendingMu.RUnlock()
	n, err = t.file.ReadAt(p, off)
	if err != nil && err != io.EOF {
		return n, err
	}
	for offset, data := range t.pending {
		start := offset
		end := offset + int64(len(data))
		readStart := off
		readEnd := off + int64(len(p))
		if end <= readStart || start >= readEnd {
			continue
		}
		o := max64(start, readStart)
		ol := min64(end, readEnd) - o
		if ol <= 0 {
			continue
		}
		srcStart := o - start
		dstStart := o - readStart
		copy(p[dstStart:dstStart+ol], data[srcStart:srcStart+ol])
		if int64(n) < (o-readStart)+ol {
			n = int((o - readStart) + ol)
			if n > len(p) {
				n = len(p)
			}
		}
	}
	if n == len(p) {
		// Un EOF del file non è l'esito della lettura composta quando pending ha
		// fornito tutti i byte mancanti.
		err = nil
	}
	return n, err
}

func (t *ValuesTable) Close() {
	if t == nil {
		return
	}
	t.once.Do(func() {
		if t.writeQueue != nil {
			close(t.writeQueue)
		}
	})
	t.writeWG.Wait()
	if t.file != nil {
		t.file.Close()
	}
}

// --- RecycleTable ---

// RecycleTable è la free list del database: uno stack LIFO su file di record a
// dimensione fissa. Serve due utenti con lo stesso codice, distinti solo da
// entrySize — gli slot dei valori liberati da DELETE/EDIT (5 byte di
// ValueLocationIndex) e le righe di main_keys liberate da DELETE (8 byte di
// chiave). LIFO e non FIFO di proposito: l'ultimo record liberato è quello con
// più probabilità di essere ancora in page cache.
//
// La profondità dello stack vive in memoria e viene riscritta sul file a ogni
// mutazione, quindi Pop costa una lettura più una scrittura invece delle due
// letture e una scrittura della versione precedente, che rileggeva il contatore
// da disco ogni volta.
type RecycleTable struct {
	file      *ManagedFile
	path      string
	entrySize int64
	mu        sync.Mutex
	depth     uint64
}

// NewRecycleTable apre (o crea) una free list di record da entrySize byte.
func NewRecycleTable(manager *FileManager, path string, entrySize int) (*RecycleTable, error) {
	if entrySize <= 0 || entrySize > 255 {
		return nil, fmt.Errorf("invalid recycle entry size %d for %q", entrySize, path)
	}
	opts := ManagedFileOptions{
		CacheEnabled:     false,
		SectorSize:       defaultSectorSize,
		MaxCachedSectors: 0,
	}
	file, err := NewManagedFile(manager, path, opts)
	if err != nil {
		return nil, err
	}
	t := &RecycleTable{file: file, path: path, entrySize: int64(entrySize)}
	if err := t.load(); err != nil {
		file.Close()
		return nil, err
	}
	return t, nil
}

// load riconosce il file all'apertura: intestazione corrente, file vuoto, o il
// vecchio layout senza intestazione, che viene migrato sul posto conservando le
// entrate già registrate (sono al massimo 65_535 record, un rewrite da 320 KB).
func (t *RecycleTable) load() error {
	info, err := os.Stat(t.path)
	if err != nil {
		if os.IsNotExist(err) {
			return t.writeHeader(0)
		}
		return err
	}
	size := info.Size()
	if size == 0 {
		return t.writeHeader(0)
	}

	hdr := make([]byte, RecycleHeaderSize)
	if n, err := t.file.ReadAt(hdr, 0); err != nil && n < RecycleHeaderSize {
		if !errors.Is(err, io.EOF) {
			return err
		}
	}
	if size >= RecycleHeaderSize && string(hdr[0:4]) == RecycleFileMagic {
		if hdr[4] != RecycleFileVersion {
			return fmt.Errorf("unsupported recycle format version %d in %q", hdr[4], t.path)
		}
		if int64(hdr[5]) != t.entrySize {
			return fmt.Errorf("recycle entry size mismatch in %q: file says %d, expected %d", t.path, hdr[5], t.entrySize)
		}
		depth := binary.BigEndian.Uint64(hdr[8:16])
		// Una profondità oltre la fine del file significa intestazione mezza
		// scritta: ci si ferma al numero di record effettivamente presenti
		// invece di leggere spazzatura.
		if max := uint64((size - RecycleHeaderSize) / t.entrySize); depth > max {
			depth = max
		}
		t.depth = depth
		return nil
	}
	return t.migrateLegacy(size)
}

// migrateLegacy converte il layout precedente (contatore uint16 a offset 0,
// record da ValueLocationIndexSize a seguire). Solo la free list degli slot
// valore è mai esistita in quel formato: qualunque altro entrySize su un file
// senza intestazione è un file estraneo, non un legacy.
func (t *RecycleTable) migrateLegacy(size int64) error {
	if t.entrySize != ValueLocationIndexSize {
		return fmt.Errorf("unrecognized recycle file %q: no %q header", t.path, RecycleFileMagic)
	}
	counter := make([]byte, RecycleCounterSize)
	if _, err := t.file.ReadAt(counter, 0); err != nil {
		return err
	}
	depth := uint64(binary.BigEndian.Uint16(counter))
	if max := uint64((size - RecycleCounterSize) / t.entrySize); depth > max {
		depth = max
	}
	if depth > 0 {
		payload := make([]byte, int64(depth)*t.entrySize)
		if _, err := t.file.ReadAt(payload, RecycleCounterSize); err != nil {
			return err
		}
		if _, err := t.file.WriteAt(payload, RecycleHeaderSize); err != nil {
			return err
		}
	}
	if err := t.writeHeader(depth); err != nil {
		return err
	}
	t.depth = depth
	logInfof("recycle: migrated %q to the %s header format (%d entries carried over)", t.path, RecycleFileMagic, depth)
	return nil
}

func (t *RecycleTable) writeHeader(depth uint64) error {
	hdr := make([]byte, RecycleHeaderSize)
	copy(hdr[0:4], RecycleFileMagic)
	hdr[4] = RecycleFileVersion
	hdr[5] = byte(t.entrySize)
	binary.BigEndian.PutUint64(hdr[8:16], depth)
	_, err := t.file.WriteAt(hdr, 0)
	return err
}

// writeDepth persiste solo il campo profondità, gli 8 byte che cambiano a ogni
// Push/Pop.
func (t *RecycleTable) writeDepth(depth uint64) error {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, depth)
	_, err := t.file.WriteAt(buf, 8)
	return err
}

func (t *RecycleTable) Close() {
	if t.file != nil {
		t.file.Close()
	}
}

// Depth restituisce quanti record sono riutilizzabili.
func (t *RecycleTable) Depth() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.depth
}

// Pop stacca il record in cima. La profondità viene persistita *prima* del
// ritorno: se il processo muore subito dopo, il record risulta ancora preso e
// al più si perde uno slot, mentre l'ordine inverso lo consegnerebbe due volte.
func (t *RecycleTable) Pop() ([]byte, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.depth == 0 {
		return nil, false
	}
	offset := RecycleHeaderSize + int64(t.depth-1)*t.entrySize
	buf := make([]byte, t.entrySize)
	if _, err := t.file.ReadAt(buf, offset); err != nil {
		logErrorf("recycle: reading entry at %d of %q: %v", offset, t.path, err)
		return nil, false
	}
	if err := t.writeDepth(t.depth - 1); err != nil {
		logErrorf("recycle: persisting depth for %q: %v", t.path, err)
		return nil, false
	}
	t.depth--
	return buf, true
}

// Push rimette un record sulla cima. Prima il record, poi la profondità: un
// crash fra i due lascia un record invisibile in coda al file, mai una
// profondità che punta a byte non scritti.
func (t *RecycleTable) Push(entry []byte) error {
	if int64(len(entry)) != t.entrySize {
		return fmt.Errorf("recycle push of %d bytes into a %d-byte list (%q)", len(entry), t.entrySize, t.path)
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	offset := RecycleHeaderSize + int64(t.depth)*t.entrySize
	if _, err := t.file.WriteAt(entry, offset); err != nil {
		return err
	}
	if err := t.writeDepth(t.depth + 1); err != nil {
		return err
	}
	t.depth++
	return nil
}

// PushKey e PopKey sono la vista tipizzata sulla free list delle chiavi.
func (t *RecycleTable) PushKey(key uint64) error {
	buf := make([]byte, RecycleKeyEntrySize)
	binary.BigEndian.PutUint64(buf, key)
	return t.Push(buf)
}

func (t *RecycleTable) PopKey() (uint64, bool) {
	buf, ok := t.Pop()
	if !ok {
		return 0, false
	}
	return binary.BigEndian.Uint64(buf), true
}

// /
// / --- PairTable (TreeTable Node) ---
// /
type pairTableTracker interface {
	OnPairTableOpen(*PairTable)
	OnPairTableClose(*PairTable)
}

// pairNodeEnv è ciò che tutti i nodi di un database hanno in comune.
type pairNodeEnv struct {
	manager *FileManager
	tracker pairTableTracker
	dir     string
	opts    ManagedFileOptions
	// pack è il contenitore condiviso; nil quando ogni nodo ha il suo file.
	pack  *pairPackStore
	views *pairViewCache
	// touched raccoglie, durante una conversione, i nodi scritti o cancellati
	// dopo la loro copia (pair_convert.go). nil = nessuna conversione. Protetto
	// da pairMutationMu, che ogni mutazione del trie tiene già.
	touched map[uint32]struct{}
}

func (e *pairNodeEnv) touch(id uint32) {
	if e.touched != nil {
		e.touched[id] = struct{}{}
	}
}

func (e *pairNodeEnv) nodePath(id uint32) string {
	return filepath.Join(e.dir, strconv.FormatUint(uint64(id), 16)+".table")
}

type PairTable struct {
	id     uint32
	env    *pairNodeEnv
	fileMu sync.Mutex
	file   *ManagedFile
	mu     sync.RWMutex
	span   int // dense capacity = codec branchCount (logical branch space)
	// lruTouched è l'ultimo spostamento nell'LRU di pairTableCache (vedi Touch).
	lruTouched atomic.Int64

	// view è il contenuto del nodo in memoria (pair_view.go); nil = da leggere.
	view       atomic.Pointer[pairNodeView]
	viewBytes  int64       // quota addebitata a pairViewCache, protetta da mu
	referenced atomic.Bool // letto dopo l'ultimo giro di sfratto

	// Adaptive container state (protected by mu). A node stores its entries as a
	// sorted, binary-searched LIST while sparse and densifies into a direct-mapped
	// array once populated. keyWidth is the number of bytes used to store a branch
	// index inside a LIST record; count is the number of populated entries.
	// listEligible is set when adaptive indexing is on AND the node's dense form
	// would exceed the byte budget (or the node lives in the shared pack, where a
	// list always wins). It is the single switch that decides whether this node
	// may ever use the LIST container.
	listEligible bool
	keyWidth     int
	listMaxBytes int
	// listMaxFillPercent optionally densifies a LIST node once it passes this
	// percentage of branch capacity. 0 disables it (the default): the byte budget
	// is normally the binding constraint on the wide nodes LIST applies to.
	listMaxFillPercent int
	mode               uint8
	count              uint32

	// Posizione nel contenitore condiviso (protetta da mu): classe e slot di
	// crescita. loaded dice che mode/count/class/slot sono stati letti; removed
	// che il nodo è stato cancellato e chi lo tiene ancora deve vederlo vuoto.
	class   uint8
	slot    uint32
	loaded  bool
	removed bool
}

// branchKeyWidth returns the number of bytes needed to store the largest branch
// index (branchCount-1) inside a LIST record: 1 byte for a 256-branch (8-bit)
// node, 3 bytes for the 65,792-branch (2-byte-stride) node.
func branchKeyWidth(branchCount int) int {
	if branchCount <= 1 {
		return 1
	}
	maxIndex := branchCount - 1
	w := 1
	for maxIndex >= (1 << (8 * w)) {
		w++
	}
	return w
}

func decodeBranchKeyBytes(b []byte, width int) uint32 {
	var v uint32
	for i := 0; i < width; i++ {
		v = (v << 8) | uint32(b[i])
	}
	return v
}

func putBranchKeyBytes(b []byte, width int, v uint32) {
	for i := width - 1; i >= 0; i-- {
		b[i] = byte(v & 0xFF)
		v >>= 8
	}
}

func NewPairTable(env *pairNodeEnv, tableID uint32, branchCount int, adaptive bool, listMaxBytes int, listMaxFillPercent int) (*PairTable, error) {
	if listMaxBytes <= 0 {
		listMaxBytes = defaultPairListMaxBytes
	}
	table := &PairTable{
		id:                 tableID,
		env:                env,
		span:               branchCount,
		listEligible:       pairListEligible(branchCount, adaptive, listMaxBytes) || env.pack != nil,
		keyWidth:           branchKeyWidth(branchCount),
		listMaxBytes:       listMaxBytes,
		listMaxFillPercent: listMaxFillPercent,
	}
	if env.pack != nil {
		// Un nodo del contenitore si legge al primo uso: crearlo non tocca il
		// disco, quindi non c'è niente da fare sotto il lock del database.
		return table, nil
	}
	file, err := NewManagedFile(env.manager, env.nodePath(tableID), env.opts)
	if err != nil {
		return nil, err
	}
	table.file = file
	if file.Created() {
		// Appena creato: non c'è intestazione da leggere, e la lettura
		// costerebbe un IO su un file di soli zeri.
		table.setDefaultModeLocked()
	} else if err := table.loadHeader(file); err != nil {
		file.Close()
		return nil, err
	}
	table.loaded = true
	if env.tracker != nil {
		env.tracker.OnPairTableOpen(table)
	}
	return table, nil
}

func pairDenseFileBytes(branchCount int) int64 {
	return int64(PairHeaderSize) + int64(branchCount)*int64(PairEntrySize)
}

// pairListEligible: the LIST container only pays off when the dense array would
// exceed the byte budget. A 1-byte-stride node is 2,828 B — already inside a
// single 4 KiB filesystem block — so in a file of its own listing it saves no
// space and only adds search cost; such nodes are dense from creation.
// Effectively this scopes LIST mode to wide (2-byte-stride) nodes.
func pairListEligible(branchCount int, adaptive bool, listMaxBytes int) bool {
	return adaptive && pairDenseFileBytes(branchCount) > int64(listMaxBytes)
}

// pairNodeFileOptions sono le opzioni di un nodo con file proprio. Only nodes
// that start dense reserve the array up front; LIST nodes grow on demand.
func pairNodeFileOptions(branchCount int, listEligible bool) ManagedFileOptions {
	opts := ManagedFileOptions{
		CacheEnabled:     true,
		FlushInterval:    25 * time.Millisecond,
		SectorSize:       defaultSectorSize,
		MaxCachedSectors: 128,
	}
	if !listEligible {
		opts.PreallocateSize = pairDenseFileBytes(branchCount)
	}
	return opts
}

// loadHeader reads the self-describing node header, normally once at open time. The
// in-memory mode/count then persist across fd eviction/reopen (only the backing
// *ManagedFile is released, never this struct). A file with no valid header
// (freshly created, possibly zero-preallocated) is treated as an empty node in
// the database's default mode; the header is materialised on the first write.
func (t *PairTable) loadHeader(file *ManagedFile) error {
	hdr := make([]byte, PairHeaderSize)
	if err := file.readThrough(hdr, 0); err != nil {
		return err
	}
	if string(hdr[0:4]) == PairFileMagic {
		t.mode = hdr[5]
		if kw := int(hdr[6]); kw > 0 {
			t.keyWidth = kw
		}
		t.count = binary.BigEndian.Uint32(hdr[8:12])
		return nil
	}
	t.setDefaultModeLocked()
	return nil
}

func (t *PairTable) setDefaultModeLocked() {
	if t.listEligible {
		t.mode = PairModeList
	} else {
		t.mode = PairModeDense
	}
	t.count = 0
}

func (t *PairTable) encodeHeaderLocked(count uint32) []byte {
	hdr := make([]byte, PairHeaderSize, PairHeaderSize+defaultPairListMaxBytes/4)
	copy(hdr[0:4], PairFileMagic)
	hdr[4] = PairFormatVersion
	hdr[5] = t.mode
	hdr[6] = byte(t.keyWidth)
	binary.BigEndian.PutUint32(hdr[8:12], count)
	return hdr
}

// listCapacityLocked is the entry count at which a LIST node densifies. The byte
// budget (listMaxBytes) is the primary bound; listMaxFillPercent is an optional
// extra cap expressed as a percentage of branch capacity, disabled by default.
func (t *PairTable) listCapacityLocked() int {
	return pairListCapacity(t.span, t.keyWidth, t.listMaxBytes, t.listMaxFillPercent, t.env.pack != nil)
}

func pairListCapacity(span, keyWidth, listMaxBytes, listMaxFillPercent int, packed bool) int {
	recSize := keyWidth + PairEntrySize
	capv := listMaxBytes / recSize
	if listMaxFillPercent > 0 {
		if byFill := span * listMaxFillPercent / 100; byFill < capv {
			capv = byFill
		}
	}
	if packed {
		largest := pairPackBodyCapacity(pairPackClassLarge) / recSize
		if span <= largest {
			// Tutti i rami possibili entrano in uno slot: un nodo a stride 1
			// non ha mai motivo di prendersi un file.
			return span
		}
		if capv > largest {
			capv = largest
		}
	}
	if capv < 1 {
		capv = 1
	}
	return capv
}

func denseOffset(index uint32) int64 {
	return int64(PairHeaderSize) + int64(index)*int64(PairEntrySize)
}

func (t *PairTable) ensureFile() (*ManagedFile, error) {
	if t == nil {
		return nil, fmt.Errorf("pair table not initialized")
	}
	t.fileMu.Lock()
	defer t.fileMu.Unlock()
	if t.file != nil {
		return t.file, nil
	}
	file, err := NewManagedFile(t.env.manager, t.env.nodePath(t.id), t.env.opts)
	if err != nil {
		return nil, err
	}
	t.file = file
	if t.env.tracker != nil {
		t.env.tracker.OnPairTableOpen(t)
	}
	return t.file, nil
}

// ReleaseFile chiude il file del nodo. La vista in memoria resta valida: un
// nodo sfrattato per i descrittori si continua a leggere senza riaprirlo.
func (t *PairTable) ReleaseFile() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.releaseFileLocked()
}

// tryReleaseFile è ReleaseFile senza attesa, per lo sfratto: chi apre un file
// tiene già il lock del proprio nodo, e due aperture che si sfrattassero a
// vicenda con lock bloccanti si aspetterebbero per sempre.
func (t *PairTable) tryReleaseFile() bool {
	if !t.mu.TryLock() {
		return false
	}
	defer t.mu.Unlock()
	if !t.fileMu.TryLock() {
		return false
	}
	t.fileMu.Unlock()
	t.releaseFileLocked()
	return true
}

func (t *PairTable) releaseFileLocked() {
	t.fileMu.Lock()
	defer t.fileMu.Unlock()
	if t.file != nil {
		t.file.Close()
		t.file = nil
		if t.env.tracker != nil {
			t.env.tracker.OnPairTableClose(t)
		}
	}
}

// snapshot restituisce la vista corrente del nodo, leggendola se serve.
func (t *PairTable) snapshot() (*pairNodeView, error) {
	if v := t.view.Load(); v != nil {
		// Si scrive solo se cambia: su un nodo caldo una store a ogni lettura
		// farebbe rimbalzare la linea di cache fra tutti i core.
		if !t.referenced.Load() {
			t.referenced.Store(true)
		}
		return v, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.loadViewLocked()
}

func (t *PairTable) loadViewLocked() (*pairNodeView, error) {
	if v := t.view.Load(); v != nil {
		return v, nil
	}
	if t.removed {
		return &pairNodeView{keyWidth: t.keyWidth}, nil
	}
	if t.env.pack != nil && !(t.loaded && t.mode == PairModeDense) {
		header, body, err := t.env.pack.load(t.id)
		if err != nil {
			return nil, err
		}
		if header.class != pairPackClassDense {
			if header.keyWidth != 0 {
				t.keyWidth = int(header.keyWidth)
			}
			t.mode, t.count = PairModeList, header.count
			t.class, t.slot, t.loaded = header.class, header.slot, true
			view := &pairNodeView{keyWidth: t.keyWidth, body: body}
			t.publishLocked(view)
			return view, nil
		}
		file, err := t.ensureFile()
		if err != nil {
			return nil, err
		}
		if err := t.loadHeader(file); err != nil {
			return nil, err
		}
		t.mode, t.class, t.slot, t.loaded = PairModeDense, pairPackClassPrimary, 0, true
	}
	if !t.loaded {
		file, err := t.ensureFile()
		if err != nil {
			return nil, err
		}
		if err := t.loadHeader(file); err != nil {
			return nil, err
		}
		t.loaded = true
	}
	if t.mode == PairModeDense {
		view := newPairDenseView(t.span)
		t.publishLocked(view)
		return view, nil
	}
	view := &pairNodeView{keyWidth: t.keyWidth}
	if t.count > 0 {
		file, err := t.ensureFile()
		if err != nil {
			return nil, err
		}
		view.body = make([]byte, int(t.count)*(t.keyWidth+PairEntrySize))
		if err := file.readThrough(view.body, PairHeaderSize); err != nil {
			return nil, err
		}
	}
	t.publishLocked(view)
	return view, nil
}

// publishLocked rende visibile una vista e ne addebita la dimensione.
func (t *PairTable) publishLocked(view *pairNodeView) {
	t.view.Store(view)
	t.referenced.Store(true)
	t.accountLocked(view.size())
}

func (t *PairTable) accountLocked(size int64) {
	delta := size - t.viewBytes
	t.viewBytes = size
	if delta != 0 {
		t.env.views.charge(delta)
	}
}

// dropView scarta la copia in memoria se nessuno sta lavorando sul nodo.
func (t *PairTable) dropView() {
	if !t.mu.TryLock() {
		return
	}
	defer t.mu.Unlock()
	t.view.Store(nil)
	t.accountLocked(0)
}

// densePage restituisce un tratto di un nodo DENSE, leggendolo se manca.
func (t *PairTable) densePage(view *pairNodeView, at int) (*pairDensePage, error) {
	if page := view.pages[at].Load(); page != nil {
		return page, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.densePageLocked(view, at)
}

func (t *PairTable) densePageLocked(view *pairNodeView, at int) (*pairDensePage, error) {
	if page := view.pages[at].Load(); page != nil {
		return page, nil
	}
	page := emptyPairDensePage
	if t.env.pack != nil && !t.removed && !(t.loaded && t.mode == PairModeDense) {
		// La vista è di prima della conversione al contenitore condiviso: il
		// file da cui leggeva può non esserci più, il nodo sì.
		current, err := t.loadViewLocked()
		if err != nil {
			return nil, err
		}
		if !current.dense() {
			page := densePageFromList(current, at)
			view.pages[at].Store(page)
			return page, nil
		}
	}
	if !t.removed {
		file, err := t.ensureFile()
		if err != nil {
			return nil, err
		}
		// L'ultima pagina può sporgere oltre lo span: lì il file è vuoto e si
		// legge zero.
		fresh := new(pairDensePage)
		if err := file.readThrough(fresh[:], denseOffset(uint32(at)<<pairDensePageShift)); err != nil {
			return nil, err
		}
		if *fresh != *emptyPairDensePage {
			page = fresh
		}
	}
	view.pages[at].Store(page)
	if page != emptyPairDensePage && t.view.Load() == view {
		t.accountLocked(t.viewBytes + pairDensePageBytes)
	}
	return page, nil
}

// sharedEntry restituisce l'entry di un ramo senza copiarla: punta nella vista
// condivisa e non va modificata. Un ramo assente è un'entry di zeri.
func (t *PairTable) sharedEntry(branchIndex uint32) ([]byte, error) {
	view, err := t.snapshot()
	if err != nil {
		return nil, err
	}
	return t.viewEntry(view, branchIndex)
}

func (t *PairTable) viewEntry(view *pairNodeView, branchIndex uint32) ([]byte, error) {
	if view.dense() {
		at := int(branchIndex >> pairDensePageShift)
		if at >= len(view.pages) {
			return emptyPairEntry, nil
		}
		page, err := t.densePage(view, at)
		if err != nil {
			return nil, err
		}
		return densePageEntry(page, branchIndex), nil
	}
	if pos, found := view.search(branchIndex); found {
		_, entry := view.record(pos)
		return entry, nil
	}
	return emptyPairEntry, nil
}

// ReadEntry returns the 11-byte entry for a branch index, as a copy the caller
// owns. A missing/empty branch yields a zero-filled entry (never io.EOF),
// matching the legacy dense semantics callers rely on.
func (t *PairTable) ReadEntry(branchIndex uint32) ([]byte, error) {
	entry, err := t.sharedEntry(branchIndex)
	if err != nil {
		return nil, err
	}
	return append(make([]byte, 0, PairEntrySize), entry...), nil
}

func (t *PairTable) WriteEntry(branchIndex uint32, entry []byte) error {
	if len(entry) < PairEntrySize {
		return fmt.Errorf("pair entry too short: %d", len(entry))
	}
	if int(branchIndex) >= t.span {
		return fmt.Errorf("pair branch out of range: %d", branchIndex)
	}
	entry = entry[:PairEntrySize]
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.removed {
		return fmt.Errorf("pair table %d was deleted", t.id)
	}
	t.env.touch(t.id)
	view, err := t.loadViewLocked()
	if err != nil {
		return err
	}
	if view.dense() {
		err = t.writeDenseLocked(view, branchIndex, entry)
	} else {
		err = t.writeListLocked(view, branchIndex, entry)
	}
	if err != nil {
		// Il file può essere a metà strada: la prossima lettura riparte da lì
		// invece che da una vista di cui non siamo più sicuri.
		t.view.Store(nil)
		t.loaded = false
		t.accountLocked(0)
	}
	return err
}

func (t *PairTable) writeDenseLocked(view *pairNodeView, index uint32, entry []byte) error {
	at := int(index >> pairDensePageShift)
	page, err := t.densePageLocked(view, at)
	if err != nil {
		return err
	}
	old := densePageEntry(page, index)
	if bytes.Equal(old, entry) {
		return nil
	}
	file, err := t.ensureFile()
	if err != nil {
		return err
	}
	if _, err := file.WriteAt(entry, denseOffset(index)); err != nil {
		return err
	}
	count := t.count
	if entryIsEmpty(old) && !entryIsEmpty(entry) {
		count++
	} else if !entryIsEmpty(old) && entryIsEmpty(entry) && count > 0 {
		count--
	}
	if count != t.count {
		if _, err := file.WriteAt(t.encodeHeaderLocked(count), 0); err != nil {
			return err
		}
		t.count = count
	}
	next := new(pairDensePage)
	*next = *page
	copy(densePageEntry(next, index), entry)
	view.pages[at].Store(next)
	if page == emptyPairDensePage {
		t.accountLocked(t.viewBytes + pairDensePageBytes)
	}
	return nil
}

// fill scrive un nodo ancora vuoto tutto in una volta, direttamente nel contenitore
// in cui resterà: un ramo alla volta crescerebbe attraverso gli slot più piccoli,
// lasciandoseli dietro. body è un corpo LIST ordinato. Lo usa solo
// pairTrieBuilder, su un database che nessun altro legge.
func (t *PairTable) fill(body []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	view, err := t.loadViewLocked()
	if err != nil {
		return err
	}
	full := &pairNodeView{keyWidth: t.keyWidth, body: body}
	records := full.records()
	switch {
	case view.dense():
		for i := 0; i < records; i++ {
			index, entry := full.record(i)
			if err := t.writeDenseLocked(t.view.Load(), index, entry); err != nil {
				return err
			}
		}
		return nil
	case records > t.listCapacityLocked():
		index, entry := full.record(records - 1)
		full.body = body[:(records-1)*(t.keyWidth+PairEntrySize)]
		return t.densifyLocked(full, index, entry)
	}
	if err := t.persistListLocked(view, body, 0); err != nil {
		return err
	}
	t.count = uint32(records)
	t.publishLocked(full)
	return nil
}

func (t *PairTable) writeListLocked(view *pairNodeView, index uint32, entry []byte) error {
	recSize := t.keyWidth + PairEntrySize
	pos, found := view.search(index)
	at := pos * recSize
	var body []byte
	switch {
	case found && entryIsEmpty(entry):
		// Delete: drop the record. Trailing bytes beyond the new (shorter)
		// body are left on disk but never read (count shrinks).
		body = make([]byte, 0, len(view.body)-recSize)
		body = append(body, view.body[:at]...)
		body = append(body, view.body[at+recSize:]...)
	case found:
		if bytes.Equal(view.body[at+t.keyWidth:at+recSize], entry) {
			return nil
		}
		body = append(make([]byte, 0, len(view.body)), view.body...)
		copy(body[at+t.keyWidth:], entry)
	case entryIsEmpty(entry):
		return nil // deleting a branch that is not present: no-op
	case view.records() >= t.listCapacityLocked():
		return t.densifyLocked(view, index, entry)
	default:
		// Insert the new record in sorted position.
		body = make([]byte, len(view.body)+recSize)
		copy(body, view.body[:at])
		putBranchKeyBytes(body[at:], t.keyWidth, index)
		copy(body[at+t.keyWidth:], entry)
		copy(body[at+recSize:], view.body[at:])
	}
	if err := t.persistListLocked(view, body, pos); err != nil {
		return err
	}
	t.count = uint32(len(body) / recSize)
	t.publishLocked(&pairNodeView{keyWidth: t.keyWidth, body: body})
	return nil
}

// persistListLocked scrive il corpo nuovo di un nodo LIST. Se il numero di
// record è lo stesso è cambiato solo quello in pos.
func (t *PairTable) persistListLocked(view *pairNodeView, body []byte, pos int) error {
	recSize := t.keyWidth + PairEntrySize
	if t.env.pack != nil {
		class, slot, err := t.env.pack.store(t.id, t.class, t.slot, t.keyWidth, body)
		if err != nil {
			return err
		}
		t.class, t.slot = class, slot
		return nil
	}
	file, err := t.ensureFile()
	if err != nil {
		return err
	}
	if len(body) == len(view.body) {
		from := pos * recSize
		_, err := file.WriteAt(body[from:from+recSize], int64(PairHeaderSize+from))
		return err
	}
	// Corpo e intestazione in una scrittura sola: stanno nello stesso settore e
	// separarle lasciava scrivere su disco l'uno senza l'altra.
	_, err = file.WriteAt(append(t.encodeHeaderLocked(uint32(len(body)/recSize)), body...), 0)
	return err
}

// densifyLocked converts a LIST node into a DENSE direct-mapped array, placing
// every existing entry plus the new (index,entry) that triggered the transition.
// In its own file it first clears the region occupied by the LIST body (the only
// place with non-zero bytes), so that unpopulated dense slots read back as zero;
// coming from the shared pack the file is new, and the pack slot turns into a
// marker only once the array is on its way to disk.
func (t *PairTable) densifyLocked(view *pairNodeView, newIndex uint32, newEntry []byte) error {
	if t.env.pack != nil {
		// Un residuo di una conversione interrotta non deve riaffiorare fra gli
		// zeri del nodo nuovo, e un handle rimasto da un tentativo fallito
		// scriverebbe nel file appena cancellato.
		t.releaseFileLocked()
		if err := os.Remove(t.env.nodePath(t.id)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	file, err := t.ensureFile()
	if err != nil {
		return err
	}
	if t.env.pack == nil && len(view.body) > 0 {
		if _, err := file.WriteAt(make([]byte, len(view.body)), PairHeaderSize); err != nil {
			return err
		}
	}
	next := newPairDenseView(t.span)
	for i := range next.pages {
		next.pages[i].Store(emptyPairDensePage)
	}
	place := func(index uint32, entry []byte) error {
		slot := &next.pages[index>>pairDensePageShift]
		page := slot.Load()
		if page == emptyPairDensePage {
			page = new(pairDensePage)
			slot.Store(page)
		}
		copy(densePageEntry(page, index), entry)
		_, err := file.WriteAt(entry, denseOffset(index))
		return err
	}
	records := view.records()
	for i := 0; i < records; i++ {
		if err := place(view.record(i)); err != nil {
			return err
		}
	}
	if err := place(newIndex, newEntry); err != nil {
		return err
	}
	t.mode = PairModeDense
	if _, err := file.WriteAt(t.encodeHeaderLocked(uint32(records+1)), 0); err != nil {
		return err
	}
	if t.env.pack != nil {
		file.flushDirtySectors()
		if err := t.env.pack.markDense(t.id, t.class, t.slot, t.keyWidth); err != nil {
			return err
		}
		t.class, t.slot = pairPackClassPrimary, 0
	}
	t.count = uint32(records + 1)
	t.publishLocked(next)
	return nil
}

// eachEntry passa a fn i rami popolati in ordine di indice, finché restituisce
// true. L'entry è condivisa e in sola lettura.
func (t *PairTable) eachEntry(fn func(index uint32, entry []byte) bool) error {
	view, err := t.snapshot()
	if err != nil {
		return err
	}
	return t.eachViewEntry(view, 0, uint32(t.span), fn)
}

// eachViewEntry è eachEntry sui soli rami [from, to) di una vista già presa.
func (t *PairTable) eachViewEntry(view *pairNodeView, from, to uint32, fn func(index uint32, entry []byte) bool) error {
	if from >= to {
		return nil
	}
	if !view.dense() {
		start := 0
		if from > 0 {
			start, _ = view.search(from)
		}
		for i, n := start, view.records(); i < n; i++ {
			index, entry := view.record(i)
			if index >= to {
				return nil
			}
			if !entryIsEmpty(entry) && !fn(index, entry) {
				return nil
			}
		}
		return nil
	}
	for at := int(from >> pairDensePageShift); at < len(view.pages) && uint32(at)<<pairDensePageShift < to; at++ {
		page, err := t.densePage(view, at)
		if err != nil {
			return err
		}
		if page == emptyPairDensePage {
			continue
		}
		base := uint32(at) << pairDensePageShift
		for index := max(from, base); index < min(to, base+pairDensePageEntries); index++ {
			if entry := densePageEntry(page, index); !entryIsEmpty(entry) && !fn(index, entry) {
				return nil
			}
		}
	}
	return nil
}

// PopulatedBranchIndices returns, in ascending branch-index order, the indices of
// all non-empty entries. Enumeration callers iterate these instead of scanning
// the full [0,span) range, making a scan O(populated) rather than O(capacity).
func (t *PairTable) PopulatedBranchIndices() ([]uint32, error) {
	var out []uint32
	err := t.eachEntry(func(index uint32, _ []byte) bool {
		out = append(out, index)
		return true
	})
	return out, err
}

// SinglePopulatedBranch returns the sole populated branch index when the node has
// exactly one, and ok=false otherwise (zero or more than one).
//
// The entry count settles the common "this node still has several children" case
// without looking at the entries — important because the delete path calls it on
// every collapse check — and the walk stops at the second populated entry.
func (t *PairTable) SinglePopulatedBranch() (uint32, bool, error) {
	if _, err := t.snapshot(); err != nil {
		return 0, false, err
	}
	t.mu.RLock()
	count := t.count
	t.mu.RUnlock()
	if count != 1 {
		return 0, false, nil
	}
	var index uint32
	seen := 0
	err := t.eachEntry(func(candidate uint32, _ []byte) bool {
		index = candidate
		seen++
		return seen < 2
	})
	if err != nil || seen != 1 {
		return 0, false, err
	}
	return index, true, nil
}

// IsEmpty reports whether the node holds no populated entries.
func (t *PairTable) IsEmpty() (bool, error) {
	if _, err := t.snapshot(); err != nil {
		return false, err
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.count == 0, nil
}

func (t *PairTable) Close() {
	t.ReleaseFile()
}

// settle porta il nodo al sistema operativo, senza fsync. Serve prima di
// cancellare ciò a cui il nodo portava fino a un attimo fa.
func (t *PairTable) settle() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.env.pack != nil && t.mode != PairModeDense {
		return t.env.pack.settleSlot(t.class, t.packSlotLocked(), int(pairPackSlotSize[t.class]))
	}
	file, err := t.ensureFile()
	if err != nil {
		return err
	}
	file.flushDirtySectors()
	return nil
}

func (t *PairTable) packSlotLocked() uint32 {
	if t.class == pairPackClassPrimary {
		return t.id
	}
	return t.slot
}

// remove cancella il nodo dal disco. Chi lo sta ancora leggendo lo vede vuoto.
func (t *PairTable) remove() error {
	if t.env.pack != nil {
		// La posizione nel contenitore serve per restituirne lo slot.
		if _, err := t.snapshot(); err != nil {
			return err
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.env.touch(t.id)
	t.releaseFileLocked()
	dense := t.mode == PairModeDense
	t.removed, t.count = true, 0
	t.view.Store(nil)
	t.accountLocked(0)
	if t.env.pack != nil {
		if err := t.env.pack.remove(t.id, t.class, t.slot); err != nil {
			return err
		}
		if !dense {
			return nil
		}
	}
	return os.Remove(t.env.nodePath(t.id))
}

func (t *PairTable) BranchCount() int {
	if t == nil {
		return 0
	}
	if t.span <= 0 {
		return 0
	}
	return t.span
}
