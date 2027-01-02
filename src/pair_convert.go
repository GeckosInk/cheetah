// pair_convert.go
//
// PAIR_PACK: porta un database con un file per nodo del trie al contenitore
// condiviso (pair_pack.go), sul posto e a server acceso.
//
// I file vecchi restano la verità fino a un solo istante, il rename di
// format.dat. Prima si copia: i nodi scritti nel frattempo si annotano e si
// ricopiano, e solo gli ultimi con le scritture ferme. Le letture non si
// fermano mai. Un'interruzione prima del rename lascia il database com'era e un
// contenitore da buttare; dopo, resta solo da cancellare file ormai inutili.
//
// Non compatta niente: ID dei nodi, valori e jump restano dove sono.
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// convert.dat c'è dall'inizio della copia all'ultimo file cancellato: è ciò
	// che dice alla prossima apertura che c'è qualcosa da finire.
	pairConvertMarkerFile  = "convert.dat"
	pairConvertMarkerMagic = "CHPV"

	pairConvertChunk = 256
	// Sotto questa soglia i nodi toccati si ricopiano a scritture ferme. I
	// passaggi hanno un tetto, o un carico che scrive più in fretta di quanto si
	// copi rimanderebbe la fine all'infinito.
	pairConvertFinalNodes = 1024
	pairConvertMaxPasses  = 8
)

var (
	errPairConvertRunning = errors.New("conversion_running")
)

type pairConvertResult struct {
	converted bool // falso se il database era già nel contenitore
	nodes     int
	ownFile   int  // nodi DENSE, che un file proprio lo tengono
	removed   int  // file vecchi cancellati
	leftover  bool // la cancellazione non è finita: riprende alla prossima apertura
	pause     time.Duration
	elapsed   time.Duration
}

type pairConverter struct {
	db       *Database
	old      *pairNodeEnv
	pack     *pairPackStore
	span     int
	keyWidth int
	capacity int // record oltre i quali un nodo resta in un file proprio
	workers  int
}

// convertPairNodes esegue la conversione e ritorna quando anche i file vecchi
// sono spariti. progress può essere nil.
func (db *Database) convertPairNodes(progress func(done, total int)) (pairConvertResult, error) {
	var res pairConvertResult
	if db.pairNodes.Load().pack != nil {
		return res, nil
	}
	if !db.convertMu.TryLock() {
		return res, errPairConvertRunning
	}
	defer db.convertMu.Unlock()
	if db.closing.Load() {
		return res, errDatabaseClosing
	}
	old := db.pairNodes.Load()
	if old.pack != nil {
		return res, nil
	}
	if progress == nil {
		progress = func(int, int) {}
	}
	started := time.Now()

	marker := filepath.Join(db.pairDir, pairConvertMarkerFile)
	if err := removePairPackFiles(db.pairDir); err != nil {
		return res, err
	}
	if err := writeFileDurable(marker, []byte(pairConvertMarkerMagic)); err != nil {
		return res, err
	}
	pack, err := openPairPackStore(db.fileManager, db.pairDir, db.flushJumps)
	if err != nil {
		return res, err
	}
	span := db.branchCodec.branchCount
	c := &pairConverter{
		db:       db,
		old:      old,
		pack:     pack,
		span:     span,
		keyWidth: branchKeyWidth(span),
		capacity: pairListCapacity(span, branchKeyWidth(span), db.pairListMaxBytes, db.pairListMaxFillPct, true),
		workers:  max(1, runtime.NumCPU()),
	}

	if err := c.run(&res, progress); err != nil {
		c.abort(marker)
		return res, err
	}
	res.converted = true

	// Il database è già convertito: file vecchi che restano sono spazio perso, non
	// un fallimento.
	res.removed, res.ownFile, err = db.sweepPairFiles(func(done, total int) {
		progress(res.nodes+done, res.nodes+total)
	})
	if err != nil {
		res.leftover = true
		logErrorf("Removing converted pair files of %s: %v", db.name, err)
	}
	res.elapsed = time.Since(started)
	return res, nil
}

// run copia i nodi e fa il commit. Un errore vuol dire commit non avvenuto.
func (c *pairConverter) run(res *pairConvertResult, progress func(done, total int)) error {
	// Prima si comincia ad annotare, poi si elenca: un nodo nato fra le due cose
	// è nell'elenco o fra gli annotati, mai in nessuno dei due.
	c.takeTouched()
	ids, err := listPairNodeFiles(c.db.pairDir)
	if err != nil {
		return err
	}
	res.nodes = len(ids)
	var done atomic.Int64
	if err := c.copyNodes(ids, false, func(n int) {
		progress(int(done.Add(int64(n))), 2*len(ids))
	}); err != nil {
		return err
	}
	var pending []uint32
	for pass := 0; pass < pairConvertMaxPasses; pass++ {
		pending = c.takeTouched()
		if len(pending) <= pairConvertFinalNodes {
			break
		}
		if err := c.copyNodes(pending, false, nil); err != nil {
			return err
		}
		pending = nil
	}
	// L'fsync grosso si paga qui, con il server che scrive ancora.
	if err := c.pack.persist(); err != nil {
		return err
	}

	c.db.pairMutationMu.Lock()
	defer c.db.pairMutationMu.Unlock()
	if c.db.closing.Load() {
		return errDatabaseClosing
	}
	paused := time.Now()
	for id := range c.old.touched {
		pending = append(pending, id)
	}
	slices.Sort(pending)
	if err := c.copyNodes(slices.Compact(pending), true, nil); err != nil {
		return err
	}
	if err := c.commitLocked(); err != nil {
		return err
	}
	res.pause = time.Since(paused)
	return nil
}

func (c *pairConverter) commitLocked() error {
	if err := c.pack.persist(); err != nil {
		return err
	}
	db := c.db
	format := pairFormat{
		stride:         c.keyStride(),
		adaptive:       true,
		packed:         true,
		listMaxBytes:   db.pairListMaxBytes,
		listMaxFillPct: db.pairListMaxFillPct,
	}
	if err := writeFileDurable(pairFormatPath(db.pairDir), encodePairFormat(format)); err != nil {
		return err
	}

	// Da qui vale il contenitore. Prima l'ambiente per i nodi che si apriranno,
	// poi quelli già aperti, uno alla volta: chi legge un nodo non ancora
	// passato trova il suo file, che è ancora lì e non è cambiato.
	env := &pairNodeEnv{
		manager: c.old.manager,
		tracker: c.old.tracker,
		dir:     c.old.dir,
		opts:    pairNodeFileOptions(c.span, pairListEligible(c.span, true, db.pairListMaxBytes), db.flushJumps),
		pack:    c.pack,
		views:   c.old.views,
	}
	db.mu.Lock()
	db.adaptivePairs = true
	db.pairNodes.Store(env)
	db.mu.Unlock()
	db.pairTables.each(func(_ uint32, table *PairTable) { table.moveToPack(env) })
	c.old.touched = nil

	db.settingsMu.Lock()
	db.settings.AdaptivePairIndex, db.settings.PackedPairNodes = true, true
	db.settingsMu.Unlock()
	return nil
}

func (c *pairConverter) keyStride() int { return c.db.branchCodec.chunkBytes }

// abort riporta tutto a prima della copia.
func (c *pairConverter) abort(marker string) {
	c.db.pairMutationMu.Lock()
	c.old.touched = nil
	c.db.pairMutationMu.Unlock()
	c.pack.eachSegment(func(file *ManagedFile) error {
		file.discard()
		return nil
	})
	if err := removePairPackFiles(c.db.pairDir); err != nil {
		logErrorf("pair conversion of %s: leftover files: %v", c.db.name, err)
		return // il marcatore resta: ci riprova la prossima apertura
	}
	if err := os.Remove(marker); err != nil {
		logErrorf("pair conversion of %s: %v", c.db.name, err)
	}
}

// takeTouched consegna i nodi annotati finora e riparte da zero.
func (c *pairConverter) takeTouched() []uint32 {
	c.db.pairMutationMu.Lock()
	taken := c.old.touched
	c.old.touched = make(map[uint32]struct{})
	c.db.pairMutationMu.Unlock()
	ids := make([]uint32, 0, len(taken))
	for id := range taken {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (c *pairConverter) copyNodes(ids []uint32, locked bool, progress func(n int)) error {
	workers := c.workers
	if monitor := c.db.resources; monitor != nil {
		if n := monitor.RecommendedWorkers(len(ids)); n > 0 {
			workers = min(workers, n)
		}
	}
	workers = min(workers, (len(ids)+pairConvertChunk-1)/pairConvertChunk)
	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		firstMu  sync.Mutex
		firstErr error
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reader := pairNodeReader{span: c.span, keyWidth: c.keyWidth, narrow: !pairListEligible(c.span, c.db.adaptivePairs, c.db.pairListMaxBytes)}
			for {
				from := int(next.Add(pairConvertChunk)) - pairConvertChunk
				if from >= len(ids) {
					return
				}
				chunk := ids[from:min(from+pairConvertChunk, len(ids))]
				err := c.copyChunk(&reader, chunk, locked)
				if err != nil {
					firstMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					firstMu.Unlock()
					next.Store(int64(len(ids)))
					return
				}
				if progress != nil {
					progress(len(chunk))
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (c *pairConverter) copyChunk(reader *pairNodeReader, ids []uint32, locked bool) error {
	if !locked && c.db.closing.Load() {
		return errDatabaseClosing
	}
	for _, id := range ids {
		err := c.copyNode(reader, id)
		if err == nil {
			continue
		}
		if locked {
			return fmt.Errorf("pair_node_%x:%w", id, err)
		}
		// Letto mentre qualcuno lo scriveva, forse: si rilegge a scritture ferme,
		// e lì un errore è un errore.
		c.db.pairMutationMu.Lock()
		c.old.touch(id)
		c.db.pairMutationMu.Unlock()
	}
	return nil
}

func (c *pairConverter) copyNode(reader *pairNodeReader, id uint32) error {
	node, err := c.db.readOwnPairNode(reader, id)
	if err != nil {
		return err
	}
	header, stored, err := c.pack.header(id)
	if err != nil {
		return err
	}
	switch {
	case node.gone:
		if stored {
			return c.pack.remove(id, header.class, header.slot)
		}
		return nil
	case header.class == pairPackClassDense:
		// Il file del nodo resta il suo, scritture successive comprese.
		return nil
	case len(node.body) == 0 && !stored:
		return nil // un nodo assente si legge vuoto
	case len(node.body)/(c.keyWidth+PairEntrySize) <= c.capacity:
		_, _, err := c.pack.store(id, header.class, header.slot, c.keyWidth, node.body)
		return err
	}
	if !node.dense {
		if err := c.db.densifyOwnPairFile(id); err != nil {
			return err
		}
	}
	return c.pack.markDense(id, header.class, header.slot, c.keyWidth)
}

// --- lettura dei nodi vecchi -------------------------------------------------

type ownPairNode struct {
	body  []byte // record LIST dei rami popolati
	dense bool   // il file è un array diretto
	gone  bool
}

// pairNodeReader legge un nodo dal suo file con le regole di loadHeader. Il
// buffer è riusato, quindi un reader appartiene a una goroutine sola.
type pairNodeReader struct {
	span     int
	keyWidth int
	narrow   bool // un file senza intestazione è un array, non una lista
	buf      []byte
}

func (r *pairNodeReader) read(readAt func(p []byte, off int64) error) (ownPairNode, error) {
	const first = defaultSectorSize
	if len(r.buf) < first {
		r.buf = make([]byte, first)
	}
	if err := readAt(r.buf[:first], 0); err != nil {
		return ownPairNode{}, err
	}
	dense, records := r.narrow, 0
	if string(r.buf[:4]) == PairFileMagic {
		dense = r.buf[5] == PairModeDense
		records = int(binary.BigEndian.Uint32(r.buf[8:12]))
		if width := int(r.buf[6]); width != 0 && width != r.keyWidth {
			return ownPairNode{}, fmt.Errorf("corrupt_pair_node: key width %d", width)
		}
	}
	keyWidth := r.keyWidth
	if dense {
		keyWidth, records = 0, r.span
	}
	if records > r.span {
		return ownPairNode{}, fmt.Errorf("corrupt_pair_node: %d records", records)
	}
	size := keyWidth + PairEntrySize
	if need := PairHeaderSize + records*size; need > first {
		if len(r.buf) < need {
			r.buf = append(make([]byte, 0, need), r.buf[:first]...)[:need]
		}
		if err := readAt(r.buf[first:need], first); err != nil {
			return ownPairNode{}, err
		}
	}
	node := ownPairNode{dense: dense}
	raw := r.buf[PairHeaderSize:]
	last := -1
	for i := range records {
		record := raw[i*size : (i+1)*size]
		if entryIsEmpty(record[keyWidth:]) {
			continue
		}
		index := i
		if !dense {
			index = int(decodeBranchKeyBytes(record, keyWidth))
		}
		if index <= last || index >= r.span {
			return ownPairNode{}, fmt.Errorf("corrupt_pair_node: branch %d after %d", index, last)
		}
		last = index
		var key [4]byte
		putBranchKeyBytes(key[:], r.keyWidth, uint32(index))
		node.body = append(append(node.body, key[:r.keyWidth]...), record[keyWidth:]...)
	}
	return node, nil
}

func (r *pairNodeReader) readPath(path string) (ownPairNode, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return ownPairNode{gone: true}, nil
	}
	if err != nil {
		return ownPairNode{}, err
	}
	defer file.Close()
	return r.read(func(p []byte, off int64) error {
		n, err := file.ReadAt(p, off)
		if err == io.EOF {
			err = nil
		}
		clear(p[n:])
		return err
	})
}

// readOwnPairNode legge un nodo che ha un file proprio. Se in questo processo
// non l'ha aperto nessuno, il disco dice tutto e si legge senza farlo entrare
// fra le tabelle: su un database grande sarebbero centinaia di migliaia.
func (db *Database) readOwnPairNode(r *pairNodeReader, id uint32) (ownPairNode, error) {
	table := db.pairTables.load(id)
	if table == nil {
		return r.readPath(db.pairNodes.Load().nodePath(id))
	}
	table.mu.Lock()
	defer table.mu.Unlock()
	if table.removed {
		return ownPairNode{gone: true}, nil
	}
	if view := table.view.Load(); view != nil && !view.dense() {
		return ownPairNode{body: view.body}, nil
	}
	if table.file != nil {
		return r.read(table.file.readThrough)
	}
	return r.readPath(table.env.nodePath(id))
}

// densifyOwnPairFile riscrive come array diretto un nodo LIST troppo lungo per
// uno slot, nel suo file e con un rename: capita già con i valori predefiniti,
// perché una lista in un file proprio arrivava a 292 record e lo slot più grande
// ne tiene 291. Per il formato vecchio è una densificazione qualunque, quindi
// può restare anche se la conversione non arriva in fondo.
func (db *Database) densifyOwnPairFile(id uint32) error {
	table, err := db.getPairTable(id)
	if err != nil {
		return err
	}
	table.mu.Lock()
	defer table.mu.Unlock()
	if table.removed {
		return nil
	}
	view, err := table.loadViewLocked()
	if err != nil || view.dense() {
		return err
	}
	table.releaseFileLocked()
	table.mode = PairModeDense
	image := make([]byte, pairDenseFileBytes(table.span))
	copy(image, table.encodeHeaderLocked(uint32(view.records())))
	for i := range view.records() {
		index, entry := view.record(i)
		copy(image[denseOffset(index):], entry)
	}
	err = writeFileDurable(table.env.nodePath(id), image)
	table.view.Store(nil)
	table.loaded = false
	table.accountLocked(0)
	return err
}

// moveToPack passa al contenitore condiviso un nodo già aperto. Il contenuto è
// lo stesso, cambia solo da dove si rilegge.
func (t *PairTable) moveToPack(env *pairNodeEnv) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.env == env {
		return
	}
	header, _, err := env.pack.header(t.id)
	keepsFile := err == nil && header.class == pairPackClassDense
	if keepsFile || err != nil {
		t.releaseFileLocked()
	} else {
		t.discardFileLocked()
	}
	t.env = env
	t.listEligible = true
	t.view.Store(nil)
	t.accountLocked(0)
	t.mode, t.count, t.class, t.slot, t.loaded = PairModeList, 0, pairPackClassPrimary, 0, false
}

// discardFileLocked è releaseFileLocked per un file che sta per sparire: niente
// scarico, niente fsync, che su decine di migliaia di nodi aperti terrebbero
// ferme le scritture per minuti.
func (t *PairTable) discardFileLocked() {
	t.fileMu.Lock()
	defer t.fileMu.Unlock()
	if t.file == nil {
		return
	}
	t.file.discard()
	t.file = nil
	if t.env.tracker != nil {
		t.env.tracker.OnPairTableClose(t)
	}
}

// --- file vecchi e ripresa ---------------------------------------------------

func listPairNodeFiles(dir string) ([]uint32, error) {
	handle, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer handle.Close()
	names, err := handle.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	ids := make([]uint32, 0, len(names))
	for _, name := range names {
		hex, ok := strings.CutSuffix(name, ".table")
		if !ok {
			continue
		}
		id, err := strconv.ParseUint(hex, 16, 32)
		if err != nil || strconv.FormatUint(id, 16) != hex {
			continue
		}
		ids = append(ids, uint32(id))
	}
	slices.Sort(ids)
	return ids, nil
}

// sweepPairFiles cancella i file dei nodi che ormai vivono nel contenitore e,
// se arriva in fondo, il marcatore. Va chiamata con convertMu.
func (db *Database) sweepPairFiles(progress func(done, total int)) (removed, kept int, err error) {
	ids, err := listPairNodeFiles(db.pairDir)
	if err != nil {
		return 0, 0, err
	}
	for i, id := range ids {
		if i%pairConvertChunk == 0 {
			if db.closing.Load() {
				return removed, kept, errDatabaseClosing
			}
			if progress != nil {
				progress(i, len(ids))
			}
		}
		ok, err := db.removeStalePairFile(id)
		if err != nil {
			return removed, kept, err
		}
		if ok {
			removed++
		} else {
			kept++
		}
	}
	if progress != nil {
		progress(len(ids), len(ids))
	}
	return removed, kept, os.Remove(filepath.Join(db.pairDir, pairConvertMarkerFile))
}

// removeStalePairFile cancella il file di un nodo se il contenitore non dice che
// è suo. Il lock del nodo — o, se nessuno l'ha aperto, quello che serve per
// aprirlo — tiene fuori una densificazione che stia creando il file nuovo.
func (db *Database) removeStalePairFile(id uint32) (bool, error) {
	env := db.pairNodes.Load()
	db.mu.Lock()
	if table := db.pairTables.load(id); table != nil {
		db.mu.Unlock()
		table.mu.Lock()
		defer table.mu.Unlock()
	} else {
		defer db.mu.Unlock()
	}
	header, _, err := env.pack.header(id)
	if err != nil || header.class == pairPackClassDense {
		return false, err
	}
	path := env.nodePath(id)
	db.fileManager.files.Delete(path)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return false, err
	}
	return true, nil
}

// recoverPairConversion rimette ordine dopo una conversione interrotta. Dice se
// restano file vecchi da cancellare a database aperto.
func recoverPairConversion(pairDir string, packed bool) (bool, error) {
	marker := filepath.Join(pairDir, pairConvertMarkerFile)
	if _, err := os.Stat(marker); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if packed {
		return true, nil
	}
	// Senza commit il contenitore è una copia parziale: la verità è nei file.
	logInfof("Discarding the interrupted pair conversion in %s", pairDir)
	if err := removePairPackFiles(pairDir); err != nil {
		return false, err
	}
	return false, os.Remove(marker)
}

func (db *Database) resumePairSweep() {
	db.convertMu.Lock()
	go func() {
		defer db.convertMu.Unlock()
		removed, _, err := db.sweepPairFiles(nil)
		if err != nil && !errors.Is(err, errDatabaseClosing) {
			logErrorf("Removing converted pair files of %s: %v", db.name, err)
			return
		}
		logInfof("Removed %d converted pair files of %s", removed, db.name)
	}()
}

// removePairPackFiles cancella ciò che una conversione non finita può aver
// lasciato: il contenitore e le riscritture a metà di densifyOwnPairFile.
func removePairPackFiles(pairDir string) error {
	handle, err := os.Open(pairDir)
	if err != nil {
		return err
	}
	names, err := handle.Readdirnames(-1)
	handle.Close()
	if err != nil {
		return err
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "pack") && !strings.HasSuffix(name, ".table.tmp") {
			continue
		}
		if err := os.Remove(filepath.Join(pairDir, name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// --- scritture che devono reggere anche a un blackout ------------------------

// writeFileDurable sostituisce un file in un colpo solo: dopo un'interruzione
// c'è il contenuto di prima o quello nuovo, intero. I blocchi di soli zeri non
// si scrivono: un nodo DENSE appena nato è quasi tutto vuoto.
func writeFileDurable(path string, data []byte) error {
	tmp := path + ".tmp"
	err := func() error {
		file, err := os.Create(tmp)
		if err != nil {
			return err
		}
		defer file.Close()
		if err := file.Truncate(int64(len(data))); err != nil {
			return err
		}
		for off := 0; off < len(data); off += defaultSectorSize {
			block := data[off:min(off+defaultSectorSize, len(data))]
			if len(bytes.Trim(block, "\x00")) == 0 {
				continue
			}
			if _, err := file.WriteAt(block, int64(off)); err != nil {
				return err
			}
		}
		return file.Sync()
	}()
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	// Non tutti i sistemi sanno fare fsync di una directory. A rename avvenuto
	// il file è quello nuovo per chiunque lo legga: non è più un fallimento.
	if err := syncPath(filepath.Dir(path)); err != nil {
		logVerbosef("fsync of %s: %v", filepath.Dir(path), err)
	}
	return nil
}

func syncPath(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

// --- protocollo --------------------------------------------------------------

// microPairPack è PAIR_PACK. Su un database grande dura quanto i suoi file: un
// client con un timeout lo lancia con JOB submit.
func microPairPack(db *Database, args microArgs) (microResponse, error) {
	if args.Target != "" || args.Rest != "" {
		return microFail("pair_pack_takes_no_arguments"), nil
	}
	res, err := db.convertPairNodes(nil)
	if errors.Is(err, errPairConvertRunning) || errors.Is(err, errDatabaseClosing) {
		return microFail(err.Error()), nil
	}
	if err != nil {
		return microFailf("pair_pack_failed:%s", sanitizeJobError(err)), nil
	}
	return microOK(res.fields()...), nil
}

func preparePairPackJob(db *Database, args string) (jobTask, microResponse, error) {
	if strings.TrimSpace(args) != "" {
		return jobTask{}, microFail("pair_pack_takes_no_arguments"), nil
	}
	return jobTask{Run: func(job *microJob) ([]microField, error) {
		res, err := db.convertPairNodes(func(done, total int) { job.setProgress(done, total) })
		return res.fields(), err
	}}, microResponse{}, nil
}

func (res pairConvertResult) fields() []microField {
	return []microField{
		mfi("converted", boolToInt(res.converted)),
		mfi("nodes", res.nodes),
		mfi("own_file", res.ownFile),
		mfi("files_removed", res.removed),
		mfi("cleanup_pending", boolToInt(res.leftover)),
		mfi("write_pause_ms", int(res.pause.Milliseconds())),
		mfi("elapsed_ms", int(res.elapsed.Milliseconds())),
	}
}
