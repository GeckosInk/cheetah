// database_import.go
//
// DB_IMPORT: ricostruisce un database da un file di DB_EXPORT.
//
// Tutto avviene in una cartella che nessun comando può nominare; il database
// compare con un rename, solo dopo che ogni blocco ha passato il suo CRC e i
// totali tornano. I valori si scrivono uno dietro l'altro nelle loro tabelle e il
// trie si costruisce già ordinato (pair_build.go), quindi il risultato non ha
// spazio morto.
package main

import (
	"bufio"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	errExportDamaged   = errors.New("damaged_export_file")
	errExportTruncated = errors.New("truncated_export_file")
	errNotAnExport     = errors.New("not_an_export_file")
)

type importResult struct {
	exportCounts
	source  string // nome del database da cui viene il file
	elapsed time.Duration
}

type importedBlock struct {
	kind uint8
	raw  []byte
}

// databaseImporter consuma i blocchi in ordine e riempie dir.
type databaseImporter struct {
	name      string
	dir       string
	monitor   *ResourceMonitor
	defaults  DatabaseConfig
	overrides DatabaseOverrides
	maxTables int

	last     uint8 // tipo dell'ultimo blocco: possono solo crescere
	info     exportInfo
	settings DatabaseOverrides
	values   *valueFileWriter
	lastKey  uint64
	db       *Database // aperto quando le righe delle chiavi ci sono tutte
	trie     *pairTrieBuilder
	counts   exportCounts
}

// run legge path e lascia in dir un database completo, chiuso e su disco.
func (imp *databaseImporter) run(path string, progress func(done, total int)) (importResult, error) {
	started := time.Now()
	file, err := os.Open(path)
	if err != nil {
		return importResult{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return importResult{}, err
	}
	if err := os.MkdirAll(filepath.Join(imp.dir, "records"), 0755); err != nil {
		return importResult{}, err
	}
	imp.values = &valueFileWriter{dir: imp.dir, sizes: make(map[uint32]*valueFile)}
	defer func() {
		imp.values.abandon()
		if imp.db != nil {
			imp.db.Close()
		}
	}()
	err = runOrdered(exportWorkers(imp.monitor), func(emit func(sealedExportBlock) bool) error {
		return readExportBlocks(bufio.NewReaderSize(file, 1<<20), info.Size(), emit, progress)
	}, openExportBlock, imp.apply)
	if err != nil {
		return importResult{}, err
	}
	db := imp.db
	imp.db = nil
	if err := db.Close(); err != nil {
		return importResult{}, err
	}
	if err := syncTree(imp.dir); err != nil {
		return importResult{}, err
	}
	return importResult{exportCounts: imp.counts, source: imp.info.name, elapsed: time.Since(started)}, nil
}

func (imp *databaseImporter) apply(block importedBlock) error {
	first := imp.last == 0
	if first != (block.kind == exportBlockInfo) || block.kind < imp.last || block.kind > exportBlockEnd {
		return errExportDamaged
	}
	imp.last = block.kind
	switch block.kind {
	case exportBlockInfo:
		var err error
		imp.info, err = decodeExportInfo(block.raw)
		imp.values.format = imp.info.keys
		return err
	case exportBlockFile:
		imp.counts.files++
		return imp.writeFile(block.raw)
	case exportBlockValues:
		return imp.writeValues(block.raw)
	case exportBlockPairs:
		if err := imp.openDatabase(); err != nil {
			return err
		}
		return imp.writePairs(block.raw)
	}
	if err := imp.openDatabase(); err != nil {
		return err
	}
	if err := imp.trie.finish(); err != nil {
		return err
	}
	want, err := decodeExportCounts(block.raw)
	if err != nil {
		return err
	}
	if want != imp.counts {
		return fmt.Errorf("%w: contents do not match the totals", errExportDamaged)
	}
	return nil
}

// writeFile accetta solo i file che un export contiene, e solo se si leggono: il
// nome viene dal file e finisce in un percorso.
func (imp *databaseImporter) writeFile(raw []byte) error {
	name, data, ok := cutUvarintBytes(raw)
	if !ok {
		return errExportDamaged
	}
	path := string(name)
	switch {
	case path == databaseSettingsFile:
		var err error
		imp.settings, err = parseDatabaseSettings(data)
		return err // si riscrive aprendo il database, con gli override del comando
	case path == numericProfileFile:
		if _, err := decodeNumericProfiles(data); err != nil {
			return err
		}
	case strings.HasPrefix(path, "records/") && strings.HasSuffix(path, ".schema"):
		table := strings.TrimSuffix(strings.TrimPrefix(path, "records/"), ".schema")
		if clean, err := validateRecordTableName(table); err != nil || clean != table {
			return fmt.Errorf("unexpected_file_in_export:%q", path)
		}
		if _, err := decodeRecordSchema(table, data); err != nil {
			return err
		}
	case strings.HasPrefix(path, "prediction_") && strings.HasSuffix(path, ".table"):
		if !predictionTableNameIsClean(strings.TrimSuffix(strings.TrimPrefix(path, "prediction_"), ".table")) {
			return fmt.Errorf("unexpected_file_in_export:%q", path)
		}
	default:
		return fmt.Errorf("unexpected_file_in_export:%q", path)
	}
	return os.WriteFile(filepath.Join(imp.dir, filepath.FromSlash(path)), data, 0644)
}

func (imp *databaseImporter) writeValues(raw []byte) error {
	key := uint64(0)
	for len(raw) > 0 {
		delta, n := binary.Uvarint(raw)
		if n <= 0 {
			return errExportDamaged
		}
		payload, rest, ok := cutUvarintBytes(raw[n:])
		if !ok || len(payload) == 0 || len(payload) > maxValueSize {
			return errExportDamaged
		}
		key += delta
		if key <= imp.lastKey {
			return fmt.Errorf("%w: keys out of order", errExportDamaged)
		}
		if err := imp.values.put(key, payload); err != nil {
			return err
		}
		imp.lastKey = key
		imp.counts.values++
		imp.counts.payloadBytes += uint64(len(payload))
		raw = rest
	}
	return nil
}

func (imp *databaseImporter) writePairs(raw []byte) error {
	var key []byte
	for len(raw) > 0 {
		shared, n := binary.Uvarint(raw)
		if n <= 0 || shared > uint64(len(key)) {
			return errExportDamaged
		}
		suffix, rest, ok := cutUvarintBytes(raw[n:])
		if !ok {
			return errExportDamaged
		}
		value, n := binary.Uvarint(rest)
		if n <= 0 {
			return errExportDamaged
		}
		key = append(key[:shared], suffix...)
		if err := imp.trie.add(key, value>>1, value&1 != 0); err != nil {
			return err
		}
		imp.counts.pairs++
		raw = rest[n:]
	}
	return nil
}

// openDatabase chiude le tabelle dei valori e apre il database per costruirne il
// trie. La geometria è quella chiesta dal comando, o dalle impostazioni del
// database, o quella con cui era stato scritto; il formato delle chiavi invece
// non si sceglie, perché le chiavi sono già assegnate.
func (imp *databaseImporter) openDatabase() error {
	if imp.db != nil {
		return nil
	}
	if err := imp.values.close(); err != nil {
		return err
	}
	settings := imp.settings
	settings.ShardedKeySlots, settings.KeySlotBits = nil, nil
	settings = mergeDatabaseOverrides(settings, imp.overrides)
	cfg := mergeDatabaseConfig(imp.defaults, settings)
	keys := imp.info.keys
	if (settings.ShardedKeySlots != nil && cfg.ShardedKeySlots != keys.sharded) ||
		(settings.KeySlotBits != nil && keys.sharded && cfg.KeySlotBits != keys.slotBits) {
		return fmt.Errorf("key_slots_cannot_change: the exported keys use sharded_key_slots=%d key_slot_bits=%d", boolToInt(keys.sharded), keys.slotBits)
	}
	if cfg.ShardedKeySlots != keys.sharded || cfg.KeySlotBits != keys.slotBits {
		settings.ShardedKeySlots, settings.KeySlotBits = ptrBool(keys.sharded), ptrInt(keys.slotBits)
		cfg = mergeDatabaseConfig(imp.defaults, settings)
	}
	if settings.PairIndexBytes == nil {
		cfg.PairIndexBytes = imp.info.stride
	}
	if err := saveDatabaseSettings(filepath.Join(imp.dir, databaseSettingsFile), settings); err != nil {
		return err
	}
	if err := writeKeyFormat(filepath.Join(imp.dir, keyFormatName), keys); err != nil {
		return err
	}
	db, err := NewDatabase(imp.name, imp.dir, imp.monitor, cfg, imp.maxTables)
	if err != nil {
		return err
	}
	imp.db = db
	imp.trie = newPairTrieBuilder(db)
	return nil
}

// --- lettura dei blocchi -----------------------------------------------------

type sealedExportBlock struct {
	header [exportBlockHeaderSize]byte
	data   []byte
}

func readExportBlocks(in io.Reader, size int64, emit func(sealedExportBlock) bool, progress func(done, total int)) error {
	header := make([]byte, exportFileHeaderSize)
	if _, err := io.ReadFull(in, header); err != nil || string(header[:4]) != exportFileMagic {
		return errNotAnExport
	}
	if header[4] != exportFileVersion {
		return fmt.Errorf("unsupported_export_version:%d", header[4])
	}
	left := size - exportFileHeaderSize
	for sequence := uint32(0); ; sequence++ {
		var block sealedExportBlock
		if _, err := io.ReadFull(in, block.header[:]); err != nil {
			return exportReadError(err)
		}
		left -= exportBlockHeaderSize
		length := binary.BigEndian.Uint64(block.header[24:])
		if string(block.header[:4]) != exportBlockMagic || binary.BigEndian.Uint32(block.header[8:]) != sequence {
			return errExportDamaged
		}
		// La lunghezza non è ancora verificata: non può comunque andare oltre il
		// file.
		if length > uint64(max(left, 0)) {
			return errExportTruncated
		}
		block.data = make([]byte, length)
		if _, err := io.ReadFull(in, block.data); err != nil {
			return exportReadError(err)
		}
		left -= int64(length)
		last := block.header[4] == exportBlockEnd
		if !emit(block) {
			return nil
		}
		progress(int(size-left), int(size))
		if last {
			if left != 0 {
				return fmt.Errorf("%w: data after the last block", errExportDamaged)
			}
			return nil
		}
	}
}

func exportReadError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errExportTruncated
	}
	return err
}

// openExportBlock gira sui worker: verifica il CRC e decomprime.
func openExportBlock(block sealedExportBlock) (importedBlock, error) {
	header := block.header[:]
	if exportBlockCRC(header, block.data) != binary.BigEndian.Uint32(header[exportBlockCRCOffset:]) {
		return importedBlock{}, fmt.Errorf("%w: block %d", errExportDamaged, binary.BigEndian.Uint32(header[8:]))
	}
	out := importedBlock{kind: header[4], raw: block.data}
	if header[5]&exportBlockDeflated == 0 {
		return out, nil
	}
	rawLen := binary.BigEndian.Uint64(header[16:])
	// Deflate non va oltre un rapporto di 1032:1. Una lunghezza più grande non
	// viene da un export, e allocarla sarebbe il danno.
	if rawLen > uint64(len(block.data))*1032+64 {
		return importedBlock{}, errExportDamaged
	}
	reader := flate.NewReader(bytes.NewReader(block.data))
	defer reader.Close()
	out.raw = make([]byte, rawLen)
	if _, err := io.ReadFull(reader, out.raw); err != nil {
		return importedBlock{}, errExportDamaged
	}
	if n, err := reader.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		return importedBlock{}, errExportDamaged
	}
	return out, nil
}

func cutUvarintBytes(raw []byte) (data, rest []byte, ok bool) {
	length, n := binary.Uvarint(raw)
	if n <= 0 || length > uint64(len(raw)-n) {
		return nil, nil, false
	}
	end := n + int(length)
	return raw[n:end], raw[end:], true
}

// --- valori ------------------------------------------------------------------

const (
	valueFileBuffer     = 256 << 10
	valueFilesInMemory  = 64 << 20
	keyRowsBuffer       = 1 << 20
	keyRowsMaxHoleBytes = 64 << 10
)

// valueFileWriter scrive le tabelle dei valori e le righe di main_keys di un
// database che nessuno ha ancora aperto: qui i file si toccano direttamente
// perché non c'è un file manager a cui nasconderli. Le dimensioni distinte
// possono essere migliaia, quindi un file resta aperto solo mentre ci si scrive.
type valueFileWriter struct {
	dir      string
	format   keyFormat
	sizes    map[uint32]*valueFile
	buffered int

	rows     *os.File
	rowsSlot uint32
	rowsBase int64 // posizione nel file del primo byte in rowsBuf
	rowsBuf  []byte
}

type valueFile struct {
	table   uint32
	entries uint32
	buf     []byte
}

func (w *valueFileWriter) put(key uint64, payload []byte) error {
	size := uint32(len(payload))
	file := w.sizes[size]
	if file == nil {
		file = &valueFile{}
		w.sizes[size] = file
	}
	if file.entries == EntriesPerValueTable {
		if err := w.flushValues(size, file); err != nil {
			return err
		}
		if file.table >= MaxValueTableID {
			return fmt.Errorf("value table id space exhausted for size %d", size)
		}
		file.table, file.entries = file.table+1, 0
	}
	location := ValueLocationIndex{TableID: file.table, EntryID: uint16(file.entries)}
	file.entries++
	file.buf = append(file.buf, payload...)
	w.buffered += len(payload)
	if len(file.buf) >= valueFileBuffer {
		if err := w.flushValues(size, file); err != nil {
			return err
		}
	}
	if w.buffered >= valueFilesInMemory {
		if err := w.flushAllValues(); err != nil {
			return err
		}
	}
	return w.putRow(key, size, location)
}

func (w *valueFileWriter) flushValues(size uint32, file *valueFile) error {
	if len(file.buf) == 0 {
		return nil
	}
	path := filepath.Join(w.dir, fmt.Sprintf("values_%d_%d.table", size, file.table))
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	_, err = out.Write(file.buf)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	w.buffered -= len(file.buf)
	file.buf = file.buf[:0]
	return err
}

func (w *valueFileWriter) flushAllValues() error {
	for size, file := range w.sizes {
		if err := w.flushValues(size, file); err != nil {
			return err
		}
		file.buf = nil
	}
	return nil
}

// putRow scrive la riga di una chiave. Le chiavi arrivano in ordine; quelle che
// mancano restano righe a zero, che alla prima apertura finiscono nella free list
// (seedKeyRecycle).
func (w *valueFileWriter) putRow(key uint64, size uint32, location ValueLocationIndex) error {
	slot, sequence, err := w.format.decode(key)
	if err != nil {
		return err
	}
	if w.rows == nil || slot != w.rowsSlot {
		if err := w.closeRows(); err != nil {
			return err
		}
		name := "main_keys.table"
		if w.format.sharded {
			name = fmt.Sprintf("main_keys_%04d.table", slot)
		}
		if w.rows, err = os.Create(filepath.Join(w.dir, name)); err != nil {
			return err
		}
		w.rowsSlot = slot
	}
	at := int64(sequence) * MainKeysEntrySize
	hole := at - (w.rowsBase + int64(len(w.rowsBuf)))
	if hole > keyRowsMaxHoleBytes || len(w.rowsBuf) >= keyRowsBuffer {
		if err := w.flushRows(); err != nil {
			return err
		}
		w.rowsBase, hole = at, 0
	}
	w.rowsBuf = append(w.rowsBuf, make([]byte, hole)...)
	w.rowsBuf = binary.BigEndian.AppendUint32(w.rowsBuf, size)
	w.rowsBuf = append(w.rowsBuf, location.Encode()...)
	return nil
}

func (w *valueFileWriter) flushRows() error {
	if len(w.rowsBuf) == 0 {
		return nil
	}
	_, err := w.rows.WriteAt(w.rowsBuf, w.rowsBase)
	w.rowsBase += int64(len(w.rowsBuf))
	w.rowsBuf = w.rowsBuf[:0]
	return err
}

func (w *valueFileWriter) closeRows() error {
	if w.rows == nil {
		return nil
	}
	err := w.flushRows()
	if closeErr := w.rows.Close(); err == nil {
		err = closeErr
	}
	w.rows, w.rowsBase, w.rowsBuf = nil, 0, w.rowsBuf[:0]
	return err
}

func (w *valueFileWriter) close() error {
	if err := w.flushAllValues(); err != nil {
		return err
	}
	return w.closeRows()
}

func (w *valueFileWriter) abandon() {
	if w.rows != nil {
		w.rows.Close()
		w.rows = nil
	}
}

// syncTree porta su disco tutto ciò che sta sotto dir. Le cartelle dove il sistema
// lo permette, i file sempre.
func syncTree(dir string) error {
	var paths []string
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if err := syncPath(path); err != nil {
				logVerbosef("fsync of %s: %v", path, err)
			}
			return nil
		}
		paths = append(paths, path)
		return nil
	}); err != nil {
		return err
	}
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	next := make(chan string)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range next {
				if err := syncFile(path); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
			}
		}()
	}
	for _, path := range paths {
		next <- path
	}
	close(next)
	wg.Wait()
	return firstErr
}

func syncFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = file.Sync()
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}
