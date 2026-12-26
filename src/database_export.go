// database_export.go
//
// DB_EXPORT: un database intero in un file solo, senza spazio morto.
//
// Il file non copia le tabelle, ne scrive il contenuto: ogni valore sotto la sua
// chiave assoluta e ogni nome in ordine. Slot riciclati, nodi abbandonati e jump
// sostituiti non hanno posto in cui finire, e chi importa sceglie da capo la
// geometria del trie. Le chiavi assolute invece restano quelle: i client le
// conservano, e alcune stanno dentro altri valori.
//
//	file    "CHDB" versione(1) zero(3), poi blocchi fino al blocco finale
//	blocco  "CHXB" tipo(1) flag(1) zero(2) numero(4) crc(4) grezzi(8) scritti(8) dati
//
// Il CRC copre l'intestazione del blocco e i dati, numero d'ordine compreso: un
// blocco rovinato, mancante, ripetuto o fuori posto si riconosce prima di
// decomprimerlo. Il blocco finale porta i totali, quindi un file troncato non
// passa per completo. Interi in big endian, varint dentro i blocchi.
package main

import (
	"bufio"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	exportFileMagic       = "CHDB"
	exportFileVersion     = 1
	exportFileHeaderSize  = 8
	exportBlockMagic      = "CHXB"
	exportBlockHeaderSize = 32
	exportBlockCRCOffset  = 12
	exportBlockDeflated   = 1

	exportFileExtension = ".cheetah"
	exportPartialSuffix = ".partial"

	exportBlockTarget  = 1 << 20 // byte grezzi oltre i quali un blocco si chiude
	exportRowsPerBlock = 1 << 14
	exportKeysPerPage  = 1 << 14
)

// I tipi di blocco, nell'ordine in cui compaiono.
const (
	exportBlockInfo uint8 = 1 + iota
	exportBlockFile
	exportBlockValues
	exportBlockPairs
	exportBlockEnd
)

var (
	errExportRunning   = errors.New("export_running")
	errDatabaseClosing = errors.New("database_closing")

	exportCRC = crc32.MakeTable(crc32.Castagnoli)
)

// exportCounts è ciò che il blocco finale dichiara e l'import ricontrolla.
type exportCounts struct {
	files, values, payloadBytes, pairs uint64
}

type exportResult struct {
	exportCounts
	bytes   int64
	pause   time.Duration
	elapsed time.Duration
}

// exportRow è un valore ancora da leggere.
type exportRow struct {
	key  uint64
	size uint32
	at   ValueLocationIndex
}

type exportTask struct {
	kind uint8
	raw  []byte
	rows []exportRow // se presenti, raw si costruisce leggendo questi valori
}

type exportBlock struct {
	kind   uint8
	flags  uint8
	rawLen int
	data   []byte
}

// exportTo scrive il database in path. Il contenuto è quello di un solo istante:
// le scritture aspettano finché non è stato letto tutto, le letture no.
func (db *Database) exportTo(path string, progress func(done, total int)) (res exportResult, err error) {
	if !db.exportMu.TryLock() {
		return res, errExportRunning
	}
	defer db.exportMu.Unlock()
	if db.closing.Load() {
		return res, errDatabaseClosing
	}
	started := time.Now()
	partial := path + exportPartialSuffix
	file, err := os.Create(partial)
	if err != nil {
		return res, err
	}
	defer func() {
		file.Close()
		if err != nil {
			os.Remove(partial)
		}
	}()
	out := bufio.NewWriterSize(file, 1<<20)
	header := make([]byte, exportFileHeaderSize)
	copy(header, exportFileMagic)
	header[4] = exportFileVersion
	if _, err := out.Write(header); err != nil {
		return res, err
	}
	res.bytes = exportFileHeaderSize

	db.writeGate.Lock()
	paused := time.Now()
	// Un hit contato ma non ancora scritto fa parte del database.
	db.graphCache.flushPending()
	sequence := uint32(0)
	err = runOrdered(exportWorkers(db.resources), func(emit func(exportTask) bool) error {
		return db.exportContent(&res.exportCounts, emit, progress)
	}, db.buildExportBlock, func(block exportBlock) error {
		n, err := writeExportBlock(out, block, sequence)
		sequence++
		res.bytes += n
		return err
	})
	res.pause = time.Since(paused)
	db.writeGate.Unlock()
	if err != nil {
		return res, err
	}

	if err := out.Flush(); err != nil {
		return res, err
	}
	if err := file.Sync(); err != nil {
		return res, err
	}
	if err := os.Rename(partial, path); err != nil {
		return res, err
	}
	if err := syncPath(filepath.Dir(path)); err != nil {
		logVerbosef("fsync of %s: %v", filepath.Dir(path), err)
	}
	res.elapsed = time.Since(started)
	return res, nil
}

func exportWorkers(monitor *ResourceMonitor) int {
	workers := max(1, runtime.NumCPU())
	if monitor != nil {
		if n := monitor.RecommendedWorkers(workers * 4); n > 0 {
			workers = min(workers, n)
		}
	}
	return workers
}

// exportContent elenca il contenuto nell'ordine in cui serve a chi importa: le
// righe delle chiavi devono esserci tutte prima che il database si possa aprire
// per costruirne il trie.
func (db *Database) exportContent(counts *exportCounts, emit func(exportTask) bool, progress func(done, total int)) error {
	send := func(task exportTask) error {
		if db.closing.Load() || !emit(task) {
			return errDatabaseClosing
		}
		return nil
	}
	info := exportInfo{stride: db.branchCodec.chunkBytes, keys: db.keyFormat, name: db.name, created: time.Now()}
	if err := send(exportTask{kind: exportBlockInfo, raw: info.encode()}); err != nil {
		return err
	}
	if err := db.exportFiles(func(name string, data []byte) error {
		counts.files++
		raw := appendUvarintBytes(nil, []byte(name))
		return send(exportTask{kind: exportBlockFile, raw: append(raw, data...)})
	}); err != nil {
		return err
	}

	lanes, err := db.keyLanes()
	if err != nil {
		return err
	}
	total, done := 0, 0
	for _, lane := range lanes {
		total += int(lane.rows)
	}
	var rows []exportRow
	pending := 0
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		task := exportTask{kind: exportBlockValues, rows: rows}
		rows, pending = nil, 0
		return send(task)
	}
	for _, lane := range lanes {
		err := lane.eachRow(func(sequence uint64, entry []byte) error {
			key, err := db.keyFormat.encode(lane.slot, sequence)
			if err != nil {
				return err
			}
			size := readValueSize(entry)
			rows = append(rows, exportRow{key: key, size: size, at: DecodeValueLocationIndex(entry[ValueSizeBytes:])})
			pending += int(size)
			counts.values++
			counts.payloadBytes += uint64(size)
			if pending < exportBlockTarget && len(rows) < exportRowsPerBlock {
				return nil
			}
			progress(done+int(sequence), total)
			return flush()
		})
		if err != nil {
			return err
		}
		done += int(lane.rows)
	}
	if err := flush(); err != nil {
		return err
	}

	if err := db.eachPairSorted(func(page []PairScanResult) error {
		counts.pairs += uint64(len(page))
		progress(done+int(counts.pairs), total+int(counts.pairs))
		return send(exportTask{kind: exportBlockPairs, raw: encodeExportPairs(page)})
	}); err != nil {
		return err
	}
	return send(exportTask{kind: exportBlockEnd, raw: counts.encode()})
}

// exportFiles consegna i file che non stanno né nel trie né fra i valori. La
// topologia del cluster resta fuori: descrive dove gira il server, non i dati.
func (db *Database) exportFiles(fn func(name string, data []byte) error) error {
	send := func(name string) error {
		data, err := os.ReadFile(filepath.Join(db.path, filepath.FromSlash(name)))
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fn(name, data)
	}
	if err := send(databaseSettingsFile); err != nil {
		return err
	}
	if err := send(numericProfileFile); err != nil {
		return err
	}
	for _, schema := range db.recordStore.List() {
		if err := send("records/" + schema.Name + ".schema"); err != nil {
			return err
		}
	}
	tables := db.predictStore.ListTables()
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		data, err := tables[name].persistedBytes()
		if err != nil {
			return fmt.Errorf("prediction table %s: %w", name, err)
		}
		if err := fn("prediction_"+name+".table", data); err != nil {
			return err
		}
	}
	return nil
}

// keyLane è un file di righe main_keys: uno solo, o uno per slot se le chiavi
// sono divise.
type keyLane struct {
	slot  uint32
	table *MainKeysTable
	rows  uint64 // righe mai scritte da qui in poi
}

func (db *Database) keyLanes() ([]keyLane, error) {
	if db.shardedKeys == nil {
		return []keyLane{{table: db.mainKeys, rows: db.highestKey.Load() + 1}}, nil
	}
	entries, err := os.ReadDir(db.path)
	if err != nil {
		return nil, err
	}
	var lanes []keyLane
	for _, entry := range entries {
		number, ok := strings.CutPrefix(entry.Name(), "main_keys_")
		if !ok {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimSuffix(number, ".table"), 10, 32)
		if err != nil {
			continue // la free list di uno slot
		}
		slot, err := db.shardedKeys.openSlot(uint32(id))
		if err != nil {
			return nil, err
		}
		lanes = append(lanes, keyLane{slot: slot.id, table: slot.table, rows: slot.nextFresh.Load()})
	}
	slices.SortFunc(lanes, func(a, b keyLane) int { return int(a.slot) - int(b.slot) })
	return lanes, nil
}

// eachRow visita le righe che indicano un valore. entry vale fino al ritorno.
func (lane keyLane) eachRow(fn func(sequence uint64, entry []byte) error) error {
	const rowsPerRead = 1 << 16
	buf := make([]byte, min(rowsPerRead, lane.rows)*MainKeysEntrySize)
	for start := uint64(0); start < lane.rows; start += rowsPerRead {
		span := int(min(rowsPerRead, lane.rows-start)) * MainKeysEntrySize
		n, err := lane.table.file.ReadAt(buf[:span], int64(start)*MainKeysEntrySize)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		for at := 0; at+MainKeysEntrySize <= n; at += MainKeysEntrySize {
			entry := buf[at : at+MainKeysEntrySize]
			if readValueSize(entry) == 0 {
				continue
			}
			if err := fn(start+uint64(at/MainKeysEntrySize), entry); err != nil {
				return err
			}
		}
	}
	return nil
}

// eachPairSorted consegna tutti i nomi, nascosti compresi, in pagine ordinate.
func (db *Database) eachPairSorted(fn func(page []PairScanResult) error) error {
	var cursor []byte
	for {
		acc := newPairScanAccumulator(exportKeysPerPage, cursor, true)
		if err := db.collectPairEntries(0, nil, nil, acc); err != nil {
			return err
		}
		page, next := acc.finalize(acc.limit)
		page, err := db.dropShadowedPairs(page, len(next) > 0)
		if err != nil {
			return err
		}
		if len(page) > 0 {
			if err := fn(page); err != nil {
				return err
			}
		}
		if len(next) == 0 {
			return nil
		}
		cursor = next
	}
}

// dropShadowedPairs tiene una sola copia delle chiavi doppie. Un database scritto
// prima di selectPairBranch può averne, dietro due rami che portano allo stesso
// posto: vale quella che risponde a PAIR_GET. A pagina piena la seconda copia
// dell'ultima chiave può essere rimasta fuori, e il cursore la salterà.
func (db *Database) dropShadowedPairs(page []PairScanResult, full bool) ([]PairScanResult, error) {
	kept := page[:0]
	for _, pair := range page {
		if n := len(kept); n > 0 && bytes.Equal(kept[n-1].Value, pair.Value) {
			current, err := db.getPairValue(pair.Value)
			if err != nil {
				return nil, err
			}
			if pair.Key == current {
				kept[n-1] = pair
			}
			continue
		}
		kept = append(kept, pair)
	}
	if full && len(kept) > 0 {
		last := &kept[len(kept)-1]
		current, err := db.getPairValue(last.Value)
		if err != nil {
			return nil, err
		}
		last.Key = current
	}
	return kept, nil
}

// --- contenuto dei blocchi ---------------------------------------------------

type exportInfo struct {
	stride  int
	keys    keyFormat
	created time.Time
	name    string
}

func (info exportInfo) encode() []byte {
	out := []byte{byte(info.stride), byte(boolToInt(info.keys.sharded)), byte(info.keys.slotBits), absoluteKeyBits}
	out = binary.BigEndian.AppendUint64(out, uint64(info.created.Unix()))
	return append(out, info.name...)
}

func decodeExportInfo(raw []byte) (exportInfo, error) {
	if len(raw) < 12 {
		return exportInfo{}, errExportDamaged
	}
	info := exportInfo{
		stride:  int(raw[0]),
		keys:    keyFormat{sharded: raw[1] != 0, slotBits: int(raw[2])},
		created: time.Unix(int64(binary.BigEndian.Uint64(raw[4:])), 0),
		name:    string(raw[12:]),
	}
	if info.stride < 1 || info.stride > 2 || raw[3] != absoluteKeyBits ||
		info.keys.slotBits < minKeySlotBits || info.keys.slotBits > maxKeySlotBits {
		return exportInfo{}, fmt.Errorf("unsupported_export_layout")
	}
	return info, nil
}

func (c exportCounts) encode() []byte {
	var out []byte
	for _, n := range []uint64{c.files, c.values, c.payloadBytes, c.pairs} {
		out = binary.BigEndian.AppendUint64(out, n)
	}
	return out
}

func decodeExportCounts(raw []byte) (exportCounts, error) {
	if len(raw) != 32 {
		return exportCounts{}, errExportDamaged
	}
	at := func(i int) uint64 { return binary.BigEndian.Uint64(raw[8*i:]) }
	return exportCounts{files: at(0), values: at(1), payloadBytes: at(2), pairs: at(3)}, nil
}

func appendUvarintBytes(out, data []byte) []byte {
	return append(binary.AppendUvarint(out, uint64(len(data))), data...)
}

// encodeExportPairs scrive per ogni chiave quanti byte ha in comune con quella
// prima, il resto, e la chiave assoluta con il bit "nascosta" in fondo. Ogni
// blocco riparte da zero, quindi si legge da solo.
func encodeExportPairs(page []PairScanResult) []byte {
	out := make([]byte, 0, 32*len(page))
	var previous []byte
	for _, pair := range page {
		shared := 0
		for shared < len(previous) && shared < len(pair.Value) && previous[shared] == pair.Value[shared] {
			shared++
		}
		out = binary.AppendUvarint(out, uint64(shared))
		out = appendUvarintBytes(out, pair.Value[shared:])
		out = binary.AppendUvarint(out, pair.Key<<1|uint64(boolToInt(pair.Hidden)))
		previous = pair.Value
	}
	return out
}

// buildExportBlock gira sui worker: legge i valori, se ce ne sono, e comprime.
func (db *Database) buildExportBlock(task exportTask) (exportBlock, error) {
	raw := task.raw
	if len(task.rows) > 0 {
		var err error
		if raw, err = db.encodeExportValues(task.rows); err != nil {
			return exportBlock{}, err
		}
	}
	block := exportBlock{kind: task.kind, rawLen: len(raw), data: raw}
	packed, err := deflateBytes(raw)
	if err != nil {
		return exportBlock{}, err
	}
	if len(packed) < len(raw) {
		block.flags, block.data = exportBlockDeflated, packed
	}
	return block, nil
}

func (db *Database) encodeExportValues(rows []exportRow) ([]byte, error) {
	total := 0
	for _, row := range rows {
		total += int(row.size) + 2*binary.MaxVarintLen32
	}
	out := make([]byte, 0, total)
	previous := uint64(0)
	for _, row := range rows {
		out = binary.AppendUvarint(out, row.key-previous)
		out = binary.AppendUvarint(out, uint64(row.size))
		previous = row.key
		table, err := db.getValuesTable(row.size, row.at.TableID)
		if err != nil {
			return nil, err
		}
		at := len(out)
		out = append(out, make([]byte, row.size)...)
		if _, err := table.ReadAt(out[at:], int64(row.at.EntryID)*int64(row.size)); err != nil {
			return nil, fmt.Errorf("value_unreadable:key=%d:%w", row.key, err)
		}
	}
	return out, nil
}

var exportDeflaters = sync.Pool{New: func() any {
	writer, _ := flate.NewWriter(io.Discard, flate.BestSpeed)
	return writer
}}

func deflateBytes(raw []byte) ([]byte, error) {
	var out bytes.Buffer
	out.Grow(len(raw)/2 + 64)
	writer := exportDeflaters.Get().(*flate.Writer)
	defer exportDeflaters.Put(writer)
	writer.Reset(&out)
	if _, err := writer.Write(raw); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func writeExportBlock(out io.Writer, block exportBlock, sequence uint32) (int64, error) {
	header := make([]byte, exportBlockHeaderSize)
	copy(header, exportBlockMagic)
	header[4], header[5] = block.kind, block.flags
	binary.BigEndian.PutUint32(header[8:], sequence)
	binary.BigEndian.PutUint64(header[16:], uint64(block.rawLen))
	binary.BigEndian.PutUint64(header[24:], uint64(len(block.data)))
	binary.BigEndian.PutUint32(header[exportBlockCRCOffset:], exportBlockCRC(header, block.data))
	if _, err := out.Write(header); err != nil {
		return 0, err
	}
	if _, err := out.Write(block.data); err != nil {
		return 0, err
	}
	return int64(len(header) + len(block.data)), nil
}

// exportBlockCRC calcola il CRC come se il suo campo fosse zero.
func exportBlockCRC(header, data []byte) uint32 {
	var clean [exportBlockHeaderSize]byte
	copy(clean[:], header)
	clear(clean[exportBlockCRCOffset : exportBlockCRCOffset+4])
	return crc32.Update(crc32.Checksum(clean[:], exportCRC), exportCRC, data)
}

// runOrdered distribuisce il lavoro su più goroutine e ne consuma i risultati
// nell'ordine in cui è stato prodotto. Il primo errore ferma tutto: emit risponde
// false e produce deve uscire. Le code sono corte, quindi in memoria ci sono solo
// pochi elementi per worker.
func runOrdered[T, R any](workers int, produce func(emit func(T) bool) error, work func(T) (R, error), consume func(R) error) error {
	type slot struct {
		in    T
		out   R
		err   error
		ready chan struct{}
	}
	order := make(chan *slot, 2*workers)
	tasks := make(chan *slot, 2*workers)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range tasks {
				s.out, s.err = work(s.in)
				close(s.ready)
			}
		}()
	}
	var produceErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(order)
		defer close(tasks)
		produceErr = produce(func(in T) bool {
			s := &slot{in: in, ready: make(chan struct{})}
			select {
			case <-stop:
				return false
			case order <- s:
			}
			tasks <- s
			return true
		})
	}()
	var err error
	for s := range order {
		<-s.ready
		if err != nil {
			continue
		}
		if err = s.err; err == nil {
			err = consume(s.out)
		}
		if err != nil {
			close(stop)
		}
	}
	wg.Wait()
	if err == nil {
		err = produceErr
	}
	return err
}
