package main

import (
	"bytes"
	"hash/maphash"
	"sort"
)

// Due indici volatili di soli riferimenti. Una collisione sostituisce la
// casella, mai la verifica della chiave. Il payload si legge a ogni accesso:
// EDIT può cambiarlo senza toccare il trie.
const (
	graphNeighborhoodSlots = 4096
	graphNeighborhoodRows  = 64
	graphNeighborhoodBytes = 4096
	graphAddressMaxBytes   = 512
)

var graphLookupSeed = maphash.MakeSeed()

type graphNeighborhood struct {
	generation uint64
	prefix     []byte
	rows       []PairScanResult
}

type graphEdgeAddress struct {
	generation uint64
	name       []byte
	key        uint64
}

func (db *Database) graphLookupCanGrow() bool {
	return db.resources == nil || db.resources.Snapshot().MemoryPressure < 0.85
}

// Solo vicinati completi: una pagina troncata non prova l'assenza di
// altri vicini. Le righe condivise restano immutabili, ordinate come nel
// trie. Anche su hit il chiamante paga il normale budget di pagine e righe.
func (db *Database) graphAdjacencyPage(prefix []byte, limit int, cursor []byte) ([]PairScanResult, []byte, error) {
	if len(prefix) == 0 || len(prefix) > graphNeighborhoodBytes || limit <= 0 {
		return db.PairScanWithOptions(prefix, limit, cursor, true)
	}
	generation := db.pairGeneration[prefix[0]].Load()
	slot := uint32(maphash.Bytes(graphLookupSeed, prefix) % graphNeighborhoodSlots)
	if page := db.graphNeighborhoods.load(slot); page != nil && page.generation == generation && bytes.Equal(page.prefix, prefix) {
		db.observeFork(prefix)
		rows := page.rows
		if len(cursor) > 0 {
			start := sort.Search(len(rows), func(i int) bool { return bytes.Compare(rows[i].Value, cursor) > 0 })
			rows = rows[start:]
		}
		if len(rows) > limit {
			return rows[:limit:limit], bytes.Clone(rows[limit-1].Value), nil
		}
		return rows, nil, nil
	}
	rows, next, err := db.PairScanWithOptions(prefix, limit, cursor, true)
	if err != nil || len(cursor) != 0 || len(next) != 0 || len(rows) > graphNeighborhoodRows || !db.graphLookupCanGrow() {
		return rows, next, err
	}
	size := len(prefix)
	for _, row := range rows {
		size += len(row.Value)
		if size > graphNeighborhoodBytes {
			return rows, next, nil
		}
	}
	// Non trattenere l'arena di scansione per poche chiavi.
	buf := make([]byte, 0, size)
	buf = append(buf, prefix...)
	page := &graphNeighborhood{generation: generation, prefix: buf[:len(buf):len(buf)], rows: make([]PairScanResult, len(rows))}
	for i, row := range rows {
		start := len(buf)
		buf = append(buf, row.Value...)
		row.Value = buf[start:len(buf):len(buf)]
		page.rows[i] = row
	}
	if generation == db.pairGeneration[prefix[0]].Load() {
		db.graphNeighborhoods.slot(slot).Store(page)
	}
	return rows, next, nil
}

func (db *Database) graphEdgeKey(name []byte) (uint64, error) {
	if len(name) > graphAddressMaxBytes || !bytes.HasPrefix(name, []byte(graphEdgePrefix)) {
		return db.getPairValue(name)
	}
	generation := db.pairGeneration[name[0]].Load()
	slot := uint32(maphash.Bytes(graphLookupSeed, name) % graphEdgeMemoSlots)
	if addr := db.graphAddresses.load(slot); addr != nil && addr.generation == generation && bytes.Equal(addr.name, name) {
		return addr.key, nil
	}
	key, err := db.getPairValue(name)
	if err == nil && generation == db.pairGeneration[name[0]].Load() && db.graphLookupCanGrow() {
		db.graphAddresses.slot(slot).Store(&graphEdgeAddress{generation, bytes.Clone(name), key})
	}
	return key, err
}
