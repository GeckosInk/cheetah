// pair_view.go
//
// Copia in memoria dei nodi del trie, letta senza lock e senza toccare i file.
//
// Ogni lookup rileggeva il corpo del nodo dal file: handle, settore, copia di
// tutto il corpo LIST per trovarci undici byte. Una vista è quel corpo già
// decodificato; chi scrive ne pubblica una nuova invece di modificarla, quindi
// un lettore con in mano quella vecchia vede il nodo com'era un istante prima —
// lo stesso che vedeva quando arrivava un istante prima al lock.
package main

import (
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	pairDensePageShift   = 8
	pairDensePageEntries = 1 << pairDensePageShift
	pairDensePageBytes   = pairDensePageEntries * PairEntrySize

	// Costo fisso attribuito a una vista oltre al corpo.
	pairViewOverhead = 96

	defaultPairNodeCacheBytes = int64(64 << 20)
	// Nodi guardati al massimo per ogni giro di sfratto: tiene limitato il
	// costo che paga l'operazione che ha superato il tetto.
	pairViewSweepSteps = 8192
)

// pairDensePage è un tratto di 256 entry consecutive di un nodo DENSE. Un nodo
// a stride 2 ne ha 257: caricarlo intero per leggere un ramo solo vorrebbe dire
// 724 KB di IO.
type pairDensePage [pairDensePageBytes]byte

// Valori condivisi e mai scritti: un ramo assente e un tratto vuoto.
var (
	emptyPairEntry     = make([]byte, PairEntrySize)
	emptyPairDensePage = new(pairDensePage)
)

// pairNodeView è il contenuto di un nodo. Una vista LIST è immutabile; in una
// DENSE le pagine sono immutabili e si sostituisce il puntatore. nil in pages
// vuol dire "non ancora letta".
type pairNodeView struct {
	keyWidth int
	body     []byte
	pages    []atomic.Pointer[pairDensePage]
}

func newPairDenseView(span int) *pairNodeView {
	return &pairNodeView{pages: make([]atomic.Pointer[pairDensePage], (span+pairDensePageEntries-1)>>pairDensePageShift)}
}

func (v *pairNodeView) dense() bool { return v.pages != nil }

func (v *pairNodeView) records() int { return len(v.body) / (v.keyWidth + PairEntrySize) }

// record restituisce ramo ed entry dell'i-esimo record LIST. L'entry punta nel
// corpo condiviso: è in sola lettura.
func (v *pairNodeView) record(i int) (uint32, []byte) {
	size := v.keyWidth + PairEntrySize
	rec := v.body[i*size : (i+1)*size : (i+1)*size]
	return decodeBranchKeyBytes(rec, v.keyWidth), rec[v.keyWidth:]
}

// search cerca un ramo in una vista LIST; senza successo restituisce la
// posizione in cui andrebbe inserito.
func (v *pairNodeView) search(target uint32) (int, bool) {
	size := v.keyWidth + PairEntrySize
	lo, hi := 0, len(v.body)/size
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if key := decodeBranchKeyBytes(v.body[mid*size:], v.keyWidth); key < target {
			lo = mid + 1
		} else if key > target {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func (v *pairNodeView) size() int64 {
	total := int64(pairViewOverhead + cap(v.body) + 8*len(v.pages))
	for i := range v.pages {
		if page := v.pages[i].Load(); page != nil && page != emptyPairDensePage {
			total += pairDensePageBytes
		}
	}
	return total
}

func densePageEntry(page *pairDensePage, index uint32) []byte {
	at := int(index&(pairDensePageEntries-1)) * PairEntrySize
	return page[at : at+PairEntrySize : at+PairEntrySize]
}

// densePageFromList ricostruisce una pagina DENSE dai record di una vista LIST.
func densePageFromList(view *pairNodeView, at int) *pairDensePage {
	base := uint32(at) << pairDensePageShift
	page := emptyPairDensePage
	for i, _ := view.search(base); i < view.records(); i++ {
		index, entry := view.record(i)
		if index >= base+pairDensePageEntries {
			break
		}
		if page == emptyPairDensePage {
			page = new(pairDensePage)
		}
		copy(densePageEntry(page, index), entry)
	}
	return page
}

// pagedIndex associa un ID sequenziale a un puntatore: due indirezioni e
// nessun lock in lettura, dove una sync.Map calcolava un hash e scatolava la
// chiave a ogni nodo attraversato.
type pagedIndex[T any] struct {
	mu    sync.Mutex
	pages atomic.Pointer[[]*pagedIndexPage[T]]
}

const (
	pagedIndexShift = 12
	pagedIndexSize  = 1 << pagedIndexShift
)

type pagedIndexPage[T any] [pagedIndexSize]atomic.Pointer[T]

func (x *pagedIndex[T]) load(id uint32) *T {
	pages := x.pages.Load()
	if pages == nil {
		return nil
	}
	at := int(id >> pagedIndexShift)
	if at >= len(*pages) || (*pages)[at] == nil {
		return nil
	}
	return (*pages)[at][id&(pagedIndexSize-1)].Load()
}

// slot restituisce la casella dell'ID, creando la pagina se manca.
func (x *pagedIndex[T]) slot(id uint32) *atomic.Pointer[T] {
	at := int(id >> pagedIndexShift)
	if pages := x.pages.Load(); pages != nil && at < len(*pages) && (*pages)[at] != nil {
		return &(*pages)[at][id&(pagedIndexSize-1)]
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	var current []*pagedIndexPage[T]
	if pages := x.pages.Load(); pages != nil {
		current = *pages
	}
	if at >= len(current) || current[at] == nil {
		next := make([]*pagedIndexPage[T], max(at+1, len(current)))
		copy(next, current)
		next[at] = new(pagedIndexPage[T])
		x.pages.Store(&next)
		current = next
	}
	return &current[at][id&(pagedIndexSize-1)]
}

func (x *pagedIndex[T]) each(fn func(id uint32, value *T)) {
	pages := x.pages.Load()
	if pages == nil {
		return
	}
	for at, page := range *pages {
		if page == nil {
			continue
		}
		for i := range page {
			if value := page[i].Load(); value != nil {
				fn(uint32(at<<pagedIndexShift|i), value)
			}
		}
	}
}

// pairViewCache tiene il conto dei byte occupati dalle viste e, oltre il tetto,
// sfratta con il criterio della seconda possibilità: un giro sugli ID toglie il
// segno "usato di recente" a chi ce l'ha e scarta la vista di chi non ce l'ha.
// Nessuna lista LRU, quindi nessun lock sul percorso di lettura.
type pairViewCache struct {
	limit   int64
	manager *FileManager
	tables  *pagedIndex[PairTable]
	total   atomic.Int64
	sweepMu sync.Mutex
	hand    uint32
}

// pairNodeCacheBytesFromEnv legge CHEETAH_PAIR_NODE_CACHE_MB.
func pairNodeCacheBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv("CHEETAH_PAIR_NODE_CACHE_MB"))
	if mb, err := strconv.ParseInt(raw, 10, 64); err == nil && mb > 0 && mb <= math.MaxInt64>>20 {
		return mb << 20
	}
	return defaultPairNodeCacheBytes
}

func (c *pairViewCache) budget() int64 {
	if c.manager != nil && c.manager.cachePressure.Load() == 1 {
		return c.limit / 4
	}
	return c.limit
}

func (c *pairViewCache) charge(delta int64) {
	if c == nil {
		return
	}
	if total := c.total.Add(delta); delta > 0 && total > c.budget() {
		c.sweep()
	}
}

// sweep è chiamata con il mu di un nodo già preso, quindi sugli altri usa solo
// TryLock: un nodo occupato è un nodo in uso, e si salta.
func (c *pairViewCache) sweep() {
	if !c.sweepMu.TryLock() {
		return
	}
	defer c.sweepMu.Unlock()
	pages := c.tables.pages.Load()
	if pages == nil {
		return
	}
	span := uint32(len(*pages)) << pagedIndexShift
	target := c.budget() / 8 * 7
	for step := 0; step < pairViewSweepSteps && c.total.Load() > target; step++ {
		if c.hand >= span {
			c.hand = 0
		}
		page := (*pages)[c.hand>>pagedIndexShift]
		if page == nil {
			c.hand = (c.hand>>pagedIndexShift + 1) << pagedIndexShift
			continue
		}
		table := page[c.hand&(pagedIndexSize-1)].Load()
		c.hand++
		if table == nil || table.view.Load() == nil || table.referenced.Swap(false) {
			continue
		}
		table.dropView()
	}
}
