package main

import (
	"container/list"
	"sync"
	"sync/atomic"
)

const (
	defaultPayloadCacheEntries = 16384
	defaultPayloadCacheBytes   = 64 << 20

	// Dimensione di payload sotto la quale il tetto sul *numero* di voci
	// diventa il vincolo effettivo e il budget in byte non si raggiunge mai.
	// Serve solo a derivare il tetto implicito qui sotto.
	payloadCacheSmallEntryBytes = 160
)

type payloadCacheKey struct {
	size    uint32
	tableID uint32
	entryID uint16
}

type payloadCacheEntry struct {
	key     payloadCacheKey
	payload []byte
}

// payloadCache è una LRU divisa in shard, ognuno con il proprio lock e la
// propria quota dei due tetti. Con un solo mutex ogni READ e ogni lettura di
// un record di grafo si serializzava su tutte le connessioni: otto core
// leggevano più lentamente di uno. Sotto payloadCacheShardThreshold voci la
// cache resta a uno shard, cioè una LRU esatta come prima.
type payloadCache struct {
	// resizeMu serializza Resize; i percorsi caldi leggono solo layout.
	resizeMu sync.Mutex
	layout   atomic.Pointer[payloadCacheLayout]

	// Contatori degli shard ritirati da un cambio di layout, così Stats resta
	// cumulativo.
	retiredHits      atomic.Uint64
	retiredMisses    atomic.Uint64
	retiredEvictions atomic.Uint64
}

type payloadCacheLayout struct {
	maxEntries int
	maxBytes   int64
	shards     []*payloadCacheShard
}

type payloadCacheShard struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	order      *list.List
	entries    map[payloadCacheKey]*list.Element
	curBytes   int64

	hits      uint64
	misses    uint64
	evictions uint64
}

const (
	payloadCacheShardCount     = 16
	payloadCacheShardThreshold = payloadCacheShardCount * 256
)

type payloadCacheStats struct {
	Entries               int
	MaxEntries            int
	Bytes                 int64
	MaxBytes              int64
	Hits                  uint64
	Misses                uint64
	Evictions             uint64
	AdvisoryBypassBytes   int64
	CalculatedHitRatioPct float64
}

func newPayloadCache(maxEntries int, maxBytes int64) *payloadCache {
	c := &payloadCache{}
	c.layout.Store(newPayloadCacheLayout(maxEntries, maxBytes))
	return c
}

func payloadCacheShardsFor(maxEntries int) int {
	if maxEntries >= payloadCacheShardThreshold {
		return payloadCacheShardCount
	}
	return 1
}

func newPayloadCacheLayout(maxEntries int, maxBytes int64) *payloadCacheLayout {
	n := payloadCacheShardsFor(maxEntries)
	l := &payloadCacheLayout{maxEntries: maxEntries, maxBytes: maxBytes, shards: make([]*payloadCacheShard, n)}
	for i := range l.shards {
		l.shards[i] = &payloadCacheShard{order: list.New(), entries: make(map[payloadCacheKey]*list.Element)}
	}
	l.distribute()
	return l
}

// distribute ripartisce i tetti esattamente: la somma delle quote è il tetto
// configurato, mai di più.
func (l *payloadCacheLayout) distribute() {
	n := len(l.shards)
	for i, shard := range l.shards {
		entries := l.maxEntries / n
		if i < l.maxEntries%n {
			entries++
		}
		bytes := l.maxBytes / int64(n)
		if int64(i) < l.maxBytes%int64(n) {
			bytes++
		}
		if l.maxEntries <= 0 {
			entries = 0
		}
		if l.maxBytes <= 0 {
			bytes = 0
		}
		shard.mu.Lock()
		shard.maxEntries = entries
		shard.maxBytes = bytes
		if !shard.enabledLocked() {
			shard.clearLocked()
		} else {
			shard.evictIfNeeded()
		}
		shard.mu.Unlock()
	}
}

func (l *payloadCacheLayout) shard(key payloadCacheKey) *payloadCacheShard {
	if len(l.shards) == 1 {
		return l.shards[0]
	}
	h := uint64(key.size)*0x9E3779B97F4A7C15 ^ uint64(key.tableID)*0xC2B2AE3D27D4EB4F ^ uint64(key.entryID)*0x165667B19E3779F9
	h ^= h >> 29
	return l.shards[h%uint64(len(l.shards))]
}

func (l *payloadCacheLayout) enabled() bool {
	return l.maxEntries > 0 && l.maxBytes > 0
}

// payloadCacheEntryBudget concilia i due tetti della cache.
//
// Sono limiti *indipendenti* e quello sul numero di voci vince sempre quando i
// payload sono piccoli — che è esattamente il caso dei record di grafo, i più
// piccoli che questo motore scriva. Misurato su image-sign-db, 100 immagini e
// ~400k archi: con il valore di default la cache teneva 16 384 voci per 2,0 MB
// di 64 MB concessi, con 2,0 milioni di sfratti contro 331 mila hit e un tasso
// di successo del 27%. Non era una cache troppo piccola: era una cache che non
// poteva usare il 97% del budget che le era stato dato.
//
// Quando il chiamante non fissa esplicitamente il numero di voci, il tetto si
// deriva dal budget in byte, così è quest'ultimo a vincolare davvero. Un
// chiamante che *ha* scelto un numero lo ottiene comunque: è un limite di
// bookkeeping, e chi lo imposta sta rispondendo a un'altra domanda.
func payloadCacheEntryBudget(entries int, maxBytes int64) int {
	if entries != defaultPayloadCacheEntries || maxBytes <= 0 {
		return entries
	}
	derived := maxBytes / payloadCacheSmallEntryBytes
	if derived <= int64(entries) {
		return entries
	}
	return int(derived)
}

func newPayloadCacheFromConfig(cfg DatabaseConfig) *payloadCache {
	maxBytes := cfg.PayloadCacheBytes
	entries := payloadCacheEntryBudget(cfg.PayloadCacheEntries, maxBytes)
	return newPayloadCache(entries, maxBytes)
}

func (c *payloadCache) Get(key payloadCacheKey) ([]byte, bool) {
	payload, ok := c.Shared(key)
	if !ok {
		return nil, false
	}
	return cloneBytes(payload), true
}

// Shared è Get senza la copia, per chi legge soltanto. Un payload in cache non
// cambia mai sul posto: Add ne mette uno nuovo, quindi questo resta valido anche
// dopo una riscrittura o uno sfratto.
func (c *payloadCache) Shared(key payloadCacheKey) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	l := c.layout.Load()
	if !l.enabled() {
		return nil, false
	}
	shard := l.shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if !shard.enabledLocked() {
		return nil, false
	}
	if elem, ok := shard.entries[key]; ok {
		shard.hits++
		shard.order.MoveToFront(elem)
		entry := elem.Value.(*payloadCacheEntry)
		return entry.payload, true
	}
	shard.misses++
	return nil, false
}

func (c *payloadCache) Add(key payloadCacheKey, payload []byte) {
	if c == nil || len(payload) == 0 {
		return
	}
	l := c.layout.Load()
	if !l.enabled() {
		return
	}
	data := cloneBytes(payload)
	shard := l.shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if !shard.enabledLocked() {
		return
	}
	if elem, ok := shard.entries[key]; ok {
		existing := elem.Value.(*payloadCacheEntry)
		shard.curBytes -= int64(len(existing.payload))
		existing.payload = data
		shard.curBytes += int64(len(existing.payload))
		shard.order.MoveToFront(elem)
	} else {
		elem := shard.order.PushFront(&payloadCacheEntry{key: key, payload: data})
		shard.entries[key] = elem
		shard.curBytes += int64(len(data))
	}
	shard.evictIfNeeded()
}

func (c *payloadCache) Invalidate(key payloadCacheKey) {
	if c == nil {
		return
	}
	shard := c.layout.Load().shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if elem, ok := shard.entries[key]; ok {
		shard.removeElement(elem)
	}
}

func (s *payloadCacheShard) evictIfNeeded() {
	for (s.maxEntries > 0 && len(s.entries) > s.maxEntries) || (s.maxBytes > 0 && s.curBytes > s.maxBytes) {
		elem := s.order.Back()
		if elem == nil {
			return
		}
		s.removeElement(elem)
	}
}

func (s *payloadCacheShard) enabledLocked() bool {
	return s.maxEntries > 0 && s.maxBytes > 0
}

func (s *payloadCacheShard) clearLocked() {
	for elem := s.order.Back(); elem != nil; elem = s.order.Back() {
		s.removeElement(elem)
	}
}

func (s *payloadCacheShard) removeElement(elem *list.Element) {
	entry := elem.Value.(*payloadCacheEntry)
	s.curBytes -= int64(len(entry.payload))
	delete(s.entries, entry.key)
	s.order.Remove(elem)
	s.evictions++
}

func (c *payloadCache) Enabled() bool {
	if c == nil {
		return false
	}
	return c.layout.Load().enabled()
}

// Resize applica i due limiti insieme. Il puntatore alla cache non cambia,
// quindi lettori e scrittori concorrenti vedono o il vecchio profilo o quello
// nuovo senza una finestra in cui una cache riattivata possa essere persa.
// Se il numero di shard resta lo stesso le quote si aggiornano sul posto e il
// contenuto sopravvive; se cambia, il layout si sostituisce vuoto (è una
// cache: perderne il contenuto non cambia nessuna risposta).
func (c *payloadCache) Resize(maxEntries int, maxBytes int64) {
	if c == nil {
		return
	}
	c.resizeMu.Lock()
	defer c.resizeMu.Unlock()
	old := c.layout.Load()
	if payloadCacheShardsFor(maxEntries) == len(old.shards) {
		next := &payloadCacheLayout{maxEntries: maxEntries, maxBytes: maxBytes, shards: old.shards}
		next.distribute()
		c.layout.Store(next)
		return
	}
	c.layout.Store(newPayloadCacheLayout(maxEntries, maxBytes))
	for _, shard := range old.shards {
		shard.mu.Lock()
		shard.clearLocked()
		c.retiredHits.Add(shard.hits)
		c.retiredMisses.Add(shard.misses)
		c.retiredEvictions.Add(shard.evictions)
		shard.mu.Unlock()
	}
}

func (c *payloadCache) Stats() payloadCacheStats {
	if c == nil {
		return payloadCacheStats{}
	}
	l := c.layout.Load()
	stats := payloadCacheStats{
		MaxEntries: l.maxEntries,
		MaxBytes:   l.maxBytes,
		Hits:       c.retiredHits.Load(),
		Misses:     c.retiredMisses.Load(),
		Evictions:  c.retiredEvictions.Load(),
	}
	for _, shard := range l.shards {
		shard.mu.Lock()
		stats.Entries += len(shard.entries)
		stats.Bytes += shard.curBytes
		stats.Hits += shard.hits
		stats.Misses += shard.misses
		stats.Evictions += shard.evictions
		shard.mu.Unlock()
	}
	stats.AdvisoryBypassBytes = payloadCacheAdvisoryBypassBytes(l.maxBytes)
	total := stats.Hits + stats.Misses
	if total > 0 {
		stats.CalculatedHitRatioPct = (float64(stats.Hits) / float64(total)) * 100
	}
	return stats
}

func payloadCacheAdvisoryBypassBytes(maxBytes int64) int64 {
	if maxBytes <= 0 {
		return 0
	}
	// Large payloads (multi-megabyte) churn the cache quickly, so offer a conservative
	// threshold that callers can use to bypass caching altogether.
	const minBypass = 256 << 10 // 256 KiB
	advise := maxBytes / 64
	if advise < minBypass {
		advise = minBypass
	}
	half := maxBytes / 2
	if half == 0 {
		half = maxBytes
	}
	if advise > half {
		advise = half
	}
	return advise
}

func cloneBytes(src []byte) []byte {
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}
