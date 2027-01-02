package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultSectorSize       = 4096
	defaultMaxCachedSectors = 64
	flushQueueSize          = 1024
)

const (
	// Quante volte si riprova ad aprire un file dopo EMFILE, sfrattando handle
	// inattivi fra un tentativo e l'altro.
	handleReclaimAttempts = 3
	// Quanti handle si tenta di liberare per tentativo, come minimo.
	minHandleReclaimBatch = 64
)

const (
	cacheIdleSecondsDefault  = 30
	cacheForceSecondsDefault = 300
	cacheSweepSecondsDefault = 5
	cacheStatsSecondsDefault = 60
	cachePressureHighDefault = 0.90
	cachePressureLowDefault  = 0.75
	cacheWriteWeightDefault  = 1.0
	cacheReadWeightDefault   = 0.35
)

type ManagedFileOptions struct {
	PreallocateSize  int64
	CacheEnabled     bool
	FlushInterval    time.Duration
	SectorSize       int64
	MaxCachedSectors int
	// BeforeWrite gira prima di ogni scrittura su disco di questo file, dopo che
	// i byte da scrivere sono stati fissati. Porta al sistema operativo ciò a cui
	// quei byte rimandano; se fallisce, la scrittura non avviene.
	BeforeWrite func() error
}

type cachePolicyConfig struct {
	idleTTL       time.Duration
	forceTTL      time.Duration
	sweepInterval time.Duration
	statsWindow   time.Duration
	pressureHigh  float64
	pressureLow   float64
	writeWeight   float64
	readWeight    float64
}

func loadCachePolicyFromEnv() cachePolicyConfig {
	cfg := cachePolicyConfig{
		idleTTL:       time.Duration(cacheIdleSecondsDefault) * time.Second,
		forceTTL:      time.Duration(cacheForceSecondsDefault) * time.Second,
		sweepInterval: time.Duration(cacheSweepSecondsDefault) * time.Second,
		statsWindow:   time.Duration(cacheStatsSecondsDefault) * time.Second,
		pressureHigh:  cachePressureHighDefault,
		pressureLow:   cachePressureLowDefault,
		writeWeight:   cacheWriteWeightDefault,
		readWeight:    cacheReadWeightDefault,
	}
	cfg.idleTTL = parseSecondsEnv("CHEETAH_CACHE_IDLE_SECONDS", cfg.idleTTL)
	cfg.forceTTL = parseSecondsEnv("CHEETAH_CACHE_FORCE_SECONDS", cfg.forceTTL)
	cfg.sweepInterval = parseSecondsEnv("CHEETAH_CACHE_SWEEP_SECONDS", cfg.sweepInterval)
	cfg.statsWindow = parseSecondsEnv("CHEETAH_CACHE_STATS_SECONDS", cfg.statsWindow)
	cfg.pressureHigh = clampFloat(parseFloatEnv("CHEETAH_CACHE_PRESSURE_HIGH", cfg.pressureHigh), 0, 1)
	cfg.pressureLow = clampFloat(parseFloatEnv("CHEETAH_CACHE_PRESSURE_LOW", cfg.pressureLow), 0, cfg.pressureHigh)
	if cfg.pressureLow == 0 {
		cfg.pressureLow = cachePressureLowDefault
	}
	writeWeight := parseFloatEnv("CHEETAH_CACHE_WRITE_WEIGHT", cfg.writeWeight)
	if writeWeight > 0 {
		cfg.writeWeight = writeWeight
	}
	readWeight := parseFloatEnv("CHEETAH_CACHE_READ_WEIGHT", cfg.readWeight)
	if readWeight > 0 {
		cfg.readWeight = readWeight
	}
	return cfg
}

func parseSecondsEnv(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	if val, err := strconv.ParseFloat(raw, 64); err == nil && val > 0 {
		return time.Duration(val * float64(time.Second))
	}
	return def
}

func parseFloatEnv(key string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	if val, err := strconv.ParseFloat(raw, 64); err == nil {
		return val
	}
	return def
}

func clampFloat(val, min, max float64) float64 {
	if max > 0 && val > max {
		return max
	}
	if val < min {
		return min
	}
	return val
}

func defaultCachePolicyConfig() cachePolicyConfig {
	return loadCachePolicyFromEnv()
}

type flushRequest struct {
	file *ManagedFile
	key  uint64
}

type FileCheckpointOptions struct {
	IdleThreshold time.Duration
	DisableCache  bool
	CloseHandles  bool
}

type FileManager struct {
	limit         int
	files         sync.Map
	openHandles   atomic.Int32
	flushQueue    chan flushRequest
	flushStop     chan struct{}
	flushWG       sync.WaitGroup
	flushWorkers  int
	monitor       *ResourceMonitor
	policy        cachePolicyConfig
	policyStop    chan struct{}
	policyWG      sync.WaitGroup
	cachePressure atomic.Int32
	limitCh       chan struct{}
	limitStop     chan struct{}
	limitWG       sync.WaitGroup
	closeOnce     sync.Once
}

func NewFileManager(limit int, monitor *ResourceMonitor) *FileManager {
	if limit < 0 {
		limit = 0
	}
	manager := &FileManager{
		limit:   limit,
		monitor: monitor,
		policy:  loadCachePolicyFromEnv(),
	}
	manager.startFlusher()
	manager.startPolicyLoop()
	manager.startLimiter()
	return manager
}

func (fm *FileManager) register(file *ManagedFile) {
	fm.files.Store(file.path, file)
}

func (fm *FileManager) handleOpened() {
	if fm == nil {
		return
	}
	fm.openHandles.Add(1)
	fm.requestLimitCheck()
}

func (fm *FileManager) handleClosed() {
	if fm.openHandles.Load() > 0 {
		fm.openHandles.Add(-1)
	}
}

func (fm *FileManager) requestLimitCheck() {
	if fm == nil || fm.limit <= 0 || fm.limitCh == nil {
		return
	}
	if int(fm.openHandles.Load()) <= fm.limit {
		return
	}
	select {
	case fm.limitCh <- struct{}{}:
	default:
	}
}

func (fm *FileManager) startFlusher() {
	workers := fm.resolveFlushWorkers()
	fm.flushWorkers = workers
	if workers <= 0 {
		return
	}
	fm.flushQueue = make(chan flushRequest, flushQueueSize)
	fm.flushStop = make(chan struct{})
	for i := 0; i < workers; i++ {
		fm.flushWG.Add(1)
		go fm.flushWorker()
	}
}

func (fm *FileManager) startPolicyLoop() {
	if fm == nil {
		return
	}
	interval := fm.policy.sweepInterval
	if interval <= 0 {
		return
	}
	fm.policyStop = make(chan struct{})
	fm.policyWG.Add(1)
	go fm.policyLoop(interval)
}

func (fm *FileManager) startLimiter() {
	if fm == nil || fm.limit <= 0 {
		return
	}
	fm.limitCh = make(chan struct{}, 1)
	fm.limitStop = make(chan struct{})
	fm.limitWG.Add(1)
	go fm.limitLoop()
}

func (fm *FileManager) policyLoop(interval time.Duration) {
	defer fm.policyWG.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case now := <-ticker.C:
			fm.applyGlobalPolicy(now)
		case <-fm.policyStop:
			return
		}
	}
}

func (fm *FileManager) limitLoop() {
	defer fm.limitWG.Done()
	for {
		select {
		case <-fm.limitCh:
			fm.enforceLimit()
		case <-fm.limitStop:
			return
		}
	}
}

func (fm *FileManager) applyGlobalPolicy(now time.Time) {
	if fm == nil {
		return
	}
	cfg := fm.policy
	pressure := fm.memoryPressureActive()
	fm.files.Range(func(_, value interface{}) bool {
		file, ok := value.(*ManagedFile)
		if !ok || file == nil {
			return true
		}
		file.applyCachePolicy(now, cfg, pressure)
		return true
	})
	fm.releaseIdleHandles(now)
}

func (fm *FileManager) memoryPressureActive() bool {
	if fm == nil || fm.monitor == nil {
		return false
	}
	snap := fm.monitor.Snapshot()
	if snap.MemoryPressure <= 0 {
		return fm.cachePressure.Load() == 1
	}
	if fm.policy.pressureHigh > 0 && snap.MemoryPressure >= fm.policy.pressureHigh {
		fm.cachePressure.Store(1)
		return true
	}
	if fm.policy.pressureLow > 0 && snap.MemoryPressure <= fm.policy.pressureLow {
		fm.cachePressure.Store(0)
		return false
	}
	return fm.cachePressure.Load() == 1
}

func (fm *FileManager) releaseIdleHandles(now time.Time) {
	if fm == nil || fm.limit <= 0 {
		return
	}
	idleTTL := fm.policy.idleTTL
	if idleTTL <= 0 {
		return
	}
	type candidate struct {
		file *ManagedFile
		last int64
	}
	var candidates []candidate
	fm.files.Range(func(_, value interface{}) bool {
		file, ok := value.(*ManagedFile)
		if !ok || file == nil {
			return true
		}
		last := file.lastUsed.Load()
		if last == 0 {
			return true
		}
		candidates = append(candidates, candidate{file: file, last: last})
		return true
	})
	if len(candidates) == 0 {
		return
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].last < candidates[j].last })
	maxRelease := fm.limit / 8
	if maxRelease <= 0 {
		maxRelease = 1
	}
	if maxRelease > len(candidates) {
		maxRelease = len(candidates)
	}
	released := 0
	for _, cand := range candidates {
		if released >= maxRelease {
			break
		}
		if cand.file.closeHandleIfIdleSince(now, idleTTL) {
			released++
		}
	}
}

func (fm *FileManager) policyConfig() cachePolicyConfig {
	if fm == nil {
		return defaultCachePolicyConfig()
	}
	return fm.policy
}

func (fm *FileManager) resolveFlushWorkers() int {
	if raw := strings.TrimSpace(os.Getenv("CHEETAH_FLUSH_WORKERS")); raw != "" {
		if val, err := strconv.Atoi(raw); err == nil && val > 0 {
			return val
		}
	}
	workers := runtime.NumCPU()
	if workers < 1 {
		workers = 1
	}
	return workers
}

func (fm *FileManager) flushWorker() {
	defer fm.flushWG.Done()
	for {
		select {
		case req := <-fm.flushQueue:
			if req.file != nil {
				req.file.flushSector(req.key)
			}
		case <-fm.flushStop:
			return
		}
	}
}

// Close drena la coda di flush e ferma i loop di servizio. È idempotente: i
// canali di stop si chiudono una volta sola.
func (fm *FileManager) Close() {
	if fm == nil {
		return
	}
	fm.closeOnce.Do(fm.closeInternal)
}

func (fm *FileManager) closeInternal() {
	fm.ForceCheckpoint(FileCheckpointOptions{
		DisableCache: true,
		CloseHandles: true,
	})
	if fm.limitStop != nil {
		close(fm.limitStop)
	}
	fm.limitWG.Wait()
	if fm.policyStop != nil {
		close(fm.policyStop)
	}
	fm.policyWG.Wait()
	if fm.flushStop != nil {
		close(fm.flushStop)
	}
	fm.flushWG.Wait()
}

func (fm *FileManager) enqueueFlush(file *ManagedFile, key uint64) bool {
	if fm.flushQueue == nil {
		return false
	}
	select {
	case fm.flushQueue <- flushRequest{file: file, key: key}:
		return true
	default:
		go file.flushSector(key)
		return true
	}
}

func (fm *FileManager) enforceLimit() {
	if fm.limit <= 0 {
		return
	}
	for int(fm.openHandles.Load()) > fm.limit {
		var (
			oldest    *ManagedFile
			oldestUse = int64(math.MaxInt64)
		)
		fm.files.Range(func(_, value interface{}) bool {
			file, ok := value.(*ManagedFile)
			if !ok {
				return true
			}
			if !file.canCloseHandle() {
				return true
			}
			last := file.lastUsed.Load()
			if last == 0 {
				last = time.Now().UnixNano()
			}
			if last < oldestUse {
				oldestUse = last
				oldest = file
			}
			return true
		})
		if oldest == nil {
			break
		}
		if !oldest.closeHandleIfIdle() {
			break
		}
	}
}

// isFileDescriptorExhaustion riconosce i due soli errori di open che si
// risolvono chiudendo descrittori già aperti: EMFILE (limite di processo) e
// ENFILE (limite di sistema). Ogni altro errore va propagato com'è.
func isFileDescriptorExhaustion(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE)
}

func (fm *FileManager) reclaimBatchSize() int {
	batch := minHandleReclaimBatch
	if fm != nil && fm.limit/8 > batch {
		batch = fm.limit / 8
	}
	return batch
}

// reclaimHandles chiude fino a `target` handle inattivi, dal meno usato di
// recente, per fare posto a un'apertura che ha risposto EMFILE. Restituisce
// quanti ne ha liberati.
//
// `keep` è il file che sta tentando di aprirsi e viene saltato: il chiamante ne
// tiene già handleMu. Sugli altri si usa TryLock — mai Lock — perché due
// aperture concorrenti che si sfrattassero a vicenda con lock bloccanti
// formerebbero un ciclo di attesa. Saltare un file occupato è accettabile: il
// recupero è best effort e ha altri candidati.
func (fm *FileManager) reclaimHandles(keep *ManagedFile, target int) int {
	if fm == nil || target <= 0 {
		return 0
	}
	type candidate struct {
		file *ManagedFile
		last int64
	}
	var candidates []candidate
	fm.files.Range(func(_, value interface{}) bool {
		file, ok := value.(*ManagedFile)
		if !ok || file == nil || file == keep {
			return true
		}
		last := file.lastUsed.Load()
		if last == 0 {
			// Mai usato: ultimo candidato, non il primo.
			last = math.MaxInt64
		}
		candidates = append(candidates, candidate{file: file, last: last})
		return true
	})
	if len(candidates) == 0 {
		return 0
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].last < candidates[j].last })
	released := 0
	for _, cand := range candidates {
		if released >= target {
			break
		}
		if cand.file.tryCloseIdleHandle() {
			released++
		}
	}
	return released
}

// openFileWithReclaim apre path e, se il kernel risponde EMFILE/ENFILE, chiude
// handle inattivi e riprova. È il "degrade, don't stall" di questo livello: il
// cap sui descrittori è applicato in modo asincrono e sfratta solo handle con
// refCount a zero, quindi una raffica di aperture può comunque toccare il
// limite. Senza questo recupero l'errore risaliva fino al client come
// pair_set_failed, perdendo la scrittura.
func openFileWithReclaim(fm *FileManager, path string, keep *ManagedFile) (*os.File, error) {
	return openFileWithReclaimFlags(fm, path, os.O_RDWR|os.O_CREATE, keep)
}

// openFileWithReclaimFlags è openFileWithReclaim con i flag espliciti: la
// creazione esclusiva (O_EXCL) passa di qui per avere lo stesso recupero da
// EMFILE dell'apertura ordinaria.
func openFileWithReclaimFlags(fm *FileManager, path string, flag int, keep *ManagedFile) (*os.File, error) {
	file, err := os.OpenFile(path, flag, 0644)
	if err == nil || fm == nil || !isFileDescriptorExhaustion(err) {
		return file, err
	}
	for attempt := 0; attempt < handleReclaimAttempts; attempt++ {
		if fm.reclaimHandles(keep, fm.reclaimBatchSize()) == 0 {
			break
		}
		file, err = os.OpenFile(path, flag, 0644)
		if err == nil || !isFileDescriptorExhaustion(err) {
			return file, err
		}
	}
	return nil, err
}

func (fm *FileManager) ForceCheckpoint(opts FileCheckpointOptions) int {
	if fm == nil {
		return 0
	}
	now := time.Now()
	var targets []*ManagedFile
	fm.files.Range(func(_, value interface{}) bool {
		file, ok := value.(*ManagedFile)
		if !ok || file == nil {
			return true
		}
		if opts.IdleThreshold > 0 {
			last := file.lastUsed.Load()
			if last != 0 {
				if now.Sub(time.Unix(0, last)) < opts.IdleThreshold {
					return true
				}
			}
		}
		if fm.shouldCheckpointFile(file, opts) {
			targets = append(targets, file)
		}
		return true
	})
	if len(targets) == 0 {
		return 0
	}
	workers := fm.flushWorkers
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	if workers <= 0 {
		workers = 1
	}
	jobs := make(chan *ManagedFile, workers)
	var processed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for file := range jobs {
				fm.checkpointFile(file, opts)
				processed.Add(1)
			}
		}()
	}
	for _, file := range targets {
		jobs <- file
	}
	close(jobs)
	wg.Wait()
	return int(processed.Load())
}

func (fm *FileManager) shouldCheckpointFile(file *ManagedFile, opts FileCheckpointOptions) bool {
	if file == nil {
		return false
	}
	if opts.DisableCache && file.cacheEnabled.Load() {
		return true
	}
	if opts.CloseHandles {
		return true
	}
	if file.cacheEnabled.Load() && file.hasPendingChanges() {
		return true
	}
	return false
}

func (fm *FileManager) checkpointFile(file *ManagedFile, opts FileCheckpointOptions) {
	if file == nil {
		return
	}
	if opts.DisableCache {
		file.DisableCache()
	} else if file.cacheEnabled.Load() && file.hasPendingChanges() {
		file.Flush()
	}
	if opts.CloseHandles {
		file.forceCloseHandle()
	}
}

type sectorEntry struct {
	// dataMu protegge il *contenuto* di data. cacheMu protegge la mappa e i
	// flag (dirty), ma è un RWMutex: due lettori non si escludono, quindi da
	// solo non basta a serializzare due scritture sullo stesso settore né una
	// scrittura contro la copia che il flusher porta su disco.
	dataMu sync.RWMutex
	data   []byte
	dirty  bool
	// version conta le scritture (sotto cacheMu): il flusher dichiara pulito il
	// settore solo se è ancora alla versione che ha copiato. Prima il confronto
	// era sull'orario dell'ultima scrittura, che due scritture nello stesso
	// microsecondo condividono.
	version uint64
	// flushMu serializza le scritture su disco dello stesso settore: con due
	// flush in volo la copia più vecchia poteva arrivare per ultima e restare
	// su disco con il settore già dichiarato pulito.
	flushMu    sync.Mutex
	lastAccess int64
	lastWrite  int64
	readHits   uint64
	writeHits  uint64
}

// readInto copia dal settore verso p sotto il lock del contenuto.
func (e *sectorEntry) readInto(p []byte, offset int64) {
	e.dataMu.RLock()
	defer e.dataMu.RUnlock()
	if int64(len(e.data)) <= offset {
		for i := range p {
			p[i] = 0
		}
		return
	}
	copy(p, e.data[offset:])
}

// writeFrom copia p dentro il settore sotto il lock del contenuto.
func (e *sectorEntry) writeFrom(p []byte, offset int64) {
	e.dataMu.Lock()
	defer e.dataMu.Unlock()
	if int64(len(e.data)) <= offset {
		return
	}
	copy(e.data[offset:], p)
}

// clone restituisce una copia stabile del settore per la scrittura su disco.
func (e *sectorEntry) clone() []byte {
	e.dataMu.RLock()
	defer e.dataMu.RUnlock()
	return append([]byte(nil), e.data...)
}

type ManagedFile struct {
	path    string
	opts    ManagedFileOptions
	manager *FileManager

	// file è protetto da handleMu: chi legge o scrive tiene il lock in
	// lettura per tutta l'operazione, chi chiude lo prende in scrittura.
	file     *os.File
	handleMu sync.RWMutex

	cacheMu    sync.RWMutex
	sectors    map[uint64]*sectorEntry
	maxSectors int
	sectorSize int64
	stats      *ioAverages

	pendingMu sync.Mutex
	pending   map[uint64]struct{}

	refCount atomic.Int32
	lastUsed atomic.Int64

	cacheEnabled atomic.Bool

	// created è vero quando questo NewManagedFile ha creato il file: il
	// contenuto è noto (vuoto, o zeri fino a PreallocateSize) e chi lo apre
	// può saltare la lettura dell'intestazione.
	created bool
	// directMu separa l'IO che salta la cache (RLock) dal momento in cui la cache
	// si accende o si spegne (Lock): vedi SetCacheEnabled. Va preso prima di
	// handleMu, e chi passa dalla cache non lo tocca.
	directMu sync.RWMutex
	// discarded (sotto handleMu) vieta di riaprire il file: vedi discard.
	discarded bool
}

var errFileDiscarded = errors.New("file_discarded")

func NewManagedFile(manager *FileManager, path string, opts ManagedFileOptions) (*ManagedFile, error) {
	if opts.SectorSize <= 0 {
		opts.SectorSize = defaultSectorSize
	}
	if opts.MaxCachedSectors <= 0 {
		opts.MaxCachedSectors = defaultMaxCachedSectors
	}
	mf := &ManagedFile{
		path:       path,
		opts:       opts,
		manager:    manager,
		sectors:    make(map[uint64]*sectorEntry),
		maxSectors: opts.MaxCachedSectors,
		sectorSize: opts.SectorSize,
	}
	statsWindow := defaultCachePolicyConfig().statsWindow
	if manager != nil {
		statsWindow = manager.policy.statsWindow
	}
	mf.stats = newIOAverages(statsWindow)
	mf.cacheEnabled.Store(opts.CacheEnabled)
	if mf.cacheEnabled.Load() {
		if opts.FlushInterval <= 0 {
			opts.FlushInterval = 50 * time.Millisecond
		}
		mf.opts.FlushInterval = opts.FlushInterval
		mf.pending = make(map[uint64]struct{})
	}
	if manager != nil {
		manager.register(mf)
	}
	if err := mf.ensureFileExists(opts.PreallocateSize); err != nil {
		return nil, err
	}
	return mf, nil
}

// ensureFileExists crea il file se manca, con una sola open(O_CREATE|O_EXCL):
// EEXIST vuol dire "esiste già" e il file resta chiuso fino al primo IO, come
// prima. Un file appena creato invece tiene il suo descrittore: la vecchia
// sequenza stat → mkdir → open → close → open (alla prima lettura) costava a
// ogni nuovo nodo del trie due aperture, e la riapertura immediata di un file
// appena chiuso era su APFS la syscall più lenta dell'intero inserimento
// (~80% di un PAIR_SET su una chiave nuova).
func (mf *ManagedFile) ensureFileExists(preallocate int64) error {
	const flag = os.O_RDWR | os.O_CREATE | os.O_EXCL
	file, err := openFileWithReclaimFlags(mf.manager, mf.path, flag, mf)
	if errors.Is(err, fs.ErrNotExist) {
		if mkErr := os.MkdirAll(filepath.Dir(mf.path), 0755); mkErr != nil {
			return mkErr
		}
		file, err = openFileWithReclaimFlags(mf.manager, mf.path, flag, mf)
	}
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if preallocate > 0 {
		if err := file.Truncate(preallocate); err != nil {
			file.Close()
			return err
		}
	}
	mf.handleMu.Lock()
	mf.file = file
	mf.created = true
	mf.touch()
	mf.handleMu.Unlock()
	if mf.manager != nil {
		mf.manager.handleOpened()
	}
	return nil
}

// Created dice se il file è stato creato da questa istanza (vedi created).
func (mf *ManagedFile) Created() bool {
	return mf != nil && mf.created
}

// openWithReclaim apre il file di questo ManagedFile tollerando l'esaurimento
// dei descrittori. Non tocca mf.file: chi chiama decide se conservarlo.
func (mf *ManagedFile) openWithReclaim() (*os.File, error) {
	return openFileWithReclaim(mf.manager, mf.path, mf)
}

func (mf *ManagedFile) touch() {
	mf.lastUsed.Store(coarseNowNanos())
}

// coarseNowNanos è un orologio a bassa risoluzione (coarseClockResolution)
// per i timestamp di sola contabilità: ultimo uso di un handle o di un nodo,
// LRU dei settori, medie mobili dell'IO. Tutti i loro consumatori ragionano
// in secondi o in finestre, mentre time.Now su ogni IO pesava quasi un quinto
// della CPU di un GRAPH_RECALL (walltime + nanotime a ogni lettura).
func coarseNowNanos() int64 {
	coarseClockOnce.Do(startCoarseClock)
	return coarseClockNanos.Load()
}

const coarseClockResolution = 10 * time.Millisecond

var (
	coarseClockNanos atomic.Int64
	coarseClockOnce  sync.Once
)

func startCoarseClock() {
	coarseClockNanos.Store(time.Now().UnixNano())
	go func() {
		ticker := time.NewTicker(coarseClockResolution)
		for now := range ticker.C {
			coarseClockNanos.Store(now.UnixNano())
		}
	}()
}

// acquireHandle restituisce il descrittore aperto insieme alla funzione di
// rilascio. handleMu resta preso (in lettura sul percorso caldo) finché non si
// chiama release: nessuna chiusura concorrente — idle close, cap sui
// descrittori, FILE_CHECKPOINT close_handles — può quindi azzerare mf.file
// mentre l'operazione è in corso, e la lettura del campo non è più una race.
// handleLease è il pin restituito da acquireHandle. È un valore, non una
// closure: la closure di prima costava un'allocazione a ogni ReadAt/WriteAt,
// cioè a ogni IO del motore (la prima voce del profilo di allocazione di un
// GRAPH_RECALL).
type handleLease struct {
	mf        *ManagedFile
	exclusive bool
}

func (l handleLease) release() {
	l.mf.refCount.Add(-1)
	if l.exclusive {
		l.mf.handleMu.Unlock()
		return
	}
	l.mf.handleMu.RUnlock()
}

func (mf *ManagedFile) acquireHandle() (*os.File, handleLease, error) {
	mf.handleMu.RLock()
	if mf.file != nil {
		file := mf.file
		mf.refCount.Add(1)
		mf.touch()
		return file, handleLease{mf: mf}, nil
	}
	mf.handleMu.RUnlock()

	mf.handleMu.Lock()
	if mf.discarded {
		mf.handleMu.Unlock()
		return nil, handleLease{}, errFileDiscarded
	}
	if mf.file == nil {
		file, err := mf.openWithReclaim()
		if err != nil {
			mf.handleMu.Unlock()
			return nil, handleLease{}, err
		}
		mf.file = file
		if mf.manager != nil {
			mf.manager.handleOpened()
		}
	}
	file := mf.file
	mf.refCount.Add(1)
	mf.touch()
	return file, handleLease{mf: mf, exclusive: true}, nil
}

// syncHandle esegue fsync sotto handleMu, così l'fsync non può cadere su un
// descrittore chiuso (ed eventualmente già riciclato) da un altro goroutine.
func (mf *ManagedFile) syncHandle() {
	mf.handleMu.RLock()
	defer mf.handleMu.RUnlock()
	if mf.file != nil {
		_ = mf.file.Sync()
	}
}

func (mf *ManagedFile) canCloseHandle() bool {
	mf.handleMu.RLock()
	defer mf.handleMu.RUnlock()
	return mf.file != nil && mf.refCount.Load() == 0
}

func (mf *ManagedFile) closeHandleIfIdle() bool {
	return mf.closeHandle(true)
}

func (mf *ManagedFile) forceCloseHandle() {
	mf.handleMu.Lock()
	defer mf.handleMu.Unlock()
	if mf.file == nil {
		return
	}
	mf.file.Close()
	mf.file = nil
	if mf.manager != nil {
		mf.manager.handleClosed()
	}
}

// tryCloseIdleHandle è closeHandle(force) senza attesa: se handleMu è già preso
// il file viene saltato invece di bloccare. Serve al recupero da EMFILE, dove
// chi chiama tiene l'handleMu di un *altro* file e un Lock bloccante aprirebbe
// un ciclo di attesa fra due aperture concorrenti.
func (mf *ManagedFile) tryCloseIdleHandle() bool {
	if mf == nil {
		return false
	}
	if !mf.handleMu.TryLock() {
		return false
	}
	defer mf.handleMu.Unlock()
	if mf.file == nil || mf.refCount.Load() > 0 {
		return false
	}
	mf.file.Close()
	mf.file = nil
	if mf.manager != nil {
		mf.manager.handleClosed()
	}
	return true
}

func (mf *ManagedFile) closeHandle(force bool) bool {
	if mf == nil {
		return false
	}
	mf.handleMu.Lock()
	defer mf.handleMu.Unlock()
	if mf.file == nil || mf.refCount.Load() > 0 {
		return false
	}
	if !force && mf.hasPendingChanges() {
		return false
	}
	mf.file.Close()
	mf.file = nil
	if mf.manager != nil {
		mf.manager.handleClosed()
	}
	return true
}

func (mf *ManagedFile) closeHandleIfIdleSince(now time.Time, idle time.Duration) bool {
	if mf == nil || idle <= 0 {
		return false
	}
	last := mf.lastUsed.Load()
	if last == 0 {
		return false
	}
	if now.Sub(time.Unix(0, last)) < idle {
		return false
	}
	return mf.closeHandle(false)
}

func (mf *ManagedFile) hasPendingChanges() bool {
	if mf == nil || !mf.cacheEnabled.Load() {
		return false
	}
	if mf.hasPendingFlushes() {
		return true
	}
	return mf.hasDirtySectors()
}

func (mf *ManagedFile) hasPendingFlushes() bool {
	if mf == nil {
		return false
	}
	mf.pendingMu.Lock()
	defer mf.pendingMu.Unlock()
	return len(mf.pending) > 0
}

func (mf *ManagedFile) hasDirtySectors() bool {
	if mf == nil || !mf.cacheEnabled.Load() {
		return false
	}
	mf.cacheMu.RLock()
	defer mf.cacheMu.RUnlock()
	for _, entry := range mf.sectors {
		if entry != nil && entry.dirty {
			return true
		}
	}
	return false
}

func (mf *ManagedFile) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	direct := mf.enterDirect()
	if direct {
		defer mf.directMu.RUnlock()
	}
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return 0, err
	}
	defer lease.release()
	if direct {
		return file.ReadAt(p, off)
	}
	return mf.readWithCache(file, p, off)
}

// enterDirect dice se l'IO deve saltare la cache; se sì tiene directMu in
// lettura, e tocca al chiamante lasciarlo. Durante uno spegnimento aspetta: fino
// ad allora su disco manca ciò che è solo in cache.
func (mf *ManagedFile) enterDirect() bool {
	if mf.cacheEnabled.Load() {
		return false
	}
	mf.directMu.RLock()
	if mf.cacheEnabled.Load() {
		mf.directMu.RUnlock()
		return false
	}
	return true
}

func (mf *ManagedFile) readWithCache(file *os.File, p []byte, off int64) (int, error) {
	read := 0
	for read < len(p) {
		sectorIdx := (off + int64(read)) / mf.sectorSize
		sectorOffset := (off + int64(read)) % mf.sectorSize
		chunk := int(min64(mf.sectorSize-sectorOffset, int64(len(p)-read)))
		entry, err := mf.getSector(file, sectorIdx)
		if err != nil && !errors.Is(err, io.EOF) {
			return read, err
		}
		if entry == nil {
			for i := 0; i < chunk; i++ {
				p[read+i] = 0
			}
		} else {
			entry.readInto(p[read:read+chunk], sectorOffset)
		}
		read += chunk
		if err == io.EOF {
			break
		}
	}
	if read < len(p) {
		return read, io.EOF
	}
	return read, nil
}

// readThrough legge senza far entrare settori in cache: un settore già presente
// (forse sporco) viene copiato, il resto arriva da una pread della sola parte
// richiesta. Serve a chi tiene già in memoria la propria copia di ciò che legge
// — i nodi del trie — dove caricare 4 KiB per usarne 256 riempirebbe la cache
// di scrittura di settori che nessuno rilegge.
//
// Ciò che manca oltre la fine del file si legge zero. Chi chiama deve già
// escludere scritture concorrenti sullo stesso intervallo.
func (mf *ManagedFile) readThrough(p []byte, off int64) error {
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return err
	}
	defer lease.release()
	for read := 0; read < len(p); {
		at := off + int64(read)
		chunk := int(min64(mf.sectorSize-at%mf.sectorSize, int64(len(p)-read)))
		part := p[read : read+chunk]
		mf.cacheMu.RLock()
		entry := mf.sectors[uint64(at/mf.sectorSize)]
		mf.cacheMu.RUnlock()
		if entry != nil {
			entry.readInto(part, at%mf.sectorSize)
		} else {
			n, err := file.ReadAt(part, at)
			if err != nil && err != io.EOF {
				return err
			}
			clear(part[n:])
		}
		read += chunk
	}
	return nil
}

// flushRange porta subito al sistema operativo i settori sporchi che coprono
// l'intervallo, senza fsync. Dà un ordine fra due scritture altrimenti
// asincrone: prima il dato, poi il puntatore che lo rende raggiungibile.
func (mf *ManagedFile) flushRange(off, size int64) {
	if size <= 0 {
		return
	}
	if mf.enterDirect() {
		// Cache spenta, e spegnendosi ha già scritto tutto.
		mf.directMu.RUnlock()
		return
	}
	for sector := off / mf.sectorSize; sector <= (off+size-1)/mf.sectorSize; sector++ {
		mf.flushSectorImmediate(uint64(sector))
	}
}

func (mf *ManagedFile) WriteAt(p []byte, off int64) (int, error) {
	written := 0
	for written < len(p) {
		var n int
		var err error
		if mf.enterDirect() {
			n, err = mf.writeDirect(p[written:], off+int64(written))
			mf.directMu.RUnlock()
		} else {
			n, err = mf.writeWithCache(p[written:], off+int64(written))
		}
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

func (mf *ManagedFile) writeDirect(p []byte, off int64) (int, error) {
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return 0, err
	}
	defer lease.release()
	if mf.opts.BeforeWrite != nil {
		if err := mf.opts.BeforeWrite(); err != nil {
			return 0, err
		}
	}
	n, err := file.WriteAt(p, off)
	if err == nil {
		mf.touch()
	}
	return n, err
}

// writeWithCache si ferma prima della fine, senza errore, se la cache viene
// spenta: il resto lo riprende WriteAt per la via diretta, che vuole directMu e
// quindi il descrittore già lasciato.
func (mf *ManagedFile) writeWithCache(p []byte, off int64) (int, error) {
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return 0, err
	}
	defer lease.release()
	written := 0
	for written < len(p) {
		sectorIdx := (off + int64(written)) / mf.sectorSize
		sectorOffset := (off + int64(written)) % mf.sectorSize
		chunk := int(min64(mf.sectorSize-sectorOffset, int64(len(p)-written)))
		entry, err := mf.ensureSector(file, sectorIdx)
		if err != nil {
			return written, err
		}
		stored, cached := mf.storeInSector(entry, sectorIdx, p[written:written+chunk], sectorOffset)
		if !cached {
			return written, nil
		}
		if stored {
			written += chunk
		}
	}
	return written, nil
}

// storeInSector copia p nel settore e lo marca sporco in un solo passo sotto
// cacheMu. I due gesti erano separati, e in mezzo il settore era ancora pulito:
// uno sfratto poteva toglierlo dalla mappa e la marcatura ne creava uno nuovo
// pieno di zeri, che finiva su disco al posto dei dati. stored è falso quando
// il settore non è più quello in cache e va ripreso; cached lo è quando la
// cache non c'è più.
func (mf *ManagedFile) storeInSector(entry *sectorEntry, idx int64, p []byte, offset int64) (stored, cached bool) {
	key := uint64(idx)
	ts := coarseNowNanos()
	mf.cacheMu.Lock()
	if !mf.cacheEnabled.Load() || mf.sectors == nil {
		mf.cacheMu.Unlock()
		return false, false
	}
	if mf.sectors[key] != entry {
		mf.cacheMu.Unlock()
		return false, true
	}
	entry.writeFrom(p, offset)
	entry.dirty = true
	entry.version++
	atomic.StoreInt64(&entry.lastAccess, ts)
	atomic.StoreInt64(&entry.lastWrite, ts)
	entry.writeHits++
	mf.cacheMu.Unlock()
	mf.recordWrite(time.Unix(0, ts))
	mf.queueFlush(key)
	return true, true
}

func (mf *ManagedFile) ensureSector(file *os.File, idx int64) (*sectorEntry, error) {
	entry, err := mf.getSector(file, idx)
	if entry != nil {
		// Un settore a cavallo della fine del file arriva insieme a io.EOF, ma
		// per chi scrive è un settore come gli altri.
		return entry, nil
	}
	if err != io.EOF {
		return nil, err
	}
	// create zero-filled sector when EOF and no data
	mf.cacheMu.Lock()
	defer mf.cacheMu.Unlock()
	entry, ok := mf.sectors[uint64(idx)]
	if !ok {
		entry = &sectorEntry{data: make([]byte, mf.sectorSize)}
		mf.admitSector(uint64(idx), entry)
	}
	atomic.StoreInt64(&entry.lastAccess, time.Now().UnixNano())
	return entry, nil
}

func (mf *ManagedFile) getSector(file *os.File, idx int64) (*sectorEntry, error) {
	key := uint64(idx)
	mf.cacheMu.RLock()
	if entry, ok := mf.sectors[key]; ok {
		ts := coarseNowNanos()
		atomic.StoreInt64(&entry.lastAccess, ts)
		atomic.AddUint64(&entry.readHits, 1)
		mf.cacheMu.RUnlock()
		mf.recordRead(time.Unix(0, ts))
		return entry, nil
	}
	mf.cacheMu.RUnlock()

	mf.cacheMu.Lock()
	if entry, ok := mf.sectors[key]; ok {
		ts := coarseNowNanos()
		atomic.StoreInt64(&entry.lastAccess, ts)
		atomic.AddUint64(&entry.readHits, 1)
		mf.cacheMu.Unlock()
		mf.recordRead(time.Unix(0, ts))
		return entry, nil
	}
	data := make([]byte, mf.sectorSize)
	n, err := file.ReadAt(data, int64(idx)*mf.sectorSize)
	if err != nil && err != io.EOF {
		mf.cacheMu.Unlock()
		return nil, err
	}
	if n == 0 && err == io.EOF {
		mf.cacheMu.Unlock()
		return nil, io.EOF
	}
	if n < len(data) {
		for i := n; i < len(data); i++ {
			data[i] = 0
		}
	}
	entry := &sectorEntry{data: data}
	ts := time.Now().UnixNano()
	atomic.StoreInt64(&entry.lastAccess, ts)
	entry.readHits = 1
	mf.admitSector(key, entry)
	mf.cacheMu.Unlock()
	mf.recordRead(time.Unix(0, ts))
	return entry, err
}

// admitSector mette un settore in cache, se è ancora accesa. A cache spenta le
// scritture vanno su disco senza passare di qui: un settore rimasto nella mappa
// tornerebbe vecchio alla riaccensione. Il chiamante tiene cacheMu.
func (mf *ManagedFile) admitSector(key uint64, entry *sectorEntry) {
	if !mf.cacheEnabled.Load() || mf.sectors == nil {
		return
	}
	mf.sectors[key] = entry
	mf.evictIfNeeded(key)
}

// evictIfNeeded riporta la cache sotto il tetto. keep è il settore appena
// caricato: ha un solo accesso, quindi il punteggio più basso, e senza
// l'eccezione sarebbe il primo a uscire proprio mentre il chiamante lo usa.
func (mf *ManagedFile) evictIfNeeded(keep uint64) {
	if len(mf.sectors) <= mf.maxSectors {
		return
	}
	excess := len(mf.sectors) - mf.maxSectors
	if excess <= 0 {
		return
	}
	cfg := mf.currentPolicy()
	now := time.Now()
	type candidate struct {
		key   uint64
		score float64
	}
	candidates := make([]candidate, 0, len(mf.sectors))
	for key, entry := range mf.sectors {
		if entry == nil || entry.dirty || key == keep {
			continue
		}
		score := usageScore(entry, now, cfg)
		candidates = append(candidates, candidate{key: key, score: score})
	}
	if len(candidates) == 0 {
		return
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].score < candidates[j].score })
	// Si libera un ottavo in più dell'eccesso: valutare e ordinare tutti i
	// settori per cacciarne uno solo rifaceva l'intero lavoro a ogni miss, che
	// su un file condiviso da migliaia di nodi è quasi ogni scrittura.
	excess += mf.maxSectors / 8
	if excess > len(candidates) {
		excess = len(candidates)
	}
	for i := 0; i < excess; i++ {
		delete(mf.sectors, candidates[i].key)
	}
}

func (mf *ManagedFile) queueFlush(key uint64) {
	mf.pendingMu.Lock()
	if mf.pending == nil {
		mf.pending = make(map[uint64]struct{})
	}
	if _, exists := mf.pending[key]; exists {
		mf.pendingMu.Unlock()
		return
	}
	mf.pending[key] = struct{}{}
	mf.pendingMu.Unlock()
	if mf.manager != nil && mf.manager.enqueueFlush(mf, key) {
		return
	}
	go mf.flushSector(key)
}

func (mf *ManagedFile) flushSector(key uint64) {
	mf.flushSectorInternal(key, false)
}

func (mf *ManagedFile) flushSectorImmediate(key uint64) {
	mf.flushSectorInternal(key, true)
}

func (mf *ManagedFile) flushSectorInternal(key uint64, force bool) {
	for {
		delay, hasData := mf.flushDelayForKey(key)
		if !hasData {
			// Come sotto: tolta la prenotazione si riguarda, perché chi ha
			// scritto nel frattempo l'ha trovata ancora presa.
			mf.clearPendingKey(key)
			if _, dirtied := mf.flushDelayForKey(key); dirtied {
				mf.queueFlush(key)
			}
			return
		}
		if force || delay <= 0 {
			break
		}
		time.Sleep(delay)
	}

	// La prenotazione si toglie prima di copiare: una scrittura che arriva da
	// qui in poi trova la coda libera e si prenota da sola. Toglierla alla fine
	// lasciava sporco e senza flush il settore scritto in quell'ultimo tratto.
	mf.clearPendingKey(key)
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return
	}
	defer lease.release()
	if !mf.flushEntry(file, key) {
		mf.queueFlush(key)
	}
}

// flushEntry scrive il settore se è sporco. Restituisce false se c'è ancora
// qualcosa da scrivere.
func (mf *ManagedFile) flushEntry(file *os.File, key uint64) bool {
	mf.cacheMu.RLock()
	entry := mf.sectors[key]
	mf.cacheMu.RUnlock()
	if entry == nil {
		return true
	}
	entry.flushMu.Lock()
	defer entry.flushMu.Unlock()
	mf.cacheMu.RLock()
	dirty, version := entry.dirty, entry.version
	var buf []byte
	if dirty {
		buf = entry.clone()
	}
	mf.cacheMu.RUnlock()
	if !dirty {
		return true
	}
	if mf.opts.BeforeWrite != nil {
		if err := mf.opts.BeforeWrite(); err != nil {
			logErrorf("flush %s: %v", mf.path, err)
			return false
		}
	}
	if _, err := file.WriteAt(buf, int64(key)*mf.sectorSize); err != nil {
		return false
	}
	mf.cacheMu.Lock()
	defer mf.cacheMu.Unlock()
	if entry.version != version {
		return false
	}
	entry.dirty = false
	return true
}

func (mf *ManagedFile) flushDelayForKey(key uint64) (time.Duration, bool) {
	if mf == nil {
		return 0, false
	}
	mf.cacheMu.RLock()
	entry, ok := mf.sectors[key]
	if !ok || entry == nil || !entry.dirty {
		mf.cacheMu.RUnlock()
		return 0, false
	}
	var delay time.Duration
	if mf.opts.FlushInterval > 0 {
		last := atomic.LoadInt64(&entry.lastWrite)
		if last > 0 {
			elapsed := time.Since(time.Unix(0, last))
			if elapsed < mf.opts.FlushInterval {
				delay = mf.opts.FlushInterval - elapsed
			}
		}
	}
	mf.cacheMu.RUnlock()
	return delay, true
}

func (mf *ManagedFile) clearPendingKey(key uint64) {
	mf.pendingMu.Lock()
	if mf.pending != nil {
		delete(mf.pending, key)
	}
	mf.pendingMu.Unlock()
}

func (mf *ManagedFile) Flush() {
	mf.flushDirtySectors()
	mf.syncHandle()
}

// flushDirtySectors scrive i settori sporchi senza fsync.
func (mf *ManagedFile) flushDirtySectors() {
	if !mf.cacheEnabled.Load() {
		return
	}
	mf.cacheMu.RLock()
	dirtyKeys := make([]uint64, 0, len(mf.sectors))
	for key, entry := range mf.sectors {
		if entry.dirty {
			dirtyKeys = append(dirtyKeys, key)
		}
	}
	mf.cacheMu.RUnlock()
	for _, key := range dirtyKeys {
		mf.flushSectorImmediate(key)
	}
}

// flushRemainingSectors scrive ciò che è ancora sporco a cache già spenta.
func (mf *ManagedFile) flushRemainingSectors() {
	mf.cacheMu.RLock()
	var keys []uint64
	for key, entry := range mf.sectors {
		if entry.dirty {
			keys = append(keys, key)
		}
	}
	mf.cacheMu.RUnlock()
	if len(keys) == 0 {
		return
	}
	file, lease, err := mf.acquireHandle()
	if err != nil {
		logErrorf("flush %s: %v", mf.path, err)
		return
	}
	defer lease.release()
	for _, key := range keys {
		if !mf.flushEntry(file, key) {
			logErrorf("flush %s: sector %d not written", mf.path, key)
		}
	}
}

func (mf *ManagedFile) Close() {
	mf.Flush()
	mf.forceCloseHandle()
}

// persist porta il file su disco con fsync e dice se ci è riuscito. Flush tace
// sugli errori: chi sta per cancellare l'unica altra copia dei dati deve sapere.
func (mf *ManagedFile) persist() error {
	mf.flushRemainingSectors()
	mf.cacheMu.RLock()
	dirty := 0
	for _, entry := range mf.sectors {
		if entry.dirty {
			dirty++
		}
	}
	mf.cacheMu.RUnlock()
	if dirty > 0 {
		return fmt.Errorf("%s: %d sectors not written", mf.path, dirty)
	}
	file, lease, err := mf.acquireHandle()
	if err != nil {
		return err
	}
	defer lease.release()
	return file.Sync()
}

// discard abbandona il file senza scaricarlo, perché sta per essere cancellato
// o lo è già. Un flush rimasto in coda lo riaprirebbe con O_CREATE, facendo
// ricomparire un file morto o scrivendo un settore vecchio dentro quello nuovo
// che nel frattempo ne ha preso il nome: per questo non si riapre più.
func (mf *ManagedFile) discard() {
	mf.handleMu.Lock()
	mf.discarded = true
	if mf.file != nil {
		mf.file.Close()
		mf.file = nil
		if mf.manager != nil {
			mf.manager.handleClosed()
		}
	}
	mf.handleMu.Unlock()
	mf.cacheMu.Lock()
	mf.cacheEnabled.Store(false)
	mf.sectors = nil
	mf.cacheMu.Unlock()
	if mf.manager != nil {
		mf.manager.files.CompareAndDelete(mf.path, mf)
	}
}

// SetCacheEnabled accende o spegne la cache dei settori. Tiene directMu per tutto
// il passaggio: spento il flag restano settori da scrivere, e una scrittura
// diretta arrivata in mezzo verrebbe coperta dalla loro copia più vecchia.
func (mf *ManagedFile) SetCacheEnabled(enabled bool) {
	mf.switchCache(enabled)
	if !enabled {
		mf.syncHandle()
	}
}

func (mf *ManagedFile) switchCache(enabled bool) {
	mf.directMu.Lock()
	defer mf.directMu.Unlock()
	if enabled {
		if mf.cacheEnabled.Load() {
			return
		}
		mf.cacheMu.Lock()
		mf.sectors = make(map[uint64]*sectorEntry)
		mf.cacheMu.Unlock()
		mf.pendingMu.Lock()
		if mf.pending == nil {
			mf.pending = make(map[uint64]struct{})
		}
		mf.pendingMu.Unlock()
		mf.cacheEnabled.Store(true)
		mf.opts.CacheEnabled = true
		return
	}

	if !mf.cacheEnabled.Load() {
		return
	}
	mf.flushDirtySectors()
	mf.cacheEnabled.Store(false)
	mf.opts.CacheEnabled = false
	// Da qui nessuno sporca più settori (storeInSector ricontrolla il flag
	// sotto cacheMu): un secondo passaggio raccoglie quelli scritti durante il
	// primo, che altrimenti sparirebbero con la mappa.
	mf.flushRemainingSectors()
	mf.cacheMu.Lock()
	mf.sectors = nil
	mf.cacheMu.Unlock()
	mf.pendingMu.Lock()
	mf.pending = nil
	mf.pendingMu.Unlock()
}

func (mf *ManagedFile) DisableCache() {
	mf.SetCacheEnabled(false)
}

func (mf *ManagedFile) applyCachePolicy(now time.Time, cfg cachePolicyConfig, memoryPressure bool) {
	if mf == nil || !mf.cacheEnabled.Load() {
		return
	}
	if cfg.statsWindow <= 0 {
		cfg.statsWindow = time.Duration(cacheStatsSecondsDefault) * time.Second
	}
	mf.cacheMu.RLock()
	if len(mf.sectors) == 0 {
		mf.cacheMu.RUnlock()
		return
	}
	type candidate struct {
		key   uint64
		score float64
	}
	idleKeys := make([]uint64, 0)
	forcedKeys := make([]uint64, 0)
	candidates := make([]candidate, 0, len(mf.sectors))
	totalScore := 0.0
	for key, entry := range mf.sectors {
		if entry == nil {
			continue
		}
		lastAccess := time.Unix(0, atomic.LoadInt64(&entry.lastAccess))
		age := now.Sub(lastAccess)
		if cfg.forceTTL > 0 && age >= cfg.forceTTL {
			forcedKeys = append(forcedKeys, key)
			continue
		}
		if cfg.idleTTL > 0 && age >= cfg.idleTTL {
			idleKeys = append(idleKeys, key)
			continue
		}
		score := usageScore(entry, now, cfg)
		totalScore += score
		candidates = append(candidates, candidate{key: key, score: score})
	}
	mf.cacheMu.RUnlock()

	for _, key := range forcedKeys {
		mf.flushAndDrop(key)
	}
	for _, key := range idleKeys {
		mf.flushAndDrop(key)
	}

	if len(candidates) == 0 {
		return
	}
	current := mf.cachedSectorCount()
	target := mf.maxSectors
	if target <= 0 {
		target = defaultMaxCachedSectors
	}
	avgScore := totalScore / float64(len(candidates))
	threshold := avgScore
	if mf.stats != nil {
		if need := mf.stats.needScore(cfg); need > threshold {
			threshold = need
		}
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].score < candidates[j].score })
	for _, cand := range candidates {
		if current <= target && (!memoryPressure || cand.score >= threshold) {
			break
		}
		if mf.flushAndDrop(cand.key) {
			current--
		}
	}
}

func (mf *ManagedFile) flushAndDrop(key uint64) bool {
	mf.flushSectorImmediate(key)
	mf.cacheMu.Lock()
	defer mf.cacheMu.Unlock()
	if entry, ok := mf.sectors[key]; ok {
		if entry.dirty {
			// Riscritto dopo il flush: buttarlo adesso perderebbe la scrittura.
			return false
		}
		// Solo rimozione dalla mappa: azzerare entry.data correrebbe con un
		// lettore che ha già il puntatore all'entry. Il GC la libera appena
		// nessuno la riferisce.
		delete(mf.sectors, key)
		return true
	}
	return false
}

func (mf *ManagedFile) cachedSectorCount() int {
	mf.cacheMu.RLock()
	defer mf.cacheMu.RUnlock()
	return len(mf.sectors)
}

func (mf *ManagedFile) currentPolicy() cachePolicyConfig {
	if mf == nil {
		return defaultCachePolicyConfig()
	}
	if mf.manager != nil {
		return mf.manager.policyConfig()
	}
	return defaultCachePolicyConfig()
}

func usageScore(entry *sectorEntry, now time.Time, cfg cachePolicyConfig) float64 {
	if entry == nil {
		return 0
	}
	reads := float64(atomic.LoadUint64(&entry.readHits))
	writes := float64(atomic.LoadUint64(&entry.writeHits))
	score := writes*cfg.writeWeight + reads*cfg.readWeight
	if cfg.statsWindow > 0 {
		last := atomic.LoadInt64(&entry.lastAccess)
		if last > 0 {
			age := now.Sub(time.Unix(0, last))
			if age > 0 {
				decay := math.Exp(-float64(age) / float64(cfg.statsWindow))
				score *= decay
			}
		}
	}
	return score
}

func (mf *ManagedFile) recordRead(now time.Time) {
	if mf == nil || mf.stats == nil {
		return
	}
	mf.stats.recordRead(1, now)
}

func (mf *ManagedFile) recordWrite(now time.Time) {
	if mf == nil || mf.stats == nil {
		return
	}
	mf.stats.recordWrite(1, now)
}

type ioAverages struct {
	window time.Duration
	mu     sync.Mutex
	reads  movingAverage
	writes movingAverage

	// Le letture dello stesso tick dell'orologio grossolano si contano con
	// un'add atomica e si piegano nella media una volta per tick: dentro un
	// tick il fattore di decadimento è 1, quindi il risultato non cambia, ma
	// il nodo radice del trie non prende più un mutex a ogni settore letto.
	pendingReads atomic.Uint64
	pendingTick  atomic.Int64
	// Stesso conto per le scritture.
	pendingWrites    atomic.Uint64
	pendingWriteTick atomic.Int64
}

func newIOAverages(window time.Duration) *ioAverages {
	if window <= 0 {
		window = time.Duration(cacheStatsSecondsDefault) * time.Second
	}
	return &ioAverages{window: window}
}

func (avg *ioAverages) recordRead(count float64, now time.Time) {
	if avg == nil {
		return
	}
	ts := now.UnixNano()
	if count >= 1 && count == math.Trunc(count) && avg.pendingTick.Load() == ts {
		avg.pendingReads.Add(uint64(count))
		return
	}
	avg.mu.Lock()
	defer avg.mu.Unlock()
	avg.foldReadsLocked()
	avg.pendingTick.Store(ts)
	avg.reads.add(count, now, avg.window)
}

func (avg *ioAverages) foldReadsLocked() {
	if n := avg.pendingReads.Swap(0); n > 0 {
		avg.reads.add(float64(n), time.Unix(0, avg.pendingTick.Load()), avg.window)
	}
}

func (avg *ioAverages) recordWrite(count float64, now time.Time) {
	if avg == nil {
		return
	}
	ts := now.UnixNano()
	if count >= 1 && count == math.Trunc(count) && avg.pendingWriteTick.Load() == ts {
		avg.pendingWrites.Add(uint64(count))
		return
	}
	avg.mu.Lock()
	defer avg.mu.Unlock()
	avg.foldWritesLocked()
	avg.pendingWriteTick.Store(ts)
	avg.writes.add(count, now, avg.window)
}

func (avg *ioAverages) foldWritesLocked() {
	if n := avg.pendingWrites.Swap(0); n > 0 {
		avg.writes.add(float64(n), time.Unix(0, avg.pendingWriteTick.Load()), avg.window)
	}
}

func (avg *ioAverages) needScore(cfg cachePolicyConfig) float64 {
	if avg == nil {
		return 0
	}
	avg.mu.Lock()
	defer avg.mu.Unlock()
	avg.foldReadsLocked()
	avg.foldWritesLocked()
	return avg.writes.value*cfg.writeWeight + avg.reads.value*cfg.readWeight
}

type movingAverage struct {
	value float64
	last  time.Time
}

func (ma *movingAverage) add(amount float64, now time.Time, window time.Duration) {
	if window <= 0 {
		ma.value += amount
		ma.last = now
		return
	}
	if ma.last.IsZero() {
		ma.value = amount
		ma.last = now
		return
	}
	elapsed := now.Sub(ma.last)
	if elapsed < 0 {
		elapsed = 0
	}
	decay := math.Exp(-float64(elapsed) / float64(window))
	ma.value = ma.value*decay + amount
	ma.last = now
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
