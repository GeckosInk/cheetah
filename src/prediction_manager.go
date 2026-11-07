package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

var tableNameSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_\-]`)

type PredictionManager struct {
	basePath string
	mu       sync.Mutex
	tables   map[string]*PredictionTable

	// onDisk elenca, per nome, le tabelle presenti nella directory del
	// database. Si costruisce una volta sola (la prima volta che serve) e poi
	// lo aggiorna Get quando crea una tabella: nessun altro percorso scrive
	// file prediction_*. Prima ogni Get — cioè ogni comando PREDICT_* —
	// rileggeva l'intera directory del database, che contiene anche tutti i
	// values_*.table, e ogni GRAPH_RECALL faceva due stat per scoprire che
	// la tabella opzionale graph_recall_decay non c'era.
	onDisk map[string]struct{}
}

func newPredictionManager(basePath string) *PredictionManager {
	return &PredictionManager{
		basePath: basePath,
		tables:   make(map[string]*PredictionTable),
	}
}

func (pm *PredictionManager) tablePaths(name string) (string, string) {
	return filepath.Join(pm.basePath, "prediction_"+name+".table"),
		filepath.Join(pm.basePath, "prediction_"+name+".json")
}

func predictionTableNameIsClean(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

func (pm *PredictionManager) sanitizeTableName(raw string) string {
	name := raw
	if name == "" {
		name = "default"
	}
	if !predictionTableNameIsClean(name) {
		name = tableNameSanitizer.ReplaceAllString(name, "_")
	}
	if name == "" {
		name = "default"
	}
	if len(name) > 64 {
		name = name[:64]
	}
	return name
}

func (pm *PredictionManager) Get(table string) (*PredictionTable, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.ensureTablesMapLocked()
	name := pm.sanitizeTableName(table)
	if existing, ok := pm.tables[name]; ok {
		return existing, nil
	}
	path, legacy := pm.tablePaths(name)
	pt, err := newPredictionTable(path, legacy, name)
	if err != nil {
		return nil, err
	}
	pm.tables[name] = pt
	if pm.onDisk != nil {
		pm.onDisk[name] = struct{}{}
	}
	return pt, nil
}

// GetExisting apre una tabella soltanto se esiste già in memoria o su disco.
// I lettori opzionali (come il decadimento appreso del grafo) non devono creare
// una prediction table vuota come effetto collaterale di una query.
func (pm *PredictionManager) GetExisting(table string) (*PredictionTable, bool, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.ensureTablesMapLocked()
	name := pm.sanitizeTableName(table)
	if existing, ok := pm.tables[name]; ok {
		return existing, true, nil
	}
	if err := pm.ensureOnDiskLocked(); err != nil {
		return nil, false, err
	}
	if _, ok := pm.onDisk[name]; !ok {
		return nil, false, nil
	}
	path, legacy := pm.tablePaths(name)
	pt, err := newPredictionTable(path, legacy, name)
	if err != nil {
		return nil, false, err
	}
	pm.tables[name] = pt
	return pt, true, nil
}

func (pm *PredictionManager) ensureTablesMapLocked() {
	if pm.tables == nil {
		pm.tables = make(map[string]*PredictionTable)
	}
}

func (pm *PredictionManager) Close() {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	for name, table := range pm.tables {
		if err := table.Close(); err != nil {
			logErrorf("failed closing prediction table %s: %v", name, err)
		}
	}
	pm.tables = nil
	pm.onDisk = nil
}

func (pm *PredictionManager) ListTables() map[string]*PredictionTable {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.ensureTablesLocked()
	result := make(map[string]*PredictionTable, len(pm.tables))
	for name, table := range pm.tables {
		result[name] = table
	}
	return result
}

// ensureOnDiskLocked costruisce l'elenco dei nomi presenti su disco, una volta.
// Una directory illeggibile viene riprovata alla chiamata successiva.
func (pm *PredictionManager) ensureOnDiskLocked() error {
	if pm.onDisk != nil {
		return nil
	}
	entries, err := os.ReadDir(pm.basePath)
	if err != nil {
		if os.IsNotExist(err) {
			pm.onDisk = make(map[string]struct{})
			return nil
		}
		return err
	}
	onDisk := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "prediction_") {
			continue
		}
		var ext string
		switch {
		case strings.HasSuffix(name, ".table"):
			ext = ".table"
		case strings.HasSuffix(name, ".json"):
			ext = ".json"
		default:
			continue
		}
		base := strings.TrimSuffix(strings.TrimPrefix(name, "prediction_"), ext)
		if base == "" {
			continue
		}
		onDisk[base] = struct{}{}
	}
	for name := range pm.tables {
		onDisk[name] = struct{}{}
	}
	pm.onDisk = onDisk
	return nil
}

// ensureTablesLocked apre ogni tabella presente su disco e non ancora in
// memoria. Serve solo a chi elenca: Get e GetExisting aprono per nome.
func (pm *PredictionManager) ensureTablesLocked() {
	pm.ensureTablesMapLocked()
	if err := pm.ensureOnDiskLocked(); err != nil {
		return
	}
	for base := range pm.onDisk {
		if _, ok := pm.tables[base]; ok {
			continue
		}
		path, legacy := pm.tablePaths(base)
		table, err := newPredictionTable(path, legacy, base)
		if err != nil {
			logErrorf("failed loading prediction table %s: %v", base, err)
			continue
		}
		pm.tables[base] = table
	}
}
