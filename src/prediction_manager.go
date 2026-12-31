package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// legacyTableNameSanitizer è la regola di prima, che riduceva a "_" ogni lettera
// non ASCII: "città" e "cittè" finivano nello stesso file. Serve solo a ritrovare
// le tabelle scritte allora.
var legacyTableNameSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_\-]`)

const predictionTableNameMax = 64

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
	return textValidName(name, "_-")
}

func (pm *PredictionManager) sanitizeTableName(raw string) string {
	name := textCanonical(raw)
	if name == "" {
		return "default"
	}
	if !predictionTableNameIsClean(name) {
		var clean strings.Builder
		for i, r := range name {
			if r == utf8.RuneError || (r != '_' && r != '-' && !textNameRune(r)) || (i == 0 && unicode.IsMark(r)) {
				r = '_'
			}
			clean.WriteRune(r)
		}
		name = clean.String()
	}
	return textClip(name, predictionTableNameMax)
}

// resolveTableNameLocked sceglie il file di una tabella. Una che esiste soltanto
// col nome ridotto di prima continua a rispondere da lì: cambiare la regola non
// deve far sparire quello che era già stato addestrato.
func (pm *PredictionManager) resolveTableNameLocked(raw string) (string, error) {
	name := pm.sanitizeTableName(raw)
	if textIsASCII(raw) {
		return name, nil
	}
	legacy := legacyTableNameSanitizer.ReplaceAllString(raw, "_")
	if len(legacy) > predictionTableNameMax {
		legacy = legacy[:predictionTableNameMax]
	}
	if legacy == name {
		return name, nil
	}
	if err := pm.ensureOnDiskLocked(); err != nil {
		return "", err
	}
	if _, ok := pm.onDisk[name]; !ok {
		if _, ok := pm.onDisk[legacy]; ok {
			return legacy, nil
		}
	}
	return name, nil
}

func (pm *PredictionManager) Get(table string) (*PredictionTable, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.ensureTablesMapLocked()
	name, err := pm.resolveTableNameLocked(table)
	if err != nil {
		return nil, err
	}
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
	name, err := pm.resolveTableNameLocked(table)
	if err != nil {
		return nil, false, err
	}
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
