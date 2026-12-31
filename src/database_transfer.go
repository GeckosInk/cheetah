// database_transfer.go
//
// DB_EXPORT e DB_IMPORT dal lato dell'Engine: argomenti, dove stanno i file e il
// momento in cui un database importato prende il suo nome. Il contenuto dei file è
// in database_export.go e database_import.go.
//
//	DB_EXPORT <nome> [file=<file>] [overwrite=1]
//	DB_IMPORT <nome> [file=<file>] [replace=1] [key=value …]
//
// Vanno anche come job (JOB submit DB_EXPORT …): stessi argomenti, stessi campi.
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// restoredDatabasePrefix segna un database importato per intero che non ha ancora
// il suo nome. Come discardedDatabasePrefix, nessun client può scriverlo.
const restoredDatabasePrefix = ".imported-"

var (
	errExportFileExists = errors.New("export_file_exists")
	errTransferRunning  = errors.New("transfer_running")
)

type transferRequest struct {
	name      string
	file      string
	force     bool // overwrite=1 o replace=1
	overrides DatabaseOverrides
}

// transferRun esegue un trasferimento già controllato.
type transferRun func(progress func(done, total int)) ([]microField, error)

func parseTransferRequest(command, args string) (transferRequest, error) {
	force := "overwrite"
	if command == "DB_IMPORT" {
		force = "replace"
	}
	var req transferRequest
	var rest []string
	for i, token := range strings.Fields(args) {
		key, value, ok := strings.Cut(token, "=")
		key = strings.ToLower(key)
		switch {
		case i == 0 || !ok:
			rest = append(rest, token)
		case key == "file":
			req.file = textCanonical(value)
		case key == force:
			if value != "0" && value != "1" {
				return req, fmt.Errorf("invalid_%s:%s", force, value)
			}
			req.force = value == "1"
		default:
			rest = append(rest, token)
		}
	}
	name, overrides, err := parseDatabaseTarget(strings.Join(rest, " "))
	if err != nil {
		return req, err
	}
	req.name = name
	if overrides != nil {
		if command == "DB_EXPORT" {
			return req, fmt.Errorf("db_export_takes_no_settings")
		}
		req.overrides = *overrides
	}
	if req.file == "" {
		req.file = name + exportFileExtension
	}
	return req, validateExportFileName(req.file)
}

// validateExportFileName tiene il file dentro la cartella degli export: un
// componente solo, con gli stessi caratteri dei nomi di database.
func validateExportFileName(name string) error {
	if strings.HasPrefix(name, ".") || strings.HasSuffix(name, exportPartialSuffix) || validateDatabaseName(name) != nil {
		return fmt.Errorf("invalid_export_file:%s", name)
	}
	return nil
}

// exportDir è dove DB_EXPORT scrive e DB_IMPORT legge. Sta fuori da data_dir, dove
// ogni cartella è un database.
func (cfg *Config) exportDir() string {
	if cfg.ExportDir != "" {
		return cfg.ExportDir
	}
	return filepath.Clean(cfg.DataDir) + "_exports"
}

// prepareTransfer controlla un DB_EXPORT o DB_IMPORT e rende come eseguirlo. host è
// il database che ospita il job, nil se il comando risponde da sé.
func (e *Engine) prepareTransfer(host *Database, command, args string) (transferRun, microResponse) {
	req, err := parseTransferRequest(command, args)
	if err != nil {
		return nil, microFail(err.Error())
	}
	file := filepath.Join(e.cfg.exportDir(), req.file)
	fileExists, err := pathExists(file)
	if err != nil {
		return nil, microFail(err.Error())
	}
	databaseExists, err := pathExists(filepath.Join(e.basePath, req.name))
	if err != nil {
		return nil, microFail(err.Error())
	}
	if command == "DB_EXPORT" {
		if !databaseExists {
			return nil, microFailf("database_not_found:%s", req.name)
		}
		if fileExists && !req.force {
			return nil, microFailf("%v:%s", errExportFileExists, req.file)
		}
		return func(progress func(done, total int)) ([]microField, error) {
			res, err := e.exportDatabase(req, file, progress)
			if err != nil {
				return nil, err
			}
			return []microField{
				mf("database_exported", req.name), mf("file", req.file), mfi("bytes", int(res.bytes)),
				mfu("pairs", res.pairs), mfu("values", res.values), mfu("payload_bytes", res.payloadBytes),
				mfi("write_pause_ms", int(res.pause.Milliseconds())), mfi("elapsed_ms", int(res.elapsed.Milliseconds())),
			}, nil
		}, microResponse{}
	}
	if !fileExists {
		return nil, microFailf("export_file_not_found:%s", req.file)
	}
	if databaseExists && !req.force {
		return nil, microFailf("database_exists:%s", req.name)
	}
	if host != nil && host.Name() == req.name {
		// Il job e il suo risultato sparirebbero con il database che sostituisce.
		return nil, microFailf("job_database_cannot_be_replaced:%s", req.name)
	}
	return func(progress func(done, total int)) ([]microField, error) {
		res, err := e.importDatabase(req, file, progress)
		if err != nil {
			return nil, err
		}
		return []microField{
			mf("database_imported", req.name), mf("file", req.file), mf("source", res.source),
			mfu("pairs", res.pairs), mfu("values", res.values), mfu("payload_bytes", res.payloadBytes),
			mfi("elapsed_ms", int(res.elapsed.Milliseconds())),
		}, nil
	}, microResponse{}
}

// transferCommand è la forma che risponde a lavoro finito.
func (e *Engine) transferCommand(command, args string) string {
	run, failure := e.prepareTransfer(nil, command, args)
	if run == nil {
		return failure.Render()
	}
	fields, err := run(func(int, int) {})
	if err != nil {
		return fmt.Sprintf("ERROR,cannot_%s:%v", strings.ToLower(command), err)
	}
	return microOK(fields...).Render()
}

// claimTransfer evita che due comandi scrivano lo stesso file o importino lo
// stesso nome insieme.
func (e *Engine) claimTransfer(key string) (release func(), err error) {
	if _, busy := e.transfers.LoadOrStore(key, struct{}{}); busy {
		return nil, fmt.Errorf("%w:%s", errTransferRunning, filepath.Base(key))
	}
	return func() { e.transfers.Delete(key) }, nil
}

func (e *Engine) exportDatabase(req transferRequest, file string, progress func(done, total int)) (exportResult, error) {
	release, err := e.claimTransfer("file/" + req.file)
	if err != nil {
		return exportResult{}, err
	}
	defer release()
	if exists, err := pathExists(file); err != nil {
		return exportResult{}, err
	} else if exists && !req.force {
		return exportResult{}, fmt.Errorf("%w:%s", errExportFileExists, req.file)
	}
	db, err := e.GetDatabase(req.name)
	if err != nil {
		return exportResult{}, err
	}
	if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
		return exportResult{}, err
	}
	res, err := db.exportTo(file, progress)
	if err != nil {
		return res, err
	}
	logInfof("Exported database %s to %s (%d bytes)", req.name, file, res.bytes)
	return res, nil
}

// importDatabase costruisce il database in una cartella scartata in partenza —
// un'interruzione la lascia a sweepDiscarded — e le dà il nome solo alla fine.
func (e *Engine) importDatabase(req transferRequest, file string, progress func(done, total int)) (importResult, error) {
	release, err := e.claimTransfer("database/" + req.name)
	if err != nil {
		return importResult{}, err
	}
	defer release()
	imp := databaseImporter{
		name:      req.name,
		dir:       e.discardedPath(req.name),
		monitor:   e.monitor,
		defaults:  e.cfg.DatabaseDefaults,
		overrides: req.overrides,
		maxTables: e.cfg.MaxPairTables,
	}
	res, err := imp.run(file, progress)
	if err == nil {
		err = e.adoptDatabase(req.name, imp.dir, req.force)
	}
	if err != nil {
		e.discardDirectory(imp.dir)
		return res, err
	}
	logInfof("Imported database %s from %s", req.name, file)
	return res, nil
}

// adoptDatabase dà a dir il nome name, al posto del database che lo porta se
// replace. Il primo rename dichiara l'import completo: da lì in poi, se il
// processo si ferma prima dell'ultimo, finishAdoption lo porta a termine — ma solo
// se il vecchio database ha già lasciato il nome, altrimenti vale ancora lui.
func (e *Engine) adoptDatabase(name, dir string, replace bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	target := filepath.Join(e.basePath, name)
	exists, err := pathExists(target)
	if err != nil {
		return err
	}
	if exists && !replace {
		return fmt.Errorf("%w: %s", errDatabaseExists, name)
	}
	staged := filepath.Join(e.basePath, restoredDatabasePrefix+name)
	if err := os.Rename(dir, staged); err != nil {
		return err
	}
	old := ""
	if exists {
		if db := e.databases[name]; db != nil {
			if err := db.Close(); err != nil {
				logErrorf("Failed to close database %s during import: %v", name, err)
			}
			delete(e.databases, name)
		}
		old = e.discardedPath(name)
		if err := os.Rename(target, old); err != nil {
			return errors.Join(err, os.Rename(staged, dir))
		}
	}
	if err := os.Rename(staged, target); err != nil {
		if old != "" {
			err = errors.Join(err, os.Rename(old, target))
		}
		return errors.Join(err, os.Rename(staged, dir))
	}
	if err := syncPath(e.basePath); err != nil {
		logVerbosef("fsync of %s: %v", e.basePath, err)
	}
	if old != "" {
		e.discardDirectory(old)
	}
	// Le impostazioni sono nel settings.ini importato, comprese quelle del comando:
	// ciò che questa sessione aveva chiesto per il vecchio database non vale più.
	delete(e.overrides, name)
	_, err = e.getDatabaseLocked(name)
	return err
}

// finishAdoption riprende un import interrotto fra i rename di adoptDatabase.
func (e *Engine) finishAdoption(entry string) {
	staged := filepath.Join(e.basePath, entry)
	name := strings.TrimPrefix(entry, restoredDatabasePrefix)
	target := filepath.Join(e.basePath, name)
	exists, err := pathExists(target)
	if err == nil && !exists && validateDatabaseName(name) == nil {
		if err = os.Rename(staged, target); err == nil {
			logInfof("Finished the interrupted import of database %s", name)
			return
		}
	}
	if err != nil {
		logErrorf("Interrupted import of database %s left in %s: %v", name, staged, err)
		return
	}
	e.discardDirectory(staged)
}

func (e *Engine) discardedPath(name string) string {
	return filepath.Join(e.basePath, fmt.Sprintf("%s%s-%d", discardedDatabasePrefix, name, time.Now().UnixNano()))
}

func pathExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}
