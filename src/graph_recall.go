// graph_recall.go
//
// L'ippocampo del grafo: da pochi termini a tutto il contesto che vale la pena
// esplorare.
//
//   - GRAPH_RECALL — attivazione a diffusione da più semi insieme. Ogni nodo
//     raggiunto porta con sé da quali semi è arrivato, a che distanza e per quali
//     archi, così il modello sceglie cosa approfondire invece di indovinare la
//     query successiva.
//   - GRAPH_SIMILAR — vicinato distribuzionale: due nodi si somigliano se
//     ricorrono negli stessi contesti (stessi vicini) o se i loro id condividono
//     le stesse parole.
//   - GRAPH_SUGGEST — dai simili ai fatti che mancano: vedi graph_suggest.go.
//   - GRAPH_TERM_INDEX — manutenzione dell'indice lessicale `\x05gt:`, che
//     traduce un termine libero nei nodi candidati.
//
// La convergenza è il punto. L'attivazione dei diversi semi su uno stesso nodo si
// combina in noisy-OR, quindi un nodo raggiunto da due semi lontani vale più di
// quanto valga per ciascuno dei due: è lì che stanno le correlazioni che nessuno
// ha chiesto. `min_sources=2` isola esattamente quella vista.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// Namespace riservato dell'indice lessicale token → nodo. Come gli altri
	// prefissi grafo vive nella trie condivisa: nessuna chiave utente qui sotto.
	graphTermIndexPrefix = "\x05gt:"

	graphRecallDefaultPrecision = 0.25
	graphRecallDefaultHops      = 3
	graphRecallMaxHops          = 6
	graphRecallDefaultDecay     = 0.55
	// I sinonimi non sono un salto concettuale: attraversarli costa un hop ma
	// quasi niente attivazione.
	graphRecallSynonymDecay  = 0.95
	graphRecallDefaultBranch = 64
	graphRecallMaxBranch     = 1024
	graphRecallDefaultBudget = 4096
	graphRecallMaxBudget     = 262144
	// Pavimento assoluto: sotto questa attivazione un cammino non viene esteso
	// nemmeno quando la precisione richiesta è 0, altrimenti la diffusione non
	// termina mai su un grafo denso.
	// Pavimento della diffusione oltre il primo hop, dove l'attivazione si
	// moltiplica e la coda va tagliata.
	graphRecallMinActivation = 0.01
	// Pavimento assoluto: esiste solo perché seguire un arco a attivazione zero
	// non è mai lavoro utile, non per limitare la spesa.
	graphRecallEpsilonActivation = 1e-9
	// Quanto contano, oltre al cammino migliore, le altre strade per cui lo
	// stesso seme raggiunge un nodo, e quante se ne ricordano. Misurato sui dati
	// di validazione di graph_quality_bench_test.go: 0.5 e 1 peggiorano le
	// domande con un seme solo.
	graphRecallReinforcement = 0.25
	graphRecallMaxArrivals   = 16
	// Fino a questo numero di legami un nodo di passaggio non smorza niente.
	graphRecallFreeFan = 8
	// Quanto pesa, nel punteggio lessicale, una parola della domanda che il
	// nodo non ha. Le parole in più del nodo pesano invece per intero: una
	// frase nomina più cose, e il nodo che ne copre una per bene non deve
	// scontare tutte le altre. Su domande di una parola non cambia niente.
	graphRecallUnmatchedQueryWeight = 0.1
	graphRecallDefaultSeedLimit     = 8
	graphRecallMaxSeeds             = 32
	// Oltre questo numero di tipi conviene una scansione unica filtrata a valle
	// invece di N scansioni con prefisso tipizzato.
	graphRecallMaxTypeScans = 8

	graphRecallMaxIndexTokens    = 12
	graphRecallMaxReferenceTerms = 20
	graphRecallMaxPropertyTerms  = 20
	graphTermCandidateLimit      = 512
	graphTermRebuildPageSize     = 256
	graphTermRebuildDefaultLimit = 4096
	graphRecallDefaultReferences = 32
	graphRecallMaxReferences     = 256
	graphRecallMaxCacheLimit     = 256
	// La forza di una scorciatoia passa dal formato su disco e torna
	// arrotondata: entro questo scarto è la stessa.
	graphRecallCachedTolerance = 1e-3

	graphSimilarDefaultLimit     = 32
	graphSimilarDefaultPrecision = 0.05
	// Quanti candidati per posto disponibile vengono idratati nella seconda
	// passata di GRAPH_SIMILAR.
	graphSimilarCandidateFactor = 8
	// Quanti contesti condivisi vengono mostrati per candidato (il conteggio
	// resta intero).
	graphSimilarSharedSample = 8
	// Quanto conta un vicino comune raggiunto con una relazione diversa.
	graphSimilarOtherRelation = 0.5
)

// Tipi d'arco che dichiarano identità invece di relazione: attraversarli non
// cambia argomento. Sostituibili con `synonym_types=`.
var graphRecallSynonymTypeNames = []string{
	"synonym",
	"alias",
	"same_as",
	"aka",
	"abbreviation",
	"acronym",
}

// --- lessico -----------------------------------------------------------------

// graphRecallTokens spezza un id o una label nelle sue parole, in minuscolo e
// senza duplicati: `concept:city:berlin` → [concept city berlin].
func graphRecallTokens(raw string) []string {
	fields := textWords(raw)
	if len(fields) <= 16 {
		// Un id ha poche parole: confrontarle costa meno di una mappa.
		out := fields[:0]
		for _, field := range fields {
			if !slices.Contains(out, field) {
				out = append(out, field)
			}
		}
		return out
	}
	out := make([]string, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		if _, ok := seen[field]; ok {
			continue
		}
		seen[field] = struct{}{}
		out = append(out, field)
	}
	return out
}

func graphRecallTokenSet(raw string) map[string]struct{} {
	tokens := graphRecallTokens(raw)
	set := make(map[string]struct{}, len(tokens))
	for _, token := range tokens {
		set[token] = struct{}{}
	}
	return set
}

func graphRecallClamp01(value float64) float64 {
	if math.IsNaN(value) || value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

// graphRecallNoisyOr combina evidenze indipendenti: nessuna da sola arriva a 1,
// ma due mezze evidenze valgono più di una intera.
func graphRecallNoisyOr(values []float64) float64 {
	remainder := 1.0
	for _, value := range values {
		remainder *= 1 - graphRecallClamp01(value)
	}
	return graphRecallClamp01(1 - remainder)
}

// --- indice lessicale --------------------------------------------------------

// graphTermIndexEnabled governa solo il mantenimento automatico in scrittura;
// `GRAPH_TERM_INDEX action=rebuild` indicizza comunque, perché è una richiesta
// esplicita.
func graphTermIndexEnabled() bool {
	raw := strings.TrimSpace(os.Getenv("CHEETAH_GRAPH_TERM_INDEX"))
	if raw == "" {
		return true
	}
	switch strings.ToLower(raw) {
	case "0", "false", "no", "off", "disable", "disabled":
		return false
	default:
		return true
	}
}

func graphTermPairKey(token string, nodeID string) []byte {
	return []byte(graphTermIndexPrefix + graphEncodeSegment(token) + "/" + graphEncodeSegment(nodeID))
}

func graphTermScanPrefix(token string) []byte {
	return []byte(graphTermIndexPrefix + graphEncodeSegment(token) + "/")
}

// graphNodeIndexTokens raccoglie le parole sotto cui un nodo è ritrovabile:
// quelle del suo id, delle label e delle frasi di riferimento. Il secondo
// tetto lascia alle frasi un budget proprio: altrimenti un id lungo più le
// label consumano tutti gli slot e la memoria testuale torna invisibile.
func graphNodeIndexTokens(record *GraphNodeRecord) []string {
	if record == nil || record.ID == "" {
		return nil
	}
	limit := graphRecallMaxIndexTokens + graphRecallMaxReferenceTerms
	seen := make(map[string]struct{}, limit)
	out := make([]string, 0, limit)
	appendToken := func(token string, cap int) bool {
		if _, ok := seen[token]; ok {
			return true
		}
		if len(out) >= cap {
			return false
		}
		seen[token] = struct{}{}
		out = append(out, token)
		return len(out) < cap
	}
	for _, token := range graphRecallTokens(record.ID) {
		if !appendToken(token, graphRecallMaxIndexTokens) {
			break
		}
	}
	for _, label := range record.Labels {
		for _, token := range graphRecallTokens(label) {
			if !appendToken(token, graphRecallMaxIndexTokens) {
				break
			}
		}
	}
	// I nomi leggibili non vanno persi quando l'id è un hash. Solo questi
	// campi lessicali partecipano: nessuna scansione ricorsiva dei props.
	beforeProperties := len(out)
	propertyLimit := beforeProperties + graphRecallMaxPropertyTerms
	for _, key := range []string{"name", "title", "aliases", "terms"} {
		var values []string
		switch value := record.Props[key].(type) {
		case string:
			values = []string{value}
		case []string:
			values = value[:min(len(value), 16)]
		case []interface{}:
			for _, entry := range value[:min(len(value), 16)] {
				if text, ok := entry.(string); ok {
					values = append(values, text)
				}
			}
		}
		for _, text := range values {
			for _, token := range graphRecallTokens(textClip(text, 2048)) {
				if !appendToken(token, propertyLimit) {
					break
				}
			}
		}
	}
	// I nuovi termini hanno un budget proprio; le frasi mantengono tutto
	// lo spazio disponibile con il vecchio algoritmo.
	limit += len(out) - beforeProperties
	for _, reference := range record.References {
		for _, token := range graphRecallTokens(reference.Text) {
			if !appendToken(token, limit) {
				return out
			}
		}
	}
	return out
}

// graphEnsureTermEntry è idempotente: il payload di una voce d'indice è l'id del
// nodo, quindi una voce già presente non va riscritta. Il bool distingue una
// nuova riga, che deve avanzare la frequenza del token quando i metadati v2 sono
// attivi.
func (db *Database) graphEnsureTermEntry(token string, nodeID string) (bool, error) {
	pairKey := graphTermPairKey(token, nodeID)
	if _, err := db.getPairValue(pairKey); err == nil {
		return false, nil
	} else if !errors.Is(err, errPairNotFound) {
		return false, err
	}
	_, err := db.graphUpsertPairPayload(pairKey, []byte(nodeID), true)
	return err == nil, err
}

// graphSyncNodeTerms allinea l'indice a un upsert di nodo: `previous` nil vuol
// dire nodo nuovo. Le label rimosse portano via le loro voci.
func (db *Database) graphSyncNodeTerms(previous *GraphNodeRecord, next *GraphNodeRecord) error {
	if !graphTermIndexEnabled() || next == nil || next.ID == "" {
		return nil
	}
	db.graphTermMu.Lock()
	defer db.graphTermMu.Unlock()
	metadataActive, err := db.graphTermMetadataActiveLocked()
	if err != nil {
		return err
	}
	trackedNow := false
	if metadataActive {
		trackedNow, err = db.graphTermTrackDocumentLocked(next)
		if err != nil {
			return err
		}
	}
	nextTokens := graphNodeIndexTokens(next)
	wanted := make(map[string]struct{}, len(nextTokens))
	for _, token := range nextTokens {
		wanted[token] = struct{}{}
	}
	if previous != nil && previous.ID == next.ID {
		for _, token := range graphNodeIndexTokens(previous) {
			if _, ok := wanted[token]; ok {
				continue
			}
			deleted, err := db.graphDeletePairAndPayload(graphTermPairKey(token, previous.ID))
			if err != nil {
				return err
			}
			if metadataActive && !trackedNow && deleted {
				if err := db.graphTermAdjustTokenCountLocked(token, -1); err != nil {
					return err
				}
			}
		}
	}
	for _, token := range nextTokens {
		created, err := db.graphEnsureTermEntry(token, next.ID)
		if err != nil {
			return err
		}
		if metadataActive && !trackedNow && created {
			if err := db.graphTermAdjustTokenCountLocked(token, 1); err != nil {
				return err
			}
		}
	}
	return nil
}

// graphDropNodeTerms toglie dall'indice un nodo cancellato. Gira anche a indice
// disattivato: le voci potrebbero venire da quando era attivo.
func (db *Database) graphDropNodeTerms(record *GraphNodeRecord) error {
	if record == nil || record.ID == "" {
		return nil
	}
	db.graphTermMu.Lock()
	defer db.graphTermMu.Unlock()
	ready, building, err := db.graphTermMetadataStateLocked()
	if err != nil {
		return err
	}
	metadataActive := ready || building
	tracked := false
	if metadataActive {
		if _, found, err := db.getPairPayload(graphTermDocumentKey(record.ID)); err != nil {
			return err
		} else {
			tracked = found
		}
	}
	for _, token := range graphNodeIndexTokens(record) {
		deleted, err := db.graphDeletePairAndPayload(graphTermPairKey(token, record.ID))
		if err != nil {
			return err
		}
		if tracked && deleted {
			if err := db.graphTermAdjustTokenCountLocked(token, -1); err != nil {
				return err
			}
		}
	}
	if tracked {
		if _, err := db.graphTermUntrackDocumentLocked(record); err != nil {
			return err
		}
	}
	return nil
}

// graphTermCandidates elenca i nodi indicizzati sotto una parola. Il tetto è
// necessario: parole generiche come `concept` stanno su decine di migliaia di id.
func (db *Database) graphTermCandidates(token string, limit int) ([]string, error) {
	if strings.TrimSpace(token) == "" {
		return nil, nil
	}
	if limit <= 0 || limit > graphTermCandidateLimit {
		limit = graphTermCandidateLimit
	}
	prefix := graphTermScanPrefix(token)
	out := make([]string, 0, 16)
	var cursor []byte
	for len(out) < limit {
		page := limit - len(out)
		if page > graphTermRebuildPageSize {
			page = graphTermRebuildPageSize
		}
		results, nextCursor, err := db.PairScanWithOptions(prefix, page, cursor, true)
		if err != nil {
			return nil, err
		}
		if len(results) == 0 {
			break
		}
		for _, res := range results {
			if id, ok := graphLastSegment(res.Value); ok {
				out = append(out, id)
			}
		}
		if len(nextCursor) == 0 || len(results) < page {
			break
		}
		cursor = nextCursor
	}
	return out, nil
}

// graphLastSegment legge l'ultimo pezzo di una chiave d'indice. Nelle righe
// lessicali è proprio ciò che il payload ripete: prenderlo da qui risparmia una
// lettura per riga.
func graphLastSegment(pairKey []byte) (string, bool) {
	segment := pairKey[bytes.LastIndexByte(pairKey, '/')+1:]
	decoded, err := base64.RawURLEncoding.AppendDecode(nil, segment)
	return string(decoded), err == nil && len(decoded) > 0
}

func (db *Database) graphRebuildTermIndex(limit int, cursor []byte) (int, int, []byte, error) {
	db.graphTermMu.Lock()
	defer db.graphTermMu.Unlock()
	if len(cursor) == 0 {
		if err := db.graphTermBeginRebuildLocked(); err != nil {
			return 0, 0, nil, err
		}
	}
	_, building, err := db.graphTermMetadataStateLocked()
	if err != nil {
		return 0, 0, nil, err
	}
	prefix := []byte(graphNodePrefix)
	nodes := 0
	terms := 0
	current := cursor
	for nodes < limit {
		page := limit - nodes
		if page > graphTermRebuildPageSize {
			page = graphTermRebuildPageSize
		}
		results, nextCursor, err := db.PairScanWithOptions(prefix, page, current, true)
		if err != nil {
			return nodes, terms, nil, err
		}
		if len(results) == 0 {
			if building {
				if err := db.graphTermFinishRebuildLocked(); err != nil {
					return nodes, terms, nil, err
				}
			}
			return nodes, terms, nil, nil
		}
		for _, res := range results {
			payload, err := db.readValuePayload(res.Key)
			if err != nil || len(payload) == 0 {
				continue
			}
			var record GraphNodeRecord
			if err := json.Unmarshal(payload, &record); err != nil || record.ID == "" {
				continue
			}
			nodes++
			trackedNow := false
			if building {
				trackedNow, err = db.graphTermTrackDocumentLocked(&record)
				if err != nil {
					return nodes, terms, nil, err
				}
			}
			for _, token := range graphNodeIndexTokens(&record) {
				created, err := db.graphEnsureTermEntry(token, record.ID)
				if err != nil {
					return nodes, terms, nil, err
				}
				if building && !trackedNow && created {
					if err := db.graphTermAdjustTokenCountLocked(token, 1); err != nil {
						return nodes, terms, nil, err
					}
				}
				terms++
			}
		}
		if len(nextCursor) == 0 || len(results) < page {
			if building {
				if err := db.graphTermFinishRebuildLocked(); err != nil {
					return nodes, terms, nil, err
				}
			}
			return nodes, terms, nil, nil
		}
		current = nextCursor
	}
	return nodes, terms, current, nil
}

// --- opzioni -----------------------------------------------------------------

type graphRecallExpansion struct {
	Exact   bool
	Lexical bool
	Synonym bool
	// Learned: le parole che GRAPH_WORDS ha insegnato a riconoscere come una
	// sola (graph_words.go). Finché non si insegna niente non cambia niente.
	Learned bool
}

type graphRecallOptions struct {
	Seeds        []string
	Precision    float64
	Hops         int
	Limit        int
	Direction    string
	SynonymTypes map[string]struct{}
	// ScanTypes elenca i tipi da leggere con prefisso tipizzato (indice-servito);
	// TypeFilter è la variante a valle quando i tipi sono troppi per farne una
	// scansione ciascuno.
	ScanTypes      []string
	TypeFilter     map[string]struct{}
	Decay          float64
	MinSources     int
	BranchLimit    int
	Budget         int
	SeedLimit      int
	IncludeSeeds   bool
	References     bool
	ReferenceLimit int
	Expand         graphRecallExpansion
	// Phrases legge i semi come parole consecutive di un testo solo, così una
	// locuzione imparata si riconosce anche se il chiamante l'ha spezzata.
	Phrases bool
	// Cache dice quanto ci si fida della cache delle associazioni
	// (graph_cache.go): `off` la ignora, `on` la alimenta e ne inietta le
	// scorciatoie, `serve` accetta anche di rispondere direttamente con una
	// convergenza già calcolata.
	Cache      string
	CacheLimit int
	// class è la forma della query, su cui la cache allena la sua ammissione.
	class int
	// Feedback interni preparati una volta prima della diffusione. Non sono
	// opzioni di protocollo: il decay dichiarato resta la base leggibile.
	cacheDecayFactor     float64
	relationDecayProfile *graphRelationDecayProfile
}

const (
	graphRecallCacheOff   = "off"
	graphRecallCacheOn    = "on"
	graphRecallCacheServe = "serve"
)

// graphParseRecallSeeds legge `seeds=a,b,c`. Gli argomenti del protocollo si
// spezzano sugli spazi, quindi un termine con spazi va passato come
// `seeds=base64:<lista separata da virgole>`.
func graphParseRecallSeeds(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("empty_seeds")
	}
	if strings.HasPrefix(trimmed, "base64:") {
		decoded, err := graphDecodeMaybeBase64JSON(strings.TrimPrefix(trimmed, "base64:"))
		if err != nil {
			return nil, err
		}
		trimmed = string(decoded)
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		seed := strings.TrimSpace(part)
		if seed == "" {
			continue
		}
		if _, ok := seen[seed]; ok {
			continue
		}
		seen[seed] = struct{}{}
		out = append(out, seed)
		if len(out) >= graphRecallMaxSeeds {
			break
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty_seeds")
	}
	return out, nil
}

func graphParseRecallExpansion(raw string) (graphRecallExpansion, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || trimmed == "all" || trimmed == "*" {
		return graphRecallExpansion{Exact: true, Lexical: true, Synonym: true, Learned: true}, nil
	}
	if trimmed == "none" || trimmed == graphClearToken {
		return graphRecallExpansion{Exact: true}, nil
	}
	var expansion graphRecallExpansion
	for _, part := range strings.Split(trimmed, ",") {
		switch strings.TrimSpace(part) {
		case "":
			continue
		case "exact", "id", "ids":
			expansion.Exact = true
		case "lexical", "lexicon", "words", "similar":
			expansion.Lexical = true
		case "synonym", "synonyms", "alias", "aliases":
			expansion.Synonym = true
		case "learned", "concept", "concepts":
			expansion.Learned = true
		default:
			return expansion, fmt.Errorf("unknown_expand:%s", part)
		}
	}
	// L'id esatto è sempre il primo aggancio: senza di esso `seeds=cat:luna` non
	// troverebbe il nodo che si chiama proprio così.
	expansion.Exact = true
	return expansion, nil
}

func graphParseTypeList(raw string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, part := range strings.Split(raw, ",") {
		value := strings.TrimSpace(part)
		if value == "" || value == "*" {
			continue
		}
		set[value] = struct{}{}
	}
	return set
}

func graphParseRecallOptions(params map[string]string) (graphRecallOptions, string, error) {
	opts := graphRecallOptions{
		Precision:      graphRecallDefaultPrecision,
		Hops:           graphRecallDefaultHops,
		Limit:          graphDefaultLimit,
		Direction:      "both",
		Decay:          graphRecallDefaultDecay,
		MinSources:     1,
		BranchLimit:    graphRecallDefaultBranch,
		Budget:         graphRecallDefaultBudget,
		SeedLimit:      graphRecallDefaultSeedLimit,
		ReferenceLimit: graphRecallDefaultReferences,
		Cache:          graphRecallCacheOn,
		CacheLimit:     graphCacheDefaultBudget,
	}

	rawSeeds := params["seeds"]
	if strings.TrimSpace(rawSeeds) == "" {
		rawSeeds = params["terms"]
	}
	seeds, err := graphParseRecallSeeds(rawSeeds)
	if err != nil {
		// Un `seeds=` illeggibile non è un `seeds=` mancante: dirlo evita di far
		// cercare al chiamante un argomento che ha passato.
		if strings.TrimSpace(rawSeeds) != "" {
			return opts, fmt.Sprintf("ERROR,invalid_seeds:%v", err), nil
		}
		return opts, "ERROR,graph_recall_requires_seeds", nil
	}
	opts.Seeds = seeds

	// La precisione accetta sia un numero sia una parola della scala di modalità:
	// `precision=probable` vale 0.75 come `edge.confidence`.
	if raw := strings.TrimSpace(params["precision"]); raw != "" {
		value, _, err := graphParseConfidenceToken(raw)
		if err != nil {
			return opts, fmt.Sprintf("ERROR,invalid_precision:%v", err), nil
		}
		opts.Precision = value
	}
	if raw := strings.TrimSpace(params["hops"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_hops", nil
		}
		if parsed > graphRecallMaxHops {
			parsed = graphRecallMaxHops
		}
		opts.Hops = parsed
	}
	if raw := strings.TrimSpace(params["limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return opts, "ERROR,invalid_limit", nil
		}
		opts.Limit = parsed
	}
	opts.Limit = graphNormalizeLimit(opts.Limit)

	if raw := strings.ToLower(strings.TrimSpace(params["direction"])); raw != "" {
		switch raw {
		case "out", "in", "both":
			opts.Direction = raw
		default:
			return opts, "ERROR,invalid_direction", nil
		}
	}
	if raw := strings.TrimSpace(params["decay"]); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(parsed) || parsed <= 0 || parsed > 1 {
			return opts, "ERROR,invalid_decay", nil
		}
		opts.Decay = parsed
	}
	if raw := strings.TrimSpace(params["min_sources"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_min_sources", nil
		}
		opts.MinSources = parsed
	}
	if raw := strings.TrimSpace(params["branch_limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_branch_limit", nil
		}
		if parsed > graphRecallMaxBranch {
			parsed = graphRecallMaxBranch
		}
		opts.BranchLimit = parsed
	}
	if raw := strings.TrimSpace(params["budget"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_budget", nil
		}
		if parsed > graphRecallMaxBudget {
			parsed = graphRecallMaxBudget
		}
		opts.Budget = parsed
	}
	if raw := strings.TrimSpace(params["seed_limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_seed_limit", nil
		}
		opts.SeedLimit = parsed
	}
	opts.IncludeSeeds = parseBoolFlag(params["include_seeds"])
	opts.References = parseBoolFlag(params["references"])
	opts.Phrases = parseBoolFlag(params["phrases"])
	if raw := strings.TrimSpace(params["reference_limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return opts, "ERROR,invalid_reference_limit", nil
		}
		if parsed > graphRecallMaxReferences {
			parsed = graphRecallMaxReferences
		}
		opts.ReferenceLimit = parsed
	}

	expansion, err := graphParseRecallExpansion(params["expand"])
	if err != nil {
		return opts, fmt.Sprintf("ERROR,invalid_expand:%v", err), nil
	}
	opts.Expand = expansion

	opts.SynonymTypes = graphRecallResolveSynonymTypes(params["synonym_types"])

	rawTypes := params["type"]
	if strings.TrimSpace(rawTypes) == "" {
		rawTypes = params["types"]
	}
	opts.applyTypeFilter(graphParseTypeList(rawTypes))

	// `on` è il default perché alimentare la cache e iniettarne le scorciatoie
	// non cambia la *forma* della risposta, solo cosa si riesce a raggiungere.
	// `serve` sì — una convergenza già calcolata non porta con sé il cammino —
	// quindi va chiesto per nome.
	if raw := strings.ToLower(strings.TrimSpace(params["cache"])); raw != "" {
		switch raw {
		case "0", "off", "false", "no", "none":
			opts.Cache = graphRecallCacheOff
		case "1", "on", "true", "yes":
			opts.Cache = graphRecallCacheOn
		case "serve", "answer":
			opts.Cache = graphRecallCacheServe
		default:
			return opts, "ERROR,invalid_cache", nil
		}
	}
	if raw := strings.TrimSpace(params["cache_limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return opts, "ERROR,invalid_cache_limit", nil
		}
		if parsed > graphRecallMaxCacheLimit {
			parsed = graphRecallMaxCacheLimit
		}
		opts.CacheLimit = parsed
	}

	// La classe si calcola per ultima: dipende da campi che le righe sopra
	// possono ancora aver cambiato.
	opts.class = graphCacheClassOf(&opts)
	return opts, "", nil
}

// graphRecallResolveSynonymTypes: `-` disattiva i sinonimi dichiarati, una lista
// li sostituisce, l'assenza tiene i tipi di default.
func graphRecallResolveSynonymTypes(raw string) map[string]struct{} {
	trimmed := strings.TrimSpace(raw)
	if trimmed == graphClearToken {
		return map[string]struct{}{}
	}
	if trimmed == "" {
		set := make(map[string]struct{}, len(graphRecallSynonymTypeNames))
		for _, name := range graphRecallSynonymTypeNames {
			set[name] = struct{}{}
		}
		return set
	}
	set := make(map[string]struct{})
	for name := range graphParseTypeList(trimmed) {
		set[strings.ToLower(name)] = struct{}{}
	}
	return set
}

// applyTypeFilter decide come leggere l'adiacenza: senza filtro una scansione
// sola, con pochi tipi una scansione tipizzata per tipo (che resta servita
// dall'indice anche sui nodi hub), con troppi tipi una scansione filtrata.
func (opts *graphRecallOptions) applyTypeFilter(types map[string]struct{}) {
	if len(types) == 0 {
		opts.ScanTypes = nil
		opts.TypeFilter = nil
		return
	}
	effective := make(map[string]struct{}, len(types)+len(opts.SynonymTypes))
	for name := range types {
		effective[name] = struct{}{}
	}
	if opts.Expand.Synonym {
		for name := range opts.SynonymTypes {
			effective[name] = struct{}{}
		}
	}
	if len(effective) > graphRecallMaxTypeScans {
		opts.ScanTypes = nil
		opts.TypeFilter = effective
		return
	}
	names := make([]string, 0, len(effective))
	for name := range effective {
		names = append(names, name)
	}
	sort.Strings(names)
	opts.ScanTypes = names
	opts.TypeFilter = nil
}

func (opts *graphRecallOptions) isSynonymType(edgeType string) bool {
	if len(opts.SynonymTypes) == 0 || edgeType == "" {
		return false
	}
	_, ok := opts.SynonymTypes[strings.ToLower(edgeType)]
	return ok
}

// --- attraversamento ---------------------------------------------------------

type graphRecallLink struct {
	Edge      GraphEdgeRecord
	Peer      string
	Direction string
}

// graphRecallAffinity è quanta attivazione un arco lascia passare: il peso dice
// quanto la relazione conta, la confidence quanto ci si crede.
func graphRecallAffinity(edge *GraphEdgeRecord) float64 {
	if edge == nil {
		return 0
	}
	return graphRecallClamp01(edge.Weight) * graphRecallClamp01(graphEffectiveConfidence(edge))
}

func (db *Database) graphRecallLinks(nodeID string, opts *graphRecallOptions) ([]graphRecallLink, error) {
	// Nessun arco compare due volte: graphAdjacentEdge garantisce che una riga in
	// uscita parta da nodeID e una in entrata ci arrivi, quindi ne avrebbe due solo
	// un arco da un nodo a se stesso, che qui si scarta.
	links := make([]graphRecallLink, 0, min(opts.BranchLimit, graphAdjacencyInitialCap))
	collect := func(direction string, edgeType string) error {
		var prefix []byte
		if direction == "out" {
			prefix = graphAdjOutScanPrefix(nodeID, edgeType)
		} else {
			prefix = graphAdjInScanPrefix(nodeID, edgeType)
		}
		_, err := db.graphVisitAdjacency(prefix, opts.BranchLimit, nil, func(edge GraphEdgeRecord) bool {
			if len(opts.TypeFilter) > 0 {
				if _, ok := opts.TypeFilter[edge.Type]; !ok {
					return false
				}
			}
			peer := edge.To
			if direction == "in" {
				peer = edge.From
			}
			if peer != "" && peer != nodeID {
				links = append(links, graphRecallLink{Edge: edge, Peer: peer, Direction: direction})
			}
			return true
		})
		return err
	}

	directions := []string{opts.Direction}
	if opts.Direction == "both" {
		directions = []string{"out", "in"}
	}
	for _, direction := range directions {
		if len(opts.ScanTypes) == 0 {
			if err := collect(direction, ""); err != nil {
				return nil, err
			}
			continue
		}
		for _, edgeType := range opts.ScanTypes {
			if err := collect(direction, edgeType); err != nil {
				return nil, err
			}
		}
	}
	return links, nil
}

// --- risoluzione dei semi ----------------------------------------------------

type graphRecallSeedMatch struct {
	ID    string  `json:"id"`
	Score float64 `json:"score"`
	Match string  `json:"match"`
	// Word è la parola imparata che ha portato qui, quando match è "learned".
	Word string `json:"word,omitempty"`
	// Strength è quanto le parole trovate valgono quelle chieste, senza la
	// forma dell'id che Score considera: la somiglianza di una parola imparata
	// o di una grafia corretta. Assente quando sono proprio le parole chieste.
	Strength float64 `json:"strength,omitempty"`
}

type graphRecallSeedResolution struct {
	Term    string                 `json:"term"`
	Matches []graphRecallSeedMatch `json:"matches,omitempty"`
}

type graphRecallLexicalEvidence struct {
	Query        int // posizione della parola chiesta
	Weight       float64
	IndexedToken string
	Fuzzy        bool
	// Strength è quanto la parola trovata vale quella chiesta: 1 se è la
	// stessa, la somiglianza imparata altrimenti.
	Strength float64
	Learned  bool
}

func (db *Database) graphResolveRecallSeeds(opts *graphRecallOptions) ([]graphRecallSeedResolution, []string, error) {
	resolutions := make([]graphRecallSeedResolution, 0, len(opts.Seeds))
	unresolved := make([]string, 0)
	var learned map[string][]graphWordAssociate
	if opts.Phrases && opts.Expand.Learned {
		var tokens []string
		for _, term := range opts.Seeds {
			tokens = append(tokens, graphRecallTokens(term)...)
		}
		var err error
		if learned, err = db.graphLearnedSubstitutes(tokens); err != nil {
			return nil, nil, err
		}
	}
	for _, term := range opts.Seeds {
		if !opts.Phrases && opts.Expand.Learned {
			var err error
			if learned, err = db.graphLearnedSubstitutes(graphRecallTokens(term)); err != nil {
				return nil, nil, err
			}
		}
		matches, err := db.graphResolveRecallTerm(term, opts, learned)
		if err != nil {
			return nil, nil, err
		}
		if len(matches) == 0 {
			unresolved = append(unresolved, term)
			continue
		}
		resolutions = append(resolutions, graphRecallSeedResolution{Term: term, Matches: matches})
	}
	return resolutions, unresolved, nil
}

// graphResolveRecallTerm traduce un termine libero in nodi: prima l'id esatto,
// poi le parole condivise via indice lessicale — le sue e quelle che `learned`
// dice equivalenti —, poi i sinonimi dichiarati sul grafo. Ogni via porta il
// proprio punteggio, che diventa l'attivazione iniziale.
func (db *Database) graphResolveRecallTerm(
	term string,
	opts *graphRecallOptions,
	learned map[string][]graphWordAssociate,
) ([]graphRecallSeedMatch, error) {
	best := make(map[string]graphRecallSeedMatch)
	record := func(id string, score float64, match string, word string, strength float64) {
		id = graphNormalizeID(id)
		if id == "" || score <= 0 {
			return
		}
		if existing, ok := best[id]; ok && existing.Score >= score {
			return
		}
		found := graphRecallSeedMatch{ID: id, Score: graphRoundConfidence(score), Match: match, Word: word}
		if strength < 1 {
			found.Strength = graphRoundConfidence(strength)
		}
		best[id] = found
	}

	if _, found, err := db.graphGetNode(graphNormalizeID(term)); err != nil {
		return nil, err
	} else if found {
		record(term, 1, "exact", "", 1)
	}

	if opts.Expand.Lexical || len(learned) > 0 {
		termTokens := graphRecallTokens(term)
		weighted, documents, err := db.graphTermMetadataReady()
		if err != nil {
			return nil, err
		}
		queryWeights := make(map[string]float64, len(termTokens))
		// Le prove di un nodo stanno in ordine di parola chiesta: le parole si
		// percorrono una volta sola, quindi quella corrente è sempre l'ultima.
		candidates := make(map[string][]graphRecallLexicalEvidence)
		asking := 0
		addEvidence := func(id string, found graphRecallLexicalEvidence) {
			if found.Weight <= 0 || found.Strength <= 0 {
				return
			}
			found.Query = asking
			known := candidates[id]
			if last := len(known) - 1; last >= 0 && known[last].Query == asking {
				if known[last].Weight*known[last].Strength < found.Weight*found.Strength {
					known[last] = found
				}
				return
			}
			candidates[id] = append(known, found)
		}
		for position, token := range termTokens {
			asking = position
			// Le altre grafie della parola si cercano sempre, non solo quando
			// quella chiesta manca: un grafo scritto da più mani le ha entrambe.
			var spellings []string
			if opts.Expand.Lexical {
				if spellings, err = db.graphTermSpellings(token); err != nil {
					return nil, err
				}
			}
			frequency, spelledFrequency := uint64(0), uint64(0)
			if weighted {
				frequency, err = db.graphTermDocumentFrequency(token)
				if err != nil {
					return nil, err
				}
				for _, spelling := range spellings {
					count, err := db.graphTermDocumentFrequency(spelling)
					if err != nil {
						return nil, err
					}
					spelledFrequency += count
				}
			}
			queryWeight := 1.0
			if weighted {
				queryWeight = graphTermIDF(documents, frequency+spelledFrequency)
			}
			queryWeights[token] = queryWeight
			scanLimit := graphTermCandidateLimit
			if frequency > 0 && frequency < uint64(scanLimit) {
				scanLimit = int(frequency)
			}
			found := false
			if opts.Expand.Lexical {
				ids, err := db.graphTermCandidates(token, scanLimit)
				if err != nil {
					return nil, err
				}
				for _, id := range ids {
					addEvidence(id, graphRecallLexicalEvidence{Weight: queryWeight, IndexedToken: token, Strength: 1})
				}
				found = len(ids) != 0
				for _, spelling := range spellings {
					ids, err := db.graphTermCandidates(spelling, graphTermCandidateLimit)
					if err != nil {
						return nil, err
					}
					for _, id := range ids {
						addEvidence(id, graphRecallLexicalEvidence{
							Weight:       queryWeight * textSpellingWeight,
							IndexedToken: spelling,
							Strength:     1,
						})
					}
					found = found || len(ids) != 0
				}
			}
			for _, associate := range learned[token] {
				ids, err := db.graphWordNodes(associate.Word)
				if err != nil {
					return nil, err
				}
				for _, id := range ids {
					addEvidence(id, graphRecallLexicalEvidence{
						Weight:       queryWeight,
						IndexedToken: associate.Word,
						Strength:     associate.Strength,
						Learned:      true,
					})
				}
				found = found || len(ids) != 0
			}
			// Una parola che si sa tradurre non è un errore di battitura.
			if found || !weighted || !opts.Expand.Lexical {
				continue
			}
			approximate, err := db.graphTermRepairs(token)
			if err != nil {
				return nil, err
			}
			remaining := graphTermCandidateLimit
			for _, match := range approximate {
				if remaining <= 0 {
					break
				}
				limit := remaining
				if match.Frequency < uint64(limit) {
					limit = int(match.Frequency)
				}
				ids, err := db.graphTermCandidates(match.Token, limit)
				if err != nil {
					return nil, err
				}
				indexedWeight := graphTermIDF(documents, match.Frequency)
				if indexedWeight > queryWeight {
					indexedWeight = queryWeight
				}
				for _, id := range ids {
					addEvidence(id, graphRecallLexicalEvidence{
						Weight:       indexedWeight * match.Similarity,
						IndexedToken: match.Token,
						Fuzzy:        true,
						Strength:     1,
					})
				}
				remaining -= len(ids)
			}
		}
		totalQueryWeight := 0.0
		for _, weight := range queryWeights {
			totalQueryWeight += weight
		}
		averageWeight := 1.0
		if len(queryWeights) > 0 {
			averageWeight = totalQueryWeight / float64(len(queryWeights))
		}
		for id, evidence := range candidates {
			matchedTokens := make([]string, 0, 8)
			evidenceWeight, evidenceStrength, askedWeight := 0.0, 0.0, 0.0
			anyExact, anyFuzzy, learnedWord, learnedStrength := false, false, "", 0.0
			for _, item := range evidence {
				evidenceWeight += item.Weight
				evidenceStrength += item.Weight * item.Strength
				askedWeight += queryWeights[termTokens[item.Query]]
				if item.Learned {
					for _, part := range strings.Fields(item.IndexedToken) {
						matchedTokens = append(matchedTokens, textFold(part))
					}
					if item.Strength > learnedStrength {
						learnedWord, learnedStrength = item.IndexedToken, item.Strength
					}
					continue
				}
				matchedTokens = append(matchedTokens, textFold(item.IndexedToken))
				if item.Fuzzy {
					anyFuzzy = true
				} else {
					anyExact = true
				}
			}
			candidateTokens := graphRecallTokens(id)
			sharedIDTokens := 0
			for _, token := range candidateTokens {
				if slices.Contains(matchedTokens, textFold(token)) {
					sharedIDTokens++
				}
			}
			extraIDTokens := len(candidateTokens) - sharedIDTokens
			if extraIDTokens < 0 {
				extraIDTokens = 0
			}
			denominator := evidenceWeight +
				graphRecallUnmatchedQueryWeight*max(0, totalQueryWeight-evidenceWeight) +
				averageWeight*float64(extraIDTokens)
			score := 0.0
			if denominator > 0 {
				score = graphRecallClamp01(evidenceWeight / denominator)
			}
			// Quanto del testo si è ritrovato, per quanto le parole trovate
			// valgono quelle chieste. Senza parole imparate il fattore è 1.
			if learnedWord != "" {
				score *= evidenceStrength / evidenceWeight
			}
			if score < opts.Precision || score <= 0 {
				continue
			}
			// Un match lessicale non è mai buono quanto l'id esatto.
			matchKind, word := "lexical", ""
			switch {
			case anyExact:
			case learnedWord != "":
				matchKind, word = "learned", learnedWord
			case anyFuzzy:
				matchKind = "fuzzy"
			}
			record(id, score*0.99, matchKind, word, evidenceStrength/askedWeight)
		}
	}

	if opts.Expand.Synonym && len(best) > 0 {
		origins := make([]graphRecallSeedMatch, 0, len(best))
		for _, match := range best {
			origins = append(origins, match)
		}
		for _, origin := range origins {
			synonyms, err := db.graphSynonymsOf(origin.ID, opts)
			if err != nil {
				return nil, err
			}
			for _, synonym := range synonyms {
				strength := synonym.Score * graphRecallSynonymDecay
				record(synonym.ID, origin.Score*strength, "synonym", "", strength)
			}
		}
	}

	matches := make([]graphRecallSeedMatch, 0, len(best))
	for _, match := range best {
		matches = append(matches, match)
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Score == matches[j].Score {
			return matches[i].ID < matches[j].ID
		}
		return matches[i].Score > matches[j].Score
	})
	if len(matches) > opts.SeedLimit {
		matches = matches[:opts.SeedLimit]
	}
	return matches, nil
}

// graphSynonymsOf legge gli archi che dichiarano identità, in entrambi i versi:
// un alias è tale in tutte e due le direzioni anche quando l'arco è diretto.
func (db *Database) graphSynonymsOf(nodeID string, opts *graphRecallOptions) ([]graphRecallSeedMatch, error) {
	if len(opts.SynonymTypes) == 0 {
		return nil, nil
	}
	types := make([]string, 0, len(opts.SynonymTypes))
	for name := range opts.SynonymTypes {
		types = append(types, name)
	}
	sort.Strings(types)
	best := make(map[string]float64)
	for _, edgeType := range types {
		for _, direction := range []string{"out", "in"} {
			var prefix []byte
			if direction == "out" {
				prefix = graphAdjOutScanPrefix(nodeID, edgeType)
			} else {
				prefix = graphAdjInScanPrefix(nodeID, edgeType)
			}
			_, err := db.graphVisitAdjacency(prefix, opts.SeedLimit, nil, func(edge GraphEdgeRecord) bool {
				peer := edge.To
				if direction == "in" {
					peer = edge.From
				}
				if peer != "" && peer != nodeID {
					if affinity := graphRecallAffinity(&edge); affinity > best[peer] {
						best[peer] = affinity
					}
				}
				return true
			})
			if err != nil {
				return nil, err
			}
		}
	}
	out := make([]graphRecallSeedMatch, 0, len(best))
	for id, affinity := range best {
		out = append(out, graphRecallSeedMatch{ID: id, Score: affinity, Match: "synonym"})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score == out[j].Score {
			return out[i].ID < out[j].ID
		}
		return out[i].Score > out[j].Score
	})
	if len(out) > opts.SeedLimit {
		out = out[:opts.SeedLimit]
	}
	return out, nil
}

// --- diffusione dell'attivazione ---------------------------------------------

type graphRecallEdgeView struct {
	From       string  `json:"from"`
	Type       string  `json:"type,omitempty"`
	To         string  `json:"to"`
	Weight     float64 `json:"weight"`
	Confidence float64 `json:"confidence"`
	Modality   string  `json:"modality,omitempty"`
	Source     string  `json:"source,omitempty"`
	// Cached distingue una scorciatoia ricordata dalla cache da un arco vero.
	// È `omitempty` perché ogni risposta che non la usa resta identica a prima,
	// ed è un campo a sé invece di un tipo d'arco convenuto perché un tipo
	// riservato può sempre collidere con uno dichiarato da chi scrive il grafo.
	Cached bool `json:"cached,omitempty"`
}

func graphRecallSourceOf(props map[string]interface{}) string {
	if props == nil {
		return ""
	}
	raw, ok := props["src"]
	if !ok {
		raw, ok = props["source_key"]
	}
	if !ok {
		return ""
	}
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case json.Number:
		return value.String()
	case float64:
		if value >= 0 && math.Trunc(value) == value {
			return strconv.FormatUint(uint64(value), 10)
		}
	}
	return ""
}

func graphRecallEdgeViewOf(edge *GraphEdgeRecord) graphRecallEdgeView {
	return graphRecallEdgeView{
		From:       edge.From,
		Type:       edge.Type,
		To:         edge.To,
		Weight:     edge.Weight,
		Confidence: graphRoundConfidence(graphEffectiveConfidence(edge)),
		Modality:   graphEffectiveModality(edge),
		Source:     graphRecallSourceOf(edge.Props),
	}
}

type graphRecallTrace struct {
	Activation float64
	// Hops conta i passi fatti, Depth quanto ci si è allontanati dall'argomento:
	// attraversare un sinonimo è un passo che non cambia argomento, quindi costa
	// un hop e zero profondità.
	Hops   int
	Depth  int
	Parent string
	// Link è l'arco dell'ultimo passo e Shortcut la scorciatoia della cache che
	// ne fa le veci; un'origine non ha né l'uno né l'altra. La vista da
	// mostrare si costruisce in path, solo per ciò che esce davvero.
	Link     *GraphEdgeRecord
	Shortcut *graphRecallEdgeView
	// others sono gli arrivi dello stesso seme da altri vicini: non cambiano il
	// cammino, ma un nodo raggiunto per più strade è confermato più volte.
	others []graphRecallArrival
}

type graphRecallArrival struct {
	parent     string
	activation float64
}

// also registra un arrivo che non è il migliore, uno solo per vicino.
func (trace *graphRecallTrace) also(parent string, activation float64) {
	for i := range trace.others {
		if trace.others[i].parent == parent {
			trace.others[i].activation = max(trace.others[i].activation, activation)
			return
		}
	}
	if len(trace.others) < graphRecallMaxArrivals {
		trace.others = append(trace.others, graphRecallArrival{parent, activation})
	}
}

// reinforced è l'attivazione del cammino migliore più una parte di quella degli
// altri. Per una scorciatoia il più forte degli altri non conta: è il cammino
// che la scorciatoia ricorda, ritrovato.
func (trace *graphRecallTrace) reinforced() float64 {
	if len(trace.others) == 0 {
		return trace.Activation
	}
	values := make([]float64, 0, len(trace.others))
	for _, other := range trace.others {
		if other.parent != trace.Parent || trace.Shortcut != nil {
			values = append(values, other.activation)
		}
	}
	sort.Float64s(values)
	if trace.Shortcut != nil && len(values) > 0 {
		values = values[:len(values)-1]
	}
	return trace.Activation + (1-trace.Activation)*graphRecallReinforcement*graphRecallNoisyOr(values)
}

type graphRecallNode struct {
	ID     string
	Traces map[string]*graphRecallTrace
}

type graphRecallRun struct {
	Nodes     map[string]*graphRecallNode
	Origins   map[string]struct{}
	Seeds     int
	Expanded  int
	Hydrated  int
	Injected  int
	Truncated bool
}

type graphRecallFrontierItem struct {
	NodeID     string
	Seed       string
	Activation float64
	Depth      int
}

// touch registra (o migliora) l'attivazione di un nodo per un seme. Ritorna true
// solo quando il cammino è nuovo o migliore: è ciò che impedisce ai cicli di
// rientrare in frontiera.
func (run *graphRecallRun) touch(
	nodeID string,
	seed string,
	activation float64,
	hops int,
	depth int,
	parent string,
	link *GraphEdgeRecord,
	shortcut *graphRecallEdgeView,
) bool {
	node, ok := run.Nodes[nodeID]
	if !ok {
		node = &graphRecallNode{ID: nodeID, Traces: make(map[string]*graphRecallTrace, 1)}
		run.Nodes[nodeID] = node
	}
	trace, ok := node.Traces[seed]
	if ok && trace.Activation >= activation {
		// Una scorciatoia ritrovata per davvero cede il posto al cammino vero,
		// a parità di forza: `via` mostra la prova invece del ricordo, e solo
		// così la cache può contarla come riscoperta (vedi observeRun). Il nodo
		// è già stato espanso, quindi non torna in frontiera.
		if trace.Shortcut != nil && link != nil &&
			activation >= trace.Activation*(1-graphRecallCachedTolerance) {
			trace.Hops, trace.Depth, trace.Parent, trace.Link, trace.Shortcut = hops, depth, parent, link, nil
		} else if link != nil && (parent != trace.Parent || trace.Shortcut != nil) && !run.passes(parent, seed, nodeID) {
			trace.also(parent, activation)
		}
		return false
	}
	var others []graphRecallArrival
	if ok {
		if others = trace.others; trace.Link != nil && trace.Parent != parent {
			trace.also(trace.Parent, trace.Activation)
			others = trace.others
		}
	}
	node.Traces[seed] = &graphRecallTrace{
		others:     others,
		Activation: activation,
		Hops:       hops,
		Depth:      depth,
		Parent:     parent,
		Link:       link,
		Shortcut:   shortcut,
	}
	return true
}

// passes dice se il cammino che ha portato un seme fino a from attraversa già
// nodeID: un arrivo del genere è un giro su se stesso, non una conferma.
func (run *graphRecallRun) passes(from string, seed string, nodeID string) bool {
	for step := 0; step <= graphRecallMaxHops; step++ {
		if from == nodeID {
			return true
		}
		node := run.Nodes[from]
		if node == nil || node.Traces[seed] == nil {
			return false
		}
		trace := node.Traces[seed]
		if trace.Link == nil && trace.Shortcut == nil {
			return false
		}
		from = trace.Parent
	}
	return false
}

// path ricostruisce all'indietro la catena di archi che ha portato l'attivazione
// di un seme fino a un nodo.
func (run *graphRecallRun) path(nodeID string, seed string) []graphRecallEdgeView {
	reversed := make([]graphRecallEdgeView, 0, graphRecallMaxHops)
	current := nodeID
	for step := 0; step <= graphRecallMaxHops; step++ {
		node, ok := run.Nodes[current]
		if !ok {
			break
		}
		trace, ok := node.Traces[seed]
		if !ok {
			break
		}
		if trace.Shortcut != nil {
			reversed = append(reversed, *trace.Shortcut)
		} else if trace.Link != nil {
			reversed = append(reversed, graphRecallEdgeViewOf(trace.Link))
		} else {
			break
		}
		current = trace.Parent
	}
	for left, right := 0, len(reversed)-1; left < right; left, right = left+1, right-1 {
		reversed[left], reversed[right] = reversed[right], reversed[left]
	}
	return reversed
}

// graphRecallInjectCache legge le scorciatoie note di ogni origine e le mette
// in frontiera come se fossero già state percorse.
//
// Tre vincoli, tutti necessari perché la cache resti un acceleratore e non
// diventi una seconda sorgente di verità:
//
//   - il totale è limitato da `cache_limit`, quindi una cache grassa non può
//     allargare la recall oltre quello che il chiamante ha chiesto;
//   - l'attivazione iniettata è comunque il prodotto seme × forza ricordata e
//     passa dallo stesso `floor` della diffusione vera, quindi una scorciatoia
//     debole non entra;
//   - il nodo viene toccato con `touch`, quindi se la diffusione vera lo
//     raggiunge meglio la traccia migliore vince come sempre.
func (db *Database) graphRecallInjectCache(
	run *graphRecallRun,
	resolutions []graphRecallSeedResolution,
	opts *graphRecallOptions,
	floor float64,
) []graphRecallFrontierItem {
	if opts == nil || opts.Cache == graphRecallCacheOff || opts.CacheLimit <= 0 {
		return nil
	}
	store := db.graphCacheOrNil()
	if store == nil {
		return nil
	}
	remaining := opts.CacheLimit
	var injected []graphRecallFrontierItem
	for _, resolution := range resolutions {
		for _, match := range resolution.Matches {
			if remaining <= 0 {
				return injected
			}
			for _, member := range store.linksOf(match.ID, remaining, opts.class) {
				if remaining <= 0 {
					return injected
				}
				activation := match.Score * graphRecallClamp01(member.Score)
				if activation < floor {
					continue
				}
				depth := member.Distance
				if depth < 1 {
					depth = 1
				}
				edge := graphRecallEdgeView{
					From:       match.ID,
					Type:       "cached",
					To:         member.ID,
					Weight:     graphRecallClamp01(member.Score),
					Confidence: graphRoundConfidence(member.Score),
					Modality:   graphModalityForConfidence(member.Score),
					Cached:     true,
				}
				if !run.touch(member.ID, resolution.Term, activation, 1, depth, match.ID, nil, &edge) {
					continue
				}
				remaining--
				run.Injected++
				injected = append(injected, graphRecallFrontierItem{
					NodeID:     member.ID,
					Seed:       resolution.Term,
					Activation: activation,
					Depth:      depth,
				})
			}
		}
	}
	return injected
}

// graphRecallFanFactor smorza l'attivazione che attraversa un nodo molto
// collegato: chi è vicino a tutto non dice niente di chi gli sta accanto, e
// senza questo freno due argomenti qualsiasi si incontrano sempre nello stesso
// hub. Vale solo per i nodi di passaggio, mai per i semi: i loro vicini sono
// ciò che è stato chiesto, e a un hop l'attivazione resta seme × arco.
func graphRecallFanFactor(degree int) float64 {
	if degree <= graphRecallFreeFan {
		return 1
	}
	return math.Sqrt(graphRecallFreeFan / float64(degree))
}

func (db *Database) graphRecallSpread(
	resolutions []graphRecallSeedResolution,
	opts *graphRecallOptions,
	progress func(completed int, total int),
) (*graphRecallRun, error) {
	run := &graphRecallRun{
		Nodes:   make(map[string]*graphRecallNode),
		Origins: make(map[string]struct{}),
		Seeds:   len(resolutions),
	}
	if len(resolutions) == 0 {
		return run, nil
	}

	// Un nodo arriva alla soglia solo se almeno un seme gli porta precision/semi:
	// il noisy-OR non supera mai la somma delle attivazioni, quindi tagliare qui
	// non perde convergenze.
	//
	// Il minimo assoluto vale però solo dove la diffusione può moltiplicarsi.
	// A un solo hop l'attivazione è `seme × peso dell'arco` e non si propaga:
	// la spesa è già limitata da BranchLimit e da Budget, e alzare il pavimento
	// a 0.01 significa soltanto rendere invisibili gli archi leggeri. Con un
	// peso che porta una frequenza relativa — un indice invertito costruito sul
	// grafo — quel taglio cancella la coda della distribuzione: misurato su
	// image-sign-db, 100 immagini a 1024 costellazioni, il peso più piccolo vale
	// 0.0014 e il pavinento fisso costava 3 punti di rank-1 su 100. Oltre il
	// primo hop il vincolo resta, perché lì la coda si moltiplica davvero.
	floor := opts.Precision / float64(len(resolutions))
	if opts.Hops > 1 && floor < graphRecallMinActivation {
		floor = graphRecallMinActivation
	}
	if floor <= 0 {
		floor = graphRecallEpsilonActivation
	}

	frontier := make([]graphRecallFrontierItem, 0, len(resolutions)*opts.SeedLimit)
	for _, resolution := range resolutions {
		for _, match := range resolution.Matches {
			run.Origins[match.ID] = struct{}{}
			if run.touch(match.ID, resolution.Term, match.Score, 0, 0, "", nil, nil) {
				frontier = append(frontier, graphRecallFrontierItem{
					NodeID:     match.ID,
					Seed:       resolution.Term,
					Activation: match.Score,
				})
			}
		}
	}

	// Le scorciatoie ricordate entrano in frontiera insieme ai semi, non dopo:
	// un legame che era costato tre hop ne costa zero, e la diffusione riparte
	// da lì con il budget ancora intero. È tutta la ragione della cache.
	frontier = append(frontier, db.graphRecallInjectCache(run, resolutions, opts, floor)...)

	// I legami di un nodo si leggono una volta per recall: ogni seme che ci
	// passa li ritrova qui, e il budget paga la lettura, non il passaggio.
	known := make(map[string][]graphRecallLink)
	type step struct{ node, seed string }
	budget := opts.Budget
	for hop := 1; hop <= opts.Hops && len(frontier) > 0; hop++ {
		// Prima i cammini più forti: quando il budget finisce, a restare fuori
		// sono i più deboli. L'ordine totale rende identiche due recall uguali.
		sort.Slice(frontier, func(i, j int) bool {
			left, right := &frontier[i], &frontier[j]
			if left.Activation != right.Activation {
				return left.Activation > right.Activation
			}
			if left.NodeID != right.NodeID {
				return left.NodeID < right.NodeID
			}
			return left.Seed < right.Seed
		})
		var next []graphRecallFrontierItem
		queued := make(map[step]int)
		for _, item := range frontier {
			if budget <= 0 {
				run.Truncated = true
				break
			}
			links, ok := known[item.NodeID]
			if !ok {
				var err error
				if links, err = db.graphRecallLinks(item.NodeID, opts); err != nil {
					return nil, err
				}
				known[item.NodeID] = links
				run.Expanded++
				run.Hydrated += len(links)
				budget -= len(links) + 1
			}
			fan := 1.0
			if _, origin := run.Origins[item.NodeID]; !origin {
				fan = graphRecallFanFactor(len(links))
			}
			if progress != nil {
				completed := opts.Budget - budget
				if completed > opts.Budget {
					completed = opts.Budget
				}
				progress(completed, opts.Budget)
			}
			for i := range links {
				link := &links[i]
				synonym := opts.isSynonymType(link.Edge.Type)
				depth := item.Depth + 1
				carried := item.Activation * fan
				if synonym {
					depth = item.Depth
					carried = item.Activation
				}
				decay := opts.effectiveDecay(link.Edge.Type, synonym)
				activation := carried * decay * graphRecallAffinity(&link.Edge)
				if activation < floor {
					continue
				}
				if !run.touch(link.Peer, item.Seed, activation, hop, depth, item.NodeID, &link.Edge, nil) {
					continue
				}
				if hop < opts.Hops {
					reached := graphRecallFrontierItem{
						NodeID:     link.Peer,
						Seed:       item.Seed,
						Activation: activation,
						Depth:      depth,
					}
					// touch ha già detto che questo cammino è il migliore: quello
					// in coda per lo stesso nodo e seme è superato.
					at := step{link.Peer, item.Seed}
					if position, ok := queued[at]; ok {
						next[position] = reached
					} else {
						queued[at] = len(next)
						next = append(next, reached)
					}
				}
			}
		}
		if budget <= 0 {
			run.Truncated = true
			break
		}
		frontier = next
	}
	return run, nil
}

// --- risultati ---------------------------------------------------------------

type graphRecallSourceView struct {
	Seed       string  `json:"seed"`
	Activation float64 `json:"activation"`
	// Hops sono i passi percorsi, sinonimi compresi.
	Hops int `json:"hops"`
}

type graphRecallAssociation struct {
	ID      string  `json:"id"`
	Score   float64 `json:"score"`
	Novelty float64 `json:"novelty"`
	// Distance è la distanza concettuale minima da un seme: i passi fra sinonimi
	// non contano, perché non cambiano argomento.
	Distance    int  `json:"distance"`
	SourceCount int  `json:"source_count"`
	Bridge      bool `json:"bridge,omitempty"`
	// Cached: l'associazione arriva da una convergenza già calcolata
	// (`cache=serve`), quindi non porta con sé il cammino che l'ha prodotta.
	Cached     bool                     `json:"cached,omitempty"`
	Labels     []string                 `json:"labels,omitempty"`
	References []GraphReferenceSentence `json:"references,omitempty"`
	Sources    []graphRecallSourceView  `json:"sources"`
	Via        []graphRecallEdgeView    `json:"via,omitempty"`
}

type graphRecallPayload struct {
	Seeds        []graphRecallSeedResolution `json:"seeds"`
	Unresolved   []string                    `json:"unresolved,omitempty"`
	Associations []graphRecallAssociation    `json:"associations"`
}

// graphRecallNovelty premia ciò che è lontano da ogni seme e insieme co-attivato
// da molti: il vicino immediato di un seme è ovvio, il nodo a tre passi che due
// semi raggiungono entrambi è la correlazione che nessuno ha chiesto.
func graphRecallNovelty(score float64, distance int, sourceCount int, seedCount int) float64 {
	if distance < 1 || seedCount < 1 {
		return 0
	}
	distanceFactor := float64(distance) / float64(distance+1)
	coverage := float64(sourceCount) / float64(seedCount)
	if coverage > 1 {
		coverage = 1
	}
	return graphRoundConfidence(score * distanceFactor * coverage)
}

func (run *graphRecallRun) associations(opts *graphRecallOptions) []graphRecallAssociation {
	out := make([]graphRecallAssociation, 0, len(run.Nodes))
	strongest := make(map[string]string, len(run.Nodes))
	for id, node := range run.Nodes {
		if !opts.IncludeSeeds {
			if _, isOrigin := run.Origins[id]; isOrigin {
				continue
			}
		}
		if len(node.Traces) < opts.MinSources {
			continue
		}
		activations := make([]float64, 0, len(node.Traces))
		sources := make([]graphRecallSourceView, 0, len(node.Traces))
		distance := math.MaxInt32
		bestSeed := ""
		bestActivation := -1.0
		for seed, trace := range node.Traces {
			// A un solo hop la promessa è più forte del ritocco: seme × decay × arco.
			if opts.Hops > 1 {
				activations = append(activations, trace.reinforced())
			} else {
				activations = append(activations, trace.Activation)
			}
			sources = append(sources, graphRecallSourceView{
				Seed:       seed,
				Activation: graphRoundConfidence(trace.Activation),
				Hops:       trace.Hops,
			})
			if trace.Depth < distance {
				distance = trace.Depth
			}
			// Due semi possono arrivare con la stessa attivazione. L'ordine di
			// una map Go non è stabile: senza il secondo confronto il cammino in
			// `via` cambiava fra due recall identiche (e fra sync e job).
			if trace.Activation > bestActivation ||
				(trace.Activation == bestActivation && (bestSeed == "" || seed < bestSeed)) {
				bestActivation = trace.Activation
				bestSeed = seed
			}
		}
		sort.Float64s(activations)
		score := graphRecallNoisyOr(activations)
		if score < opts.Precision {
			continue
		}
		sort.Slice(sources, func(i, j int) bool {
			if sources[i].Activation == sources[j].Activation {
				return sources[i].Seed < sources[j].Seed
			}
			return sources[i].Activation > sources[j].Activation
		})
		out = append(out, graphRecallAssociation{
			ID:          id,
			Score:       graphRoundConfidence(score),
			Novelty:     graphRecallNovelty(score, distance, len(node.Traces), run.Seeds),
			Distance:    distance,
			SourceCount: len(node.Traces),
			Bridge:      len(node.Traces) > 1,
			Sources:     sources,
		})
		strongest[id] = bestSeed
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		if out[i].SourceCount != out[j].SourceCount {
			return out[i].SourceCount > out[j].SourceCount
		}
		if out[i].Distance != out[j].Distance {
			return out[i].Distance < out[j].Distance
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	for i := range out {
		out[i].Via = run.path(out[i].ID, strongest[out[i].ID])
	}
	return out
}

// graphBoundEpisodeReference conserva solo frasi intere entro il tetto di una
// reference. Un episodio enorme non può trasformare una recall bounded in una
// lettura arbitrariamente grande.
func graphBoundEpisodeReference(raw []byte) string {
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return ""
	}
	if len(text) <= graphMaxReferenceLen {
		return text
	}
	// Anche la punteggiatura delle scritture che non usano il punto latino.
	prefix := textClip(text, graphMaxReferenceLen)
	index := strings.LastIndexAny(prefix, ".!?。！？｡।؟۔")
	if index < graphMaxReferenceLen/2 {
		return ""
	}
	_, size := utf8.DecodeRuneInString(prefix[index:])
	return prefix[:index+size]
}

// hydrateAssociationEvidence legge i record solo dei nodi che escono davvero:
// la diffusione non tocca i payload dei nodi. Con `references=1` aggiunge sia
// le frasi registrate sul nodo sia gli episodi citati da `edge.props.src`.
func (db *Database) graphHydrateAssociationEvidence(
	associations []graphRecallAssociation,
	opts *graphRecallOptions,
) int {
	remaining := 0
	if opts != nil && opts.References {
		remaining = opts.ReferenceLimit
	}
	hydrated := 0
	for i := range associations {
		if remaining <= 0 {
			associations[i].Labels = db.graphNodeLabels(associations[i].ID)
			continue
		}
		record, found, err := db.graphGetNode(associations[i].ID)
		if err != nil || !found {
			continue
		}
		associations[i].Labels = record.Labels
		seen := make(map[string]struct{}, len(record.References)+len(associations[i].Via))
		for _, reference := range record.References {
			if remaining <= 0 {
				break
			}
			if _, ok := seen[reference.ID]; ok {
				continue
			}
			if reference.Source == "" {
				reference.Source = "node:" + record.ID
			}
			seen[reference.ID] = struct{}{}
			associations[i].References = append(associations[i].References, reference)
			remaining--
			hydrated++
		}
		for _, edge := range associations[i].Via {
			if remaining <= 0 {
				break
			}
			if edge.Source == "" {
				continue
			}
			key, err := strconv.ParseUint(edge.Source, 10, 64)
			if err != nil {
				continue
			}
			referenceID := "episode_" + edge.Source
			if _, ok := seen[referenceID]; ok {
				continue
			}
			payload, err := db.readValuePayload(key)
			if err != nil {
				continue
			}
			text := graphBoundEpisodeReference(payload)
			if text == "" {
				continue
			}
			seen[referenceID] = struct{}{}
			associations[i].References = append(
				associations[i].References,
				GraphReferenceSentence{
					ID:     referenceID,
					Text:   text,
					Source: "episode:" + edge.Source,
				},
			)
			remaining--
			hydrated++
		}
	}
	return hydrated
}

// --- handler -----------------------------------------------------------------

func (db *Database) handleGraphRecall(args string) (string, error) {
	params := parseKeyValueArgs(args)
	opts, errResp, err := graphParseRecallOptions(params)
	if errResp != "" {
		return errResp, nil
	}
	if err != nil {
		return "", err
	}
	fields, err := db.executeGraphRecall(&opts, nil)
	if err != nil {
		return "", err
	}
	return microOK(fields...).Render(), nil
}

// executeGraphRecall è il corpo condiviso dalla via sincrona e dal job. Il
// callback è nil nella prima e aggiorna completed/total nella seconda; tenere
// qui il lavoro impedisce alle due forme di divergere nella risposta.
func (db *Database) executeGraphRecall(
	opts *graphRecallOptions,
	progress func(completed int, total int),
) ([]microField, error) {
	db.graphPrepareRecallDecay(opts)
	resolutions, unresolved, err := db.graphResolveRecallSeeds(opts)
	if err != nil {
		return nil, err
	}
	resolved := 0
	for _, resolution := range resolutions {
		resolved += len(resolution.Matches)
	}
	origins := graphCacheOrigins(resolutions)

	store := db.graphCacheOrNil()
	// Prima della lettura: una scrittura che arriva durante la diffusione deve
	// lasciare vecchia la convergenza, non farla sembrare fresca.
	epoch := store.currentEpoch()
	signature := ""
	if store != nil && opts.Cache != graphRecallCacheOff && len(origins) > 0 {
		signature = graphCacheSignature(origins, opts)
	}

	// `cache=serve`: se lo stesso confronto è già stato fatto e da allora il
	// grafo non è stato toccato, la risposta è quella. Le etichette e le
	// reference si idratano comunque dal vivo, quindi ciò che si riusa è il
	// confronto — la parte cara — non i dati dei nodi.
	if opts.Cache == graphRecallCacheServe && signature != "" {
		if members, hit := store.lookupCommon(signature, opts.class); hit {
			associations := make([]graphRecallAssociation, 0, len(members))
			for _, member := range members {
				associations = append(associations, graphRecallAssociation{
					ID:          member.ID,
					Score:       graphRoundConfidence(member.Score),
					Distance:    member.Distance,
					SourceCount: member.Sources,
					Bridge:      member.Sources > 1,
					Cached:      true,
					Sources:     []graphRecallSourceView{},
				})
			}
			if len(associations) > opts.Limit {
				associations = associations[:opts.Limit]
			}
			references := db.graphHydrateAssociationEvidence(associations, opts)
			return graphRecallResponseFields(
				opts, resolutions, unresolved, associations,
				resolved, len(associations), 0, 0, references, false,
				"hit", 0, 0, 0,
			)
		}
	}

	run, err := db.graphRecallSpread(resolutions, opts, progress)
	if err != nil {
		return nil, err
	}
	associations := run.associations(opts)
	references := db.graphHydrateAssociationEvidence(associations, opts)

	cacheState := "off"
	cacheLinks, cacheCommon := 0, 0
	if store != nil && opts.Cache != graphRecallCacheOff {
		cacheState = "miss"
		cacheLinks, cacheCommon = store.observeRun(run, associations, opts, signature, epoch)
	}

	return graphRecallResponseFields(
		opts, resolutions, unresolved, associations,
		resolved, len(run.Nodes), run.Expanded, run.Hydrated, references, run.Truncated,
		cacheState, run.Injected, cacheLinks, cacheCommon,
	)
}

// graphRecallResponseFields tiene in un posto solo la risposta strutturata. La
// via sincrona la rende direttamente; JOB vi antepone job=<id> senza dover
// ri-analizzare una riga già formattata.
func graphRecallResponseFields(
	opts *graphRecallOptions,
	resolutions []graphRecallSeedResolution,
	unresolved []string,
	associations []graphRecallAssociation,
	resolved int,
	visited int,
	expanded int,
	hydrated int,
	references int,
	truncated bool,
	cacheState string,
	cacheInjected int,
	cacheLinks int,
	cacheCommon int,
) ([]microField, error) {
	bridges := 0
	for _, association := range associations {
		if association.SourceCount > 1 {
			bridges++
		}
	}
	payload, err := graphEncodeJSON(graphRecallPayload{
		Seeds:        resolutions,
		Unresolved:   unresolved,
		Associations: associations,
	})
	if err != nil {
		return nil, err
	}
	return []microField{
		mf("command", "GRAPH_RECALL"),
		mfi("seeds", len(opts.Seeds)),
		mfi("resolved", resolved),
		mfi("visited", visited),
		mfi("expanded", expanded),
		mfi("hydrated", hydrated),
		mfi("references", references),
		mfi("count", len(associations)),
		mfi("bridges", bridges),
		mfi("truncated", boolToInt(truncated)),
		mf("precision", fmt.Sprintf("%.3f", opts.Precision)),
		mf("decay", formatGraphCacheFloat(opts.Decay)),
		mf("cache_decay", formatGraphCacheFloat(opts.cacheDecay())),
		mfi("decay_relations", opts.relationDecayProfile.count()),
		mf("decay_profile", graphRecallDecayProfileToken(opts.relationDecayProfile)),
		mf("cache", cacheState),
		mfi("cache_injected", cacheInjected),
		mfi("cache_links", cacheLinks),
		mfi("cache_common", cacheCommon),
		mf("payload", payload),
	}, nil
}

type graphSimilarMatch struct {
	ID          string   `json:"id"`
	Score       float64  `json:"score"`
	Context     float64  `json:"context,omitempty"`
	Lexical     float64  `json:"lexical,omitempty"`
	SharedCount int      `json:"shared_count,omitempty"`
	Shared      []string `json:"shared,omitempty"`
	Labels      []string `json:"labels,omitempty"`
	// links sono i legami letti per il confronto: GRAPH_SUGGEST ci trova i
	// fatti da proporre senza rileggerli.
	links []graphRecallLink
}

// handleGraphSimilar risponde a "che altro somiglia a questo?" senza vettori:
// due nodi si somigliano se ricorrono negli stessi contesti (stessi vicini) o se
// i loro id sono fatti delle stesse parole.
func (db *Database) handleGraphSimilar(args string) (string, error) {
	params := parseKeyValueArgs(args)
	nodeID := graphNormalizeID(params["id"])
	if nodeID == "" {
		return "ERROR,graph_similar_requires_id", nil
	}

	opts := graphRecallOptions{
		Precision:   graphSimilarDefaultPrecision,
		Limit:       graphSimilarDefaultLimit,
		Direction:   "both",
		BranchLimit: graphRecallDefaultBranch,
		Budget:      graphRecallDefaultBudget,
		SeedLimit:   graphRecallDefaultSeedLimit,
		Expand:      graphRecallExpansion{Exact: true},
	}
	opts.SynonymTypes = graphRecallResolveSynonymTypes(params["synonym_types"])

	useContext, useLexical := true, true
	switch strings.ToLower(strings.TrimSpace(params["by"])) {
	case "", "all", "*":
	case "context", "neighbors", "neighbours":
		useLexical = false
	case "lexical", "words":
		useContext = false
	default:
		return "ERROR,invalid_by", nil
	}

	if raw := strings.TrimSpace(params["precision"]); raw != "" {
		value, _, err := graphParseConfidenceToken(raw)
		if err != nil {
			return fmt.Sprintf("ERROR,invalid_precision:%v", err), nil
		}
		opts.Precision = value
	}
	if raw := strings.TrimSpace(params["limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return "ERROR,invalid_limit", nil
		}
		opts.Limit = graphNormalizeLimit(parsed)
	}
	if raw := strings.ToLower(strings.TrimSpace(params["direction"])); raw != "" {
		switch raw {
		case "out", "in", "both":
			opts.Direction = raw
		default:
			return "ERROR,invalid_direction", nil
		}
	}
	if raw := strings.TrimSpace(params["branch_limit"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return "ERROR,invalid_branch_limit", nil
		}
		if parsed > graphRecallMaxBranch {
			parsed = graphRecallMaxBranch
		}
		opts.BranchLimit = parsed
	}
	if raw := strings.TrimSpace(params["budget"]); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return "ERROR,invalid_budget", nil
		}
		if parsed > graphRecallMaxBudget {
			parsed = graphRecallMaxBudget
		}
		opts.Budget = parsed
	}
	rawTypes := params["type"]
	if strings.TrimSpace(rawTypes) == "" {
		rawTypes = params["types"]
	}
	opts.applyTypeFilter(graphParseTypeList(rawTypes))

	matches, truncated, err := db.graphSimilarMatches(nodeID, &opts, useContext, useLexical)
	if err != nil {
		return "", err
	}
	for i := range matches {
		matches[i].Labels = db.graphNodeLabels(matches[i].ID)
	}
	payload, err := graphEncodeJSON(matches)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"SUCCESS,command=GRAPH_SIMILAR,id=%s,count=%d,truncated=%d,payload=%s",
		nodeID,
		len(matches),
		boolToInt(truncated),
		payload,
	), nil
}

// graphSimilarContext è il contesto di un nodo: i suoi vicini, quanto ognuno
// distingue, e con quale relazione ci è legato.
type graphSimilarContext struct {
	peers     []string // in ordine, così il budget taglia sempre negli stessi punti
	weights   map[string]float64
	relations map[string]map[graphSimilarRelation]struct{}
	profile   map[graphSimilarRelation]struct{}
}

type graphSimilarRelation struct{ direction, edgeType string }

func graphReverseDirection(direction string) string {
	switch direction {
	case "in":
		return "out"
	case "out":
		return "in"
	default:
		return direction
	}
}

func newGraphSimilarContext(links []graphRecallLink) *graphSimilarContext {
	context := &graphSimilarContext{
		weights:   make(map[string]float64, len(links)),
		relations: make(map[string]map[graphSimilarRelation]struct{}, len(links)),
		profile:   make(map[graphSimilarRelation]struct{}),
	}
	for i := range links {
		link := &links[i]
		relations, ok := context.relations[link.Peer]
		if !ok {
			relations = make(map[graphSimilarRelation]struct{}, 1)
			context.relations[link.Peer] = relations
			context.peers = append(context.peers, link.Peer)
			context.weights[link.Peer] = 1
		}
		rel := graphSimilarRelation{link.Direction, link.Edge.Type}
		relations[rel] = struct{}{}
		context.profile[rel] = struct{}{}
	}
	sort.Strings(context.peers)
	return context
}

// graphSimilarPeerWeight è il peso di un vicino in comune: condividere un nodo
// raro dice molto, condividere quello a cui sono collegati tutti quasi niente.
func graphSimilarPeerWeight(degree int) float64 {
	return 1 / math.Log(math.E+float64(degree))
}

// similarity è un Jaccard pesato fra i vicini dei due nodi. Un vicino comune
// raggiunto con un'altra relazione vale meno: il paese in cui si è nati e
// quello in cui si trova un aeroporto sono lo stesso nodo, non lo stesso
// contesto.
func (context *graphSimilarContext) similarity(links []graphRecallLink) float64 {
	const (
		absent = iota
		otherRelation
		sameRelation
	)
	peers := make(map[string]int, len(links))
	common := 0
	profile := make(map[graphSimilarRelation]struct{})
	for i := range links {
		link := &links[i]
		rel := graphSimilarRelation{link.Direction, link.Edge.Type}
		if len(context.profile) > 1 {
			profile[rel] = struct{}{}
		}
		state := otherRelation
		relations, ok := context.relations[link.Peer]
		if ok {
			if _, same := relations[rel]; same {
				state = sameRelation
			}
		}
		if ok && peers[link.Peer] == absent {
			common++
		}
		peers[link.Peer] = max(peers[link.Peer], state)
	}
	total, shared := 0.0, 0.0
	for _, peer := range context.peers {
		weight := context.weights[peer]
		total += weight
		switch peers[peer] {
		case sameRelation:
			shared += weight
		case otherRelation:
			shared += weight * graphSimilarOtherRelation
		}
	}
	if total == 0 {
		return 0
	}
	// Dei vicini che ha solo l'altro nodo non si conosce il grado: pesano
	// quanto la media di quelli noti.
	average := total / float64(len(context.peers))
	score := graphRecallClamp01(shared / (total + average*float64(len(peers)-common)))
	// La prima relazione conta già nel vicino comune. Altri tipi nello
	// stesso verso rafforzano la somiglianza in proporzione al loro Jaccard.
	// Senza vicini condivisi il profilo da solo non dà alcun punteggio.
	overlap := 0
	for rel := range profile {
		if _, ok := context.profile[rel]; ok {
			overlap++
		}
	}
	if overlap > 1 {
		union := len(context.profile) + len(profile) - overlap
		support := float64(overlap-1) / float64(union-1)
		score += score * (1 - score) * support
	}
	return score
}

func (db *Database) graphSimilarMatches(
	nodeID string,
	opts *graphRecallOptions,
	useContext bool,
	useLexical bool,
) ([]graphSimilarMatch, bool, error) {
	budget := opts.Budget
	truncated := false
	shared := make(map[string][]string)
	sharedCounts := make(map[string]int)
	sharedWeights := make(map[string]float64)
	candidates := make(map[string]struct{})

	var base *graphSimilarContext
	if useContext {
		baseLinks, err := db.graphRecallLinks(nodeID, opts)
		if err != nil {
			return nil, false, err
		}
		budget -= len(baseLinks) + 1
		base = newGraphSimilarContext(baseLinks)
		// A -> P <- B: per trovare chi punta allo stesso vicino si
		// torna indietro da P. Per confrontare B si usa il verso di A.
		reverse := *opts
		reverse.Direction = graphReverseDirection(opts.Direction)
		for _, peer := range base.peers {
			if budget <= 0 {
				truncated = true
				break
			}
			peerLinks, err := db.graphRecallLinks(peer, &reverse)
			if err != nil {
				return nil, false, err
			}
			budget -= len(peerLinks) + 1
			weight := graphSimilarPeerWeight(len(peerLinks))
			base.weights[peer] = weight
			// Anche prima del taglio dei candidati conta la relazione
			// migliore per ciascun vicino, una sola volta.
			reached := make(map[string]bool, len(peerLinks))
			for i := range peerLinks {
				link := &peerLinks[i]
				if link.Peer == nodeID {
					continue
				}
				rel := graphSimilarRelation{graphReverseDirection(link.Direction), link.Edge.Type}
				_, same := base.relations[peer][rel]
				reached[link.Peer] = reached[link.Peer] || same
			}
			for candidate, same := range reached {
				candidates[candidate] = struct{}{}
				// Il conteggio dei contesti condivisi serve per intero, l'elenco
				// solo come campione da mostrare.
				sharedCounts[candidate]++
				if same {
					sharedWeights[candidate] += weight
				} else {
					sharedWeights[candidate] += weight * graphSimilarOtherRelation
				}
				if len(shared[candidate]) < graphSimilarSharedSample {
					shared[candidate] = append(shared[candidate], peer)
				}
			}
		}
	}

	baseTokens := graphRecallTokenSet(nodeID)
	lexicalScores := make(map[string]float64)
	if useLexical {
		weighted, documents, err := db.graphTermMetadataReady()
		if err != nil {
			return nil, false, err
		}
		baseWeights := make(map[string]float64, len(baseTokens))
		for _, token := range graphRecallTokens(nodeID) {
			weight := 1.0
			if weighted {
				frequency, err := db.graphTermDocumentFrequency(token)
				if err != nil {
					return nil, false, err
				}
				weight = graphTermIDF(documents, frequency)
			}
			baseWeights[token] = weight
			ids, err := db.graphTermCandidates(token, graphTermCandidateLimit)
			if err != nil {
				return nil, false, err
			}
			for _, id := range ids {
				if id == nodeID {
					continue
				}
				candidates[id] = struct{}{}
			}
		}
		for candidate := range candidates {
			lexicalScores[candidate] = graphTermWeightedTokenScore(baseWeights, graphRecallTokenSet(candidate))
		}
	}

	ranked := make([]string, 0, len(candidates))
	for candidate := range candidates {
		ranked = append(ranked, candidate)
	}
	// L'ordine di idratazione conta: il budget può finire prima dei candidati, e
	// deve finire sui peggiori.
	sort.Slice(ranked, func(i, j int) bool {
		leftShared, rightShared := sharedWeights[ranked[i]], sharedWeights[ranked[j]]
		if leftShared != rightShared {
			return leftShared > rightShared
		}
		if lexicalScores[ranked[i]] != lexicalScores[ranked[j]] {
			return lexicalScores[ranked[i]] > lexicalScores[ranked[j]]
		}
		return ranked[i] < ranked[j]
	})
	if hydrationCap := opts.Limit * graphSimilarCandidateFactor; len(ranked) > hydrationCap {
		ranked = ranked[:hydrationCap]
		truncated = true
	}

	out := make([]graphSimilarMatch, 0, len(ranked))
	for _, candidate := range ranked {
		context := 0.0
		var links []graphRecallLink
		if base != nil && len(base.peers) > 0 {
			if budget <= 0 {
				truncated = true
			} else {
				candidateLinks, err := db.graphRecallLinks(candidate, opts)
				if err != nil {
					return nil, false, err
				}
				budget -= len(candidateLinks) + 1
				context = base.similarity(candidateLinks)
				links = candidateLinks
			}
		}
		lexical := lexicalScores[candidate]
		score := graphRecallNoisyOr([]float64{context, lexical})
		if score < opts.Precision || score <= 0 {
			continue
		}
		sharedPeers := append([]string{}, shared[candidate]...)
		sort.Strings(sharedPeers)
		out = append(out, graphSimilarMatch{
			ID:          candidate,
			Score:       graphRoundConfidence(score),
			Context:     graphRoundConfidence(context),
			Lexical:     graphRoundConfidence(lexical),
			SharedCount: sharedCounts[candidate],
			Shared:      sharedPeers,
			links:       links,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, truncated, nil
}

func (db *Database) handleGraphTermIndex(args string) (string, error) {
	params := parseKeyValueArgs(args)
	action := strings.ToLower(strings.TrimSpace(params["action"]))
	if action == "" {
		action = "stats"
	}
	switch action {
	case "stats", "status":
		db.graphTermMu.Lock()
		defer db.graphTermMu.Unlock()
		summary, err := db.PairSummaryWithOptions([]byte(graphTermIndexPrefix), 0, 0, true)
		if err != nil {
			return "", err
		}
		metadata, err := db.PairSummaryWithOptions([]byte(graphTermMetadataPrefix), 0, 0, true)
		if err != nil {
			return "", err
		}
		counts, err := db.PairSummaryWithOptions([]byte(graphTermCountPrefix), 0, 0, true)
		if err != nil {
			return "", err
		}
		grams, err := db.PairSummaryWithOptions([]byte(graphTermGramPrefix), 0, 0, true)
		if err != nil {
			return "", err
		}
		ready, _, err := db.graphTermMetadataStateLocked()
		if err != nil {
			return "", err
		}
		nodes, err := db.graphTermReadCounterLocked([]byte(graphTermNodeCountKey))
		if err != nil {
			return "", err
		}
		entries := summary.TerminalCount - metadata.TerminalCount
		if entries < 0 {
			entries = 0
		}
		return fmt.Sprintf(
			"SUCCESS,command=GRAPH_TERM_INDEX,action=stats,enabled=%d,entries=%d,weighted=%d,nodes=%d,tokens=%d,trigrams=%d",
			boolToInt(graphTermIndexEnabled()),
			entries,
			boolToInt(ready),
			nodes,
			counts.TerminalCount,
			grams.TerminalCount,
		), nil
	case "rebuild", "reindex":
		limit := graphTermRebuildDefaultLimit
		if raw := strings.TrimSpace(params["limit"]); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 {
				return "ERROR,invalid_limit", nil
			}
			limit = parsed
		}
		cursor, err := graphParseCursorToken(params["cursor"])
		if err != nil {
			return fmt.Sprintf("ERROR,invalid_cursor:%v", err), nil
		}
		nodes, terms, nextCursor, err := db.graphRebuildTermIndex(limit, cursor)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"SUCCESS,command=GRAPH_TERM_INDEX,action=rebuild,nodes=%d,terms=%d,next_cursor=%s",
			nodes,
			terms,
			graphCursorToken(nextCursor),
		), nil
	case "drop", "clear":
		db.graphTermMu.Lock()
		defer db.graphTermMu.Unlock()
		metadata, err := db.PairSummaryWithOptions([]byte(graphTermMetadataPrefix), 0, 0, true)
		if err != nil {
			return "", err
		}
		removed, err := db.PairPurge([]byte(graphTermIndexPrefix), 0)
		if err != nil {
			return "", err
		}
		visibleRemoved := int64(removed) - metadata.TerminalCount
		if visibleRemoved < 0 {
			visibleRemoved = 0
		}
		return fmt.Sprintf("SUCCESS,command=GRAPH_TERM_INDEX,action=drop,removed=%d", visibleRemoved), nil
	default:
		return "ERROR,unknown_action", nil
	}
}
