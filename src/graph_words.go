// graph_words.go
//
// Le parole imparate: "cane", "dog" e "perro" sono tre grafie dello stesso
// concetto, e chi cerca con una deve ritrovare i nodi indicizzati sotto le
// altre. L'indice lessicale (graph_term_index.go) sa solo confrontare lettere, e
// gli archi `synonym` legano due nodi, non due parole: qui si impara il legame
// che manca, parola ↔ concetto, e GRAPH_RECALL lo attraversa mentre risolve i
// semi.
//
//	\x09gw:w/<parola>   → i concetti che la parola può voler dire, con un peso
//	\x09gw:c/<concetto> → le parole che lo dicono, in qualunque lingua
//	\x09gw:i/<parola>   → quanto conta in una frase, se non quanto le altre
//	\x09gw:f/<ridotta>/<parola> → le grafie accentate di una parola, per chi la
//	                      cerca senza accenti (textFold)
//
// Quanto due parole si somigliano viene dal coseno dei loro vettori di concetti:
// 1 quando vogliono dire esattamente le stesse cose, poco quando una parola molto
// ambigua ne condivide una sola. L'ambiguità si paga quindi da sé, senza sapere
// di che lingua si tratta. La forza è la radice del coseno: una sola accezione in
// comune fra due parole ambigue resta un indizio debole, non un indizio perso
// sotto il rumore di chi ordina i risultati.
//
// A differenza dell'indice lessicale questo stato NON è derivato: è stato
// insegnato, e un rebuild non può ricostruirlo. Per questo ha un namespace suo,
// che `GRAPH_TERM_INDEX action=drop` non tocca.
//
// Le stesse parole misurano quanto due testi dicono la stessa cosa
// (graphWordsCompare): ogni parola cerca nell'altro testo se stessa o la sua
// migliore sostituta, e quelle grammaticali contano poco.
package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
)

const (
	graphWordsPrefix           = "\x09gw:"
	graphWordsWordPrefix       = graphWordsPrefix + "w/"
	graphWordsConceptPrefix    = graphWordsPrefix + "c/"
	graphWordsImportancePrefix = graphWordsPrefix + "i/"
	graphWordsFoldPrefix       = graphWordsPrefix + "f/"

	graphWordsRowVersion = 1
	// Una locuzione ("guinea pig") è un termine solo fino a quattro parole.
	graphWordsMaxTokens    = 4
	graphWordsMaxWordBytes = 128
	graphWordsMaxConceptID = 256
	// Tetti delle righe: una parola con più sensi, o un concetto con più
	// parole, viene rifiutata invece di perdere in silenzio le più deboli.
	graphWordsMaxRow = 256
	// Quante parole diverse può valutare la risoluzione di una parola sola.
	graphWordsMaxPeers = 512
	// Quante, fra quelle presenti nell'indice, diventano davvero semi.
	graphWordsMaxAssociates = 16
	// Sotto questo coseno due parole si toccano solo per un senso raro.
	graphWordsMinCosine = 0.05
	graphWordsMaxItems  = 4096
	// Una parola che il grafo dice già di suo ha meno bisogno delle sostitute: la
	// loro forza vale alla quarta. Una traduzione vera porta ancora ai nodi scritti
	// in un'altra lingua, un sinonimo vago non trascina più ogni testo lungo.
	graphWordsSaidPower = 4
	// Confronto fra testi: quanti in una volta, e quanto lunghi.
	graphWordsMaxTexts      = 256
	graphWordsMaxTextTokens = 512
	// La voce senza nome di una riga di parola: il peso dei sensi che ha ma che
	// non sono stati insegnati. Conta nella norma e non porta da nessuna parte.
	graphWordsOther = ""
)

var (
	errGraphWordInvalid    = errors.New("invalid_word")
	errGraphWordConcept    = errors.New("invalid_concept")
	errGraphWordWeight     = errors.New("invalid_weight")
	errGraphWordNoWords    = errors.New("concept_requires_words")
	errGraphWordRowFull    = errors.New("word_has_too_many_concepts")
	errGraphWordConceptMax = errors.New("concept_has_too_many_words")
	errGraphWordImportance = errors.New("invalid_importance")
	errGraphWordText       = errors.New("text_requires_1_to_512_words")
	errGraphWordRowCorrupt = errors.New("graph_words_row_corrupt")
)

// graphWordWeight è una voce di riga: un concetto con il peso che ha per la
// parola, oppure una parola con il peso che ha nel concetto.
type graphWordWeight struct {
	Name   string
	Weight float64
}

// graphWordAssociate è una parola che ne può sostituire un'altra.
type graphWordAssociate struct {
	Word     string
	Strength float64
}

// graphWordNormalize riduce una parola o locuzione alla forma che l'indice
// lessicale conosce: minuscole, solo lettere e cifre, uno spazio fra i pezzi.
func graphWordNormalize(raw string) (string, error) {
	fields := textWords(raw)
	if len(fields) == 0 || len(fields) > graphWordsMaxTokens {
		return "", errGraphWordInvalid
	}
	word := strings.Join(fields, " ")
	if len(word) > graphWordsMaxWordBytes {
		return "", errGraphWordInvalid
	}
	return word, nil
}

func graphWordConceptID(raw string) (string, error) {
	id := graphNormalizeID(raw)
	if id == "" || len(id) > graphWordsMaxConceptID {
		return "", errGraphWordConcept
	}
	return id, nil
}

func graphWordKey(word string) []byte {
	return []byte(graphWordsWordPrefix + graphEncodeSegment(word))
}

func graphWordFoldScanPrefix(folded string) []byte {
	return []byte(graphWordsFoldPrefix + graphEncodeSegment(folded) + "/")
}

// graphWordSyncSpellingLocked tiene la riga che porta dalla parola senza accenti
// a questa, finché della parola si sa qualcosa. Le parole imparate prima che
// queste righe esistessero la ottengono ripetendo la lezione.
func (db *Database) graphWordSyncSpellingLocked(word string) error {
	folded := textFold(word)
	if folded == word {
		return nil
	}
	key := append(graphWordFoldScanPrefix(folded), graphEncodeSegment(word)...)
	for _, row := range [][]byte{graphWordKey(word), graphWordImportanceKey(word)} {
		if _, found, err := db.getPairPayload(row); err != nil {
			return err
		} else if found {
			return db.graphEnsurePairPayload(key, []byte(word))
		}
	}
	_, err := db.graphDeletePairAndPayload(key)
	return err
}

// graphWordConcepts dice i concetti di una parola. Se con quella grafia non è mai
// stata insegnata valgono le altre, insieme: "pesca" chiede sia "pèsca" sia
// "pésca", ed è giusto che ne erediti l'ambiguità.
func (db *Database) graphWordConcepts(word string) ([]graphWordWeight, error) {
	row, err := db.graphWordRow(graphWordKey(word))
	if err != nil || len(row) > 0 {
		return row, err
	}
	spellings, err := db.graphSpellingsUnder(graphWordFoldScanPrefix(textFold(word)), word)
	if err != nil {
		return nil, err
	}
	for _, spelling := range spellings {
		spelled, err := db.graphWordRow(graphWordKey(spelling))
		if err != nil {
			return nil, err
		}
		for _, entry := range spelled {
			row, _ = graphWordRowSet(row, entry.Name, entry.Weight, true)
		}
	}
	sort.SliceStable(row, func(i, j int) bool { return row[i].Weight > row[j].Weight })
	return row, nil
}

func graphWordConceptKey(concept string) []byte {
	return []byte(graphWordsConceptPrefix + graphEncodeSegment(concept))
}

// --- codec -------------------------------------------------------------------

func encodeGraphWordRow(row []graphWordWeight) []byte {
	size := 1 + binary.MaxVarintLen64
	for i := range row {
		size += len(row[i].Name) + binary.MaxVarintLen64 + 4
	}
	out := make([]byte, 0, size)
	out = append(out, graphWordsRowVersion)
	out = binary.AppendUvarint(out, uint64(len(row)))
	for i := range row {
		out = binary.AppendUvarint(out, uint64(len(row[i].Name)))
		out = append(out, row[i].Name...)
		out = binary.LittleEndian.AppendUint32(out, math.Float32bits(float32(row[i].Weight)))
	}
	return out
}

func decodeGraphWordRow(raw []byte) ([]graphWordWeight, error) {
	if len(raw) < 2 || raw[0] != graphWordsRowVersion {
		return nil, errGraphWordRowCorrupt
	}
	rest := raw[1:]
	count, n := binary.Uvarint(rest)
	if n <= 0 || count > graphWordsMaxRow {
		return nil, errGraphWordRowCorrupt
	}
	rest = rest[n:]
	row := make([]graphWordWeight, 0, count)
	for i := uint64(0); i < count; i++ {
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) || uint64(len(rest)-n)-length < 4 {
			return nil, errGraphWordRowCorrupt
		}
		rest = rest[n:]
		weight := math.Float32frombits(binary.LittleEndian.Uint32(rest[length:]))
		row = append(row, graphWordWeight{Name: string(rest[:length]), Weight: float64(weight)})
		rest = rest[length+4:]
	}
	if len(rest) != 0 {
		return nil, errGraphWordRowCorrupt
	}
	return row, nil
}

func (db *Database) graphWordRow(key []byte) ([]graphWordWeight, error) {
	payload, found, err := db.getPairPayload(key)
	if err != nil || !found {
		return nil, err
	}
	return decodeGraphWordRow(payload)
}

// graphWordWriteRow passa dal punto unico delle scritture del grafo, così una
// convergenza memorizzata prima della lezione risulta vecchia. Una riga vuota si
// cancella, una uguale non si riscrive.
func (db *Database) graphWordWriteRow(key []byte, row []graphWordWeight) error {
	if len(row) == 0 {
		_, err := db.graphDeletePairAndPayload(key)
		return err
	}
	sort.Slice(row, func(i, j int) bool {
		if row[i].Weight != row[j].Weight {
			return row[i].Weight > row[j].Weight
		}
		return row[i].Name < row[j].Name
	})
	return db.graphEnsurePairPayload(key, encodeGraphWordRow(row))
}

func graphWordRowSet(row []graphWordWeight, name string, weight float64, add bool) ([]graphWordWeight, float64) {
	for i := range row {
		if row[i].Name == name {
			if add {
				weight += row[i].Weight
			}
			row[i].Weight = weight
			return row, weight
		}
	}
	return append(row, graphWordWeight{Name: name, Weight: weight}), weight
}

func graphWordRowDrop(row []graphWordWeight, name string) ([]graphWordWeight, bool) {
	for i := range row {
		if row[i].Name == name {
			return append(row[:i], row[i+1:]...), true
		}
	}
	return row, false
}

// --- lezioni -----------------------------------------------------------------

// graphWordsLearn insegna che le parole date dicono tutte `concept`. Le parole
// già note al concetto e assenti dalla lezione restano: si impara per aggiunta.
// Con add=false ripetere la lezione non cambia niente; con add=true ogni
// ripetizione è un'osservazione in più e il peso cresce.
func (db *Database) graphWordsLearn(rawConcept string, words []graphWordWeight, add bool) (int, error) {
	concept, err := graphWordConceptID(rawConcept)
	if err != nil {
		return 0, err
	}
	lesson := make([]graphWordWeight, 0, len(words))
	for _, entry := range words {
		word, err := graphWordNormalize(entry.Name)
		if err != nil {
			return 0, err
		}
		if math.IsNaN(entry.Weight) || entry.Weight <= 0 || entry.Weight > math.MaxFloat32 {
			return 0, errGraphWordWeight
		}
		// Due grafie che si normalizzano uguali sono la stessa parola: vale la
		// più pesante, non la somma.
		duplicate := false
		for i := range lesson {
			if lesson[i].Name == word {
				lesson[i].Weight = max(lesson[i].Weight, entry.Weight)
				duplicate = true
			}
		}
		if !duplicate {
			lesson = append(lesson, graphWordWeight{Name: word, Weight: entry.Weight})
		}
	}
	if len(lesson) == 0 {
		return 0, errGraphWordNoWords
	}

	db.graphWordsMu.Lock()
	defer db.graphWordsMu.Unlock()
	members, err := db.graphWordRow(graphWordConceptKey(concept))
	if err != nil {
		return 0, err
	}
	// Prima si controllano tutti i tetti, poi si scrive: una lezione rifiutata
	// non lascia metà delle parole.
	rows := make([][]graphWordWeight, len(lesson))
	for i, entry := range lesson {
		row, err := db.graphWordRow(graphWordKey(entry.Name))
		if err != nil {
			return 0, err
		}
		var weight float64
		rows[i], weight = graphWordRowSet(row, concept, entry.Weight, add)
		if len(rows[i]) > graphWordsMaxRow {
			return 0, fmt.Errorf("%w:%s", errGraphWordRowFull, strings.ReplaceAll(entry.Name, " ", "_"))
		}
		members, _ = graphWordRowSet(members, entry.Name, weight, false)
	}
	if len(members) > graphWordsMaxRow {
		return 0, errGraphWordConceptMax
	}
	// La riga del concetto va per ultima: è quella che fa scoprire i legami, e
	// un'interruzione prima lascia una lezione non ancora imparata, non storta.
	for i, entry := range lesson {
		if err := db.graphWordWriteRow(graphWordKey(entry.Name), rows[i]); err != nil {
			return 0, err
		}
		if err := db.graphWordSyncSpellingLocked(entry.Name); err != nil {
			return 0, err
		}
	}
	return len(lesson), db.graphWordWriteRow(graphWordConceptKey(concept), members)
}

func (db *Database) graphWordsForgetConcept(rawConcept string) (bool, error) {
	concept, err := graphWordConceptID(rawConcept)
	if err != nil {
		return false, err
	}
	db.graphWordsMu.Lock()
	defer db.graphWordsMu.Unlock()
	members, err := db.graphWordRow(graphWordConceptKey(concept))
	if err != nil || len(members) == 0 {
		return false, err
	}
	for _, member := range members {
		if err := db.graphWordUnlinkLocked(graphWordKey(member.Name), concept); err != nil {
			return false, err
		}
		if err := db.graphWordSyncSpellingLocked(member.Name); err != nil {
			return false, err
		}
	}
	return true, db.graphWordWriteRow(graphWordConceptKey(concept), nil)
}

func (db *Database) graphWordsForgetWord(rawWord string) (bool, error) {
	word, err := graphWordNormalize(rawWord)
	if err != nil {
		return false, err
	}
	db.graphWordsMu.Lock()
	defer db.graphWordsMu.Unlock()
	weighted, err := db.graphDeletePairAndPayload(graphWordImportanceKey(word))
	if err != nil {
		return false, err
	}
	concepts, err := db.graphWordRow(graphWordKey(word))
	if err != nil {
		return weighted, err
	}
	if len(concepts) == 0 {
		return weighted, db.graphWordSyncSpellingLocked(word)
	}
	for _, concept := range concepts {
		if concept.Name == graphWordsOther {
			continue
		}
		if err := db.graphWordUnlinkLocked(graphWordConceptKey(concept.Name), word); err != nil {
			return false, err
		}
	}
	if err := db.graphWordWriteRow(graphWordKey(word), nil); err != nil {
		return false, err
	}
	return true, db.graphWordSyncSpellingLocked(word)
}

// graphWordsDescribe insegna ciò che riguarda una parola sola: quanto pesano i
// sensi che ha e che nessun concetto insegnato copre, e quanto conta in una
// frase. Zero sensi, o importanza uno, tornano al caso ordinario.
func (db *Database) graphWordsDescribe(rawWord string, other, importance *float64) error {
	word, err := graphWordNormalize(rawWord)
	if err != nil {
		return err
	}
	if other != nil && (math.IsNaN(*other) || *other < 0 || *other > math.MaxFloat32) {
		return errGraphWordWeight
	}
	if importance != nil && !(*importance >= 0 && *importance <= 1) {
		return errGraphWordImportance
	}
	db.graphWordsMu.Lock()
	defer db.graphWordsMu.Unlock()
	if other != nil {
		row, err := db.graphWordRow(graphWordKey(word))
		if err != nil {
			return err
		}
		if *other == 0 {
			row, _ = graphWordRowDrop(row, graphWordsOther)
		} else {
			row, _ = graphWordRowSet(row, graphWordsOther, *other, false)
		}
		if len(row) > graphWordsMaxRow {
			return fmt.Errorf("%w:%s", errGraphWordRowFull, strings.ReplaceAll(word, " ", "_"))
		}
		if err := db.graphWordWriteRow(graphWordKey(word), row); err != nil {
			return err
		}
	}
	if importance != nil {
		key := graphWordImportanceKey(word)
		if *importance == 1 {
			_, err = db.graphDeletePairAndPayload(key)
		} else {
			err = db.graphEnsurePairPayload(key,
				binary.LittleEndian.AppendUint32([]byte{graphWordsRowVersion}, math.Float32bits(float32(*importance))))
		}
		if err != nil {
			return err
		}
	}
	return db.graphWordSyncSpellingLocked(word)
}

func graphWordImportanceKey(word string) []byte {
	return []byte(graphWordsImportancePrefix + graphEncodeSegment(word))
}

func (db *Database) graphWordImportance(word string) (float64, error) {
	raw, found, err := db.getPairPayload(graphWordImportanceKey(word))
	if err == nil && !found {
		// "perche" conta poco quanto "perché".
		var spellings []string
		spellings, err = db.graphSpellingsUnder(graphWordFoldScanPrefix(textFold(word)), word)
		for i := 0; err == nil && !found && i < len(spellings); i++ {
			raw, found, err = db.getPairPayload(graphWordImportanceKey(spellings[i]))
		}
	}
	if err != nil || !found {
		return 1, err
	}
	if len(raw) != 5 || raw[0] != graphWordsRowVersion {
		return 0, errGraphWordRowCorrupt
	}
	return float64(math.Float32frombits(binary.LittleEndian.Uint32(raw[1:]))), nil
}

func (db *Database) graphWordUnlinkLocked(key []byte, name string) error {
	row, err := db.graphWordRow(key)
	if err != nil {
		return err
	}
	row, dropped := graphWordRowDrop(row, name)
	if !dropped {
		return nil
	}
	return db.graphWordWriteRow(key, row)
}

func (db *Database) graphWordsForgetAll() (int, error) {
	db.graphWordsMu.Lock()
	defer db.graphWordsMu.Unlock()
	concepts, err := db.PairSummaryWithOptions([]byte(graphWordsConceptPrefix), 0, 0, true)
	if err != nil {
		return 0, err
	}
	if _, err := db.PairPurge([]byte(graphWordsPrefix), 0); err != nil {
		return 0, err
	}
	// La purga non passa dalle scritture del grafo: l'epoca va avanzata a mano.
	db.graphCacheBumpEpoch()
	return int(concepts.TerminalCount), nil
}

// --- somiglianza -------------------------------------------------------------

func graphWordNorm(row []graphWordWeight) float64 {
	sum := 0.0
	for i := range row {
		sum += row[i].Weight * row[i].Weight
	}
	return math.Sqrt(sum)
}

// graphWordAssociates elenca le parole che possono stare al posto di `word`, la
// più simile per prima. `usable` scarta quelle che non servono a chi chiede
// (una parola che nessun nodo contiene non è un seme) prima di pagarne la riga.
func (db *Database) graphWordAssociates(
	word string,
	limit int,
	usable func(word string) (bool, error),
) (associates []graphWordAssociate, learned bool, err error) {
	concepts, err := db.graphWordConcepts(word)
	if err != nil || len(concepts) == 0 {
		return nil, false, err
	}
	norm := graphWordNorm(concepts)
	// Le righe sono ordinate per peso: se le parole da confrontare sono troppe,
	// a restare fuori sono i sensi più rari.
	dots := make(map[string]float64)
	for _, concept := range concepts {
		if len(dots) >= graphWordsMaxPeers {
			break
		}
		if concept.Name == graphWordsOther {
			continue
		}
		members, err := db.graphWordRow(graphWordConceptKey(concept.Name))
		if err != nil {
			return nil, true, err
		}
		for _, member := range members {
			if member.Name != word {
				dots[member.Name] += concept.Weight * member.Weight
			}
		}
	}
	for peer, dot := range dots {
		if usable != nil {
			ok, err := usable(peer)
			if err != nil {
				return nil, true, err
			}
			if !ok {
				continue
			}
		}
		row, err := db.graphWordRow(graphWordKey(peer))
		if err != nil {
			return nil, true, err
		}
		peerNorm := graphWordNorm(row)
		if peerNorm == 0 {
			continue
		}
		cosine := graphRecallClamp01(dot / (norm * peerNorm))
		if cosine < graphWordsMinCosine {
			continue
		}
		associates = append(associates, graphWordAssociate{Word: peer, Strength: math.Sqrt(cosine)})
	}
	sort.Slice(associates, func(i, j int) bool {
		if associates[i].Strength != associates[j].Strength {
			return associates[i].Strength > associates[j].Strength
		}
		return associates[i].Word < associates[j].Word
	})
	if limit > 0 && len(associates) > limit {
		associates = associates[:limit]
	}
	return associates, true, nil
}

// graphWordNodes elenca i nodi che contengono tutte le parole di una locuzione.
func (db *Database) graphWordNodes(word string) ([]string, error) {
	tokens := strings.Fields(word)
	var nodes []string
	for i, token := range tokens {
		ids, err := db.graphTermCandidatesAnySpelling(token, graphTermCandidateLimit)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			nodes = ids
		} else {
			present := make(map[string]struct{}, len(ids))
			for _, id := range ids {
				present[id] = struct{}{}
			}
			kept := nodes[:0]
			for _, id := range nodes {
				if _, ok := present[id]; ok {
					kept = append(kept, id)
				}
			}
			nodes = kept
		}
		if len(nodes) == 0 {
			return nil, nil
		}
	}
	return nodes, nil
}

// graphLearnedSubstitutes legge una sequenza di parole e dice, per ognuna, quali
// altre la possono sostituire. Una locuzione imparata vince sulle parole che la
// compongono: in "guinea pig" non si cerca il maiale.
func (db *Database) graphLearnedSubstitutes(tokens []string) (map[string][]graphWordAssociate, error) {
	indexed := make(map[string]bool)
	usable := func(word string) (bool, error) {
		for _, token := range strings.Fields(word) {
			known, seen := indexed[token]
			if !seen {
				ids, err := db.graphTermCandidatesAnySpelling(token, 1)
				if err != nil {
					return false, err
				}
				known = len(ids) != 0
				indexed[token] = known
			}
			if !known {
				return false, nil
			}
		}
		return true, nil
	}
	return db.graphWordSubstitutes(tokens, graphWordsMaxAssociates, usable, true)
}

func (db *Database) graphWordSubstitutes(
	tokens []string,
	limit int,
	usable func(word string) (bool, error),
	damp bool,
) (map[string][]graphWordAssociate, error) {
	var out map[string][]graphWordAssociate
	covered := make([]bool, len(tokens))
	for width := min(graphWordsMaxTokens, len(tokens)); width >= 1; width-- {
	next:
		for start := 0; start+width <= len(tokens); start++ {
			for i := start; i < start+width; i++ {
				if covered[i] {
					continue next
				}
			}
			phrase := strings.Join(tokens[start:start+width], " ")
			associates, learned, err := db.graphWordAssociates(phrase, limit, usable)
			if err != nil {
				return nil, err
			}
			if !learned {
				continue
			}
			if damp && len(associates) > 0 {
				said, err := usable(phrase)
				if err != nil {
					return nil, err
				}
				if said {
					for i := range associates {
						associates[i].Strength = math.Pow(associates[i].Strength, graphWordsSaidPower)
					}
				}
			}
			for i := start; i < start+width; i++ {
				covered[i] = true
				if len(associates) > 0 {
					if out == nil {
						out = make(map[string][]graphWordAssociate)
					}
					out[tokens[i]] = append(out[tokens[i]], associates...)
				}
			}
		}
	}
	return out, nil
}

// --- confronto fra testi -----------------------------------------------------

// graphWordsComparison dice quanto due testi si somigliano. Covers è la parte
// del testo di partenza che l'altro ridice, Covered il contrario: una domanda è
// coperta da un brano lungo che la contiene, non viceversa.
type graphWordsComparison struct {
	Index   int     `json:"index"`
	Score   float64 `json:"score"`
	Covers  float64 `json:"covers"`
	Covered float64 `json:"covered"`
}

// graphWordsText spezza un testo in parole distinte, nell'ordine in cui arrivano.
func graphWordsText(raw string) ([]string, error) {
	fields := textWords(raw)
	if len(fields) == 0 || len(fields) > graphWordsMaxTextTokens {
		return nil, errGraphWordText
	}
	return fields, nil
}

// graphWordsCompare confronta un testo con altri. Ogni parola vale la sua
// importanza per la forza della migliore corrispondente nell'altro testo: se
// stessa, o una parola o locuzione che vuol dire lo stesso. Il punteggio è la
// media delle due coperture. Non serve che le parole siano in un nodo: si
// confrontano testi, non il grafo.
func (db *Database) graphWordsCompare(text string, others []string) ([]graphWordsComparison, error) {
	source, err := graphWordsText(text)
	if err != nil {
		return nil, err
	}
	targets := make([][]string, len(others))
	sets := make([]map[string]bool, len(others))
	// Le stesse parole senza accenti: una sostituta, o la parola stessa, vale
	// anche se l'altro testo la scrive con un'altra grafia.
	folds := make([]map[string]bool, len(others))
	present := make(map[string]bool)
	for i, other := range others {
		if targets[i], err = graphWordsText(other); err != nil {
			return nil, fmt.Errorf("%w:index=%d", err, i)
		}
		sets[i] = make(map[string]bool, len(targets[i]))
		folds[i] = make(map[string]bool, len(targets[i]))
		for _, token := range targets[i] {
			folded := textFold(token)
			sets[i][token], folds[i][folded], present[folded] = true, true, true
		}
	}
	contains := func(folds map[string]bool, phrase string) bool {
		for _, token := range strings.Fields(phrase) {
			if !folds[textFold(token)] {
				return false
			}
		}
		return true
	}
	// Le sostitute si cercano una volta, fra le parole di tutti i testi.
	substitutes, err := db.graphWordSubstitutes(source, graphWordsMaxPeers, func(word string) (bool, error) {
		return contains(present, word), nil
	}, false)
	if err != nil {
		return nil, err
	}
	sourceSet := make(map[string]bool, len(source))
	sourceFolds := make(map[string]bool, len(source))
	for _, token := range source {
		sourceSet[token], sourceFolds[textFold(token)] = true, true
	}
	weights := make(map[string]float64)
	weigh := func(token string) (float64, error) {
		if weight, ok := weights[token]; ok {
			return weight, nil
		}
		weight, err := db.graphWordImportance(token)
		weights[token] = weight
		return weight, err
	}
	out := make([]graphWordsComparison, len(others))
	for i := range targets {
		answered := make(map[string]float64) // parola dell'altro testo, senza accenti → forza
		covers, total := 0.0, 0.0
		for _, token := range source {
			weight, err := weigh(token)
			if err != nil {
				return nil, err
			}
			best := 0.0
			for _, peer := range substitutes[token] {
				if contains(folds[i], peer.Word) {
					best = max(best, peer.Strength)
					for _, part := range strings.Fields(peer.Word) {
						folded := textFold(part)
						answered[folded] = max(answered[folded], peer.Strength)
					}
				}
			}
			if sets[i][token] {
				best = 1
			} else if folds[i][textFold(token)] {
				best = max(best, textSpellingWeight)
			}
			covers += weight * best
			total += weight
		}
		if total > 0 {
			covers /= total
		}
		covered, total := 0.0, 0.0
		for _, token := range targets[i] {
			weight, err := weigh(token)
			if err != nil {
				return nil, err
			}
			best := answered[textFold(token)]
			if sourceSet[token] {
				best = 1
			} else if sourceFolds[textFold(token)] {
				best = max(best, textSpellingWeight)
			}
			covered += weight * best
			total += weight
		}
		if total > 0 {
			covered /= total
		}
		out[i] = graphWordsComparison{
			Index:   i,
			Score:   graphRoundConfidence((covers + covered) / 2),
			Covers:  graphRoundConfidence(covers),
			Covered: graphRoundConfidence(covered),
		}
	}
	return out, nil
}
