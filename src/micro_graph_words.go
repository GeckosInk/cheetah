// micro_graph_words.go
//
// GRAPH_WORDS: insegnare al grafo quali parole vogliono dire la stessa cosa, e
// guardare che cosa ha imparato (graph_words.go).
//
//	GRAPH_WORDS learn concept=<id> words=<a,b,…> [weight=<n>] [mode=set|add]
//	GRAPH_WORDS learn items=<base64 JSON> [mode=set|add] [continue_on_error=0|1]
//	GRAPH_WORDS get   word=<w> [limit=<n>] | concept=<id>
//	GRAPH_WORDS compare text=<t> with=<base64 JSON ["…",…]>
//	GRAPH_WORDS stats
//
// Una voce di items= è {"concept":"02084071-n","words":["dog",{"word":"cane",
// "weight":2}]}, oppure descrive una parola sola: {"word":"the",
// "importance":0.15,"other":3}, dove other è il peso dei sensi non insegnati. Come per ogni altra famiglia si dimentica con DEL:
// `DEL graph_words word=<w> | concept=<id> | all=1`.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

type graphWordLesson struct {
	Concept string            `json:"concept"`
	Words   []json.RawMessage `json:"words"`

	Word       string   `json:"word"`
	Other      *float64 `json:"other"`
	Importance *float64 `json:"importance"`
}

type graphWordView struct {
	Word     string  `json:"word"`
	Strength float64 `json:"strength"`
	// Indexed dice se almeno un nodo contiene la parola: solo allora la
	// somiglianza può portare una recall da qualche parte.
	Indexed bool `json:"indexed"`
}

func microGraphWords(db *Database, args microArgs) (microResponse, error) {
	switch args.Target {
	case "learn", "teach":
		return db.microGraphWordsLearn(args)
	case "get", "read":
		return db.microGraphWordsGet(args)
	case "compare", "similarity":
		return db.microGraphWordsCompare(args)
	case "stats", "status", "info":
		return db.microGraphWordsStats()
	case "":
		return microFail("graph_words_requires_target"), nil
	default:
		return microFail("unknown_graph_words_target"), nil
	}
}

// graphWordsFailure distingue la lezione sbagliata, che è una risposta, dal
// guasto del motore, che è un errore.
func graphWordsFailure(err error) (string, bool) {
	for _, known := range []error{
		errGraphWordInvalid, errGraphWordConcept, errGraphWordWeight,
		errGraphWordNoWords, errGraphWordRowFull, errGraphWordConceptMax,
		errGraphWordImportance, errGraphWordText,
	} {
		if errors.Is(err, known) {
			return err.Error(), true
		}
	}
	return "", false
}

func graphWordParseEntry(raw json.RawMessage, weight float64) (graphWordWeight, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var word string
		if err := json.Unmarshal(trimmed, &word); err != nil {
			return graphWordWeight{}, errGraphWordInvalid
		}
		return graphWordWeight{Name: word, Weight: weight}, nil
	}
	entry := struct {
		Word   string   `json:"word"`
		Weight *float64 `json:"weight"`
	}{}
	if err := json.Unmarshal(trimmed, &entry); err != nil {
		return graphWordWeight{}, errGraphWordInvalid
	}
	if entry.Weight != nil {
		weight = *entry.Weight
	}
	return graphWordWeight{Name: entry.Word, Weight: weight}, nil
}

func (db *Database) microGraphWordsLearn(args microArgs) (microResponse, error) {
	add := false
	switch strings.ToLower(args.get("mode")) {
	case "", "set":
	case "add":
		add = true
	default:
		return microFail("invalid_mode"), nil
	}
	weight := 1.0
	if raw := args.get("weight"); raw != "" {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(parsed) || parsed <= 0 {
			return microFail("invalid_weight"), nil
		}
		weight = parsed
	}

	raw := args.get("items", "json")
	if raw == "" {
		return db.microGraphWordsLearnOne(args, weight, add)
	}
	data, err := graphDecodeMaybeBase64JSON(raw)
	if err != nil {
		return microFail("invalid_items"), nil
	}
	var lessons []graphWordLesson
	if err := json.Unmarshal(data, &lessons); err != nil {
		return microFail("invalid_items"), nil
	}
	if len(lessons) == 0 || len(lessons) > graphWordsMaxItems {
		return microFailf("graph_words_items_1_to_%d", graphWordsMaxItems), nil
	}
	continueOnError := args.flag("continue_on_error", false)
	applied, words := 0, 0
	var failures []graphBatchError
	for index, lesson := range lessons {
		learned, err := db.graphWordsLearnLesson(lesson, weight, add)
		if err == nil {
			applied++
			words += learned
			continue
		}
		reason, known := graphWordsFailure(err)
		if !known {
			return microSilent(), err
		}
		if !continueOnError {
			return microFailf("graph_words_learn_failed:%s,index=%d,applied=%d", reason, index, applied), nil
		}
		failures = append(failures, graphBatchError{Index: index, Error: reason})
	}
	fields := []microField{
		mfi("requested", len(lessons)),
		mfi("applied", applied),
		mfi("words", words),
		mfi("failed", len(failures)),
	}
	if len(failures) > 0 {
		payload, err := recordPayloadField(failures)
		if err != nil {
			return microSilent(), err
		}
		fields = append(fields, payload)
	}
	return microOK(fields...), nil
}

func (db *Database) graphWordsLearnLesson(lesson graphWordLesson, weight float64, add bool) (int, error) {
	if lesson.Concept == "" && lesson.Word != "" && len(lesson.Words) == 0 {
		if lesson.Other == nil && lesson.Importance == nil {
			return 0, errGraphWordWeight
		}
		return 1, db.graphWordsDescribe(lesson.Word, lesson.Other, lesson.Importance)
	}
	words := make([]graphWordWeight, 0, len(lesson.Words))
	for _, raw := range lesson.Words {
		entry, err := graphWordParseEntry(raw, weight)
		if err != nil {
			return 0, err
		}
		words = append(words, entry)
	}
	return db.graphWordsLearn(lesson.Concept, words, add)
}

func (db *Database) microGraphWordsLearnOne(args microArgs, weight float64, add bool) (microResponse, error) {
	concept := args.get("concept", "id")
	if concept == "" || args.get("words") == "" {
		return microFail("graph_words_learn_requires_concept_and_words"), nil
	}
	// Stesso dialetto di seeds=: una locuzione viaggia come base64:<a,b c,…>.
	raw := args.get("words")
	if encoded, ok := strings.CutPrefix(raw, "base64:"); ok {
		decoded, err := graphDecodeMaybeBase64JSON(encoded)
		if err != nil {
			return microFail("invalid_words"), nil
		}
		raw = string(decoded)
	}
	var words []graphWordWeight
	for _, part := range strings.Split(raw, ",") {
		if strings.TrimSpace(part) != "" {
			words = append(words, graphWordWeight{Name: part, Weight: weight})
		}
	}
	learned, err := db.graphWordsLearn(concept, words, add)
	if err != nil {
		if reason, known := graphWordsFailure(err); known {
			return microFail(reason), nil
		}
		return microSilent(), err
	}
	return microOK(mfi("requested", 1), mfi("applied", 1), mfi("words", learned), mfi("failed", 0)), nil
}

func graphWordRowView(name string, row []graphWordWeight) []map[string]any {
	out := make([]map[string]any, 0, len(row))
	for i := range row {
		if row[i].Name != graphWordsOther {
			out = append(out, map[string]any{name: row[i].Name, "weight": math.Round(row[i].Weight*1e6) / 1e6})
		}
	}
	return out
}

// microGraphWordsCompare: quanto un testo dice le stesse cose di altri.
func (db *Database) microGraphWordsCompare(args microArgs) (microResponse, error) {
	text, err := microParseBytes(args.get("text"))
	if err != nil {
		return microRawResponse(err.Error()), nil
	}
	data, err := graphDecodeMaybeBase64JSON(args.get("with", "items"))
	if err != nil {
		return microFail("invalid_with"), nil
	}
	var others []string
	if err := json.Unmarshal(data, &others); err != nil {
		return microFail("invalid_with"), nil
	}
	if len(others) == 0 || len(others) > graphWordsMaxTexts {
		return microFailf("graph_words_texts_1_to_%d", graphWordsMaxTexts), nil
	}
	compared, err := db.graphWordsCompare(string(text), others)
	if err != nil {
		if reason, known := graphWordsFailure(err); known {
			return microFail(reason), nil
		}
		return microSilent(), err
	}
	payload, err := recordPayloadField(compared)
	if err != nil {
		return microSilent(), err
	}
	return microOK(mfi("count", len(compared)), payload), nil
}

func (db *Database) microGraphWordsGet(args microArgs) (microResponse, error) {
	if concept := args.get("concept", "id"); concept != "" {
		id, err := graphWordConceptID(concept)
		if err != nil {
			return microFail(err.Error()), nil
		}
		members, err := db.graphWordRow(graphWordConceptKey(id))
		if err != nil {
			return microSilent(), err
		}
		if len(members) == 0 {
			return microFail("not_found"), nil
		}
		payload, err := recordPayloadField(map[string]any{"concept": id, "words": graphWordRowView("word", members)})
		if err != nil {
			return microSilent(), err
		}
		return microOK(mfi("words", len(members)), payload), nil
	}

	rawWord, err := microParseBytes(args.get("word"))
	if err != nil {
		return microRawResponse(err.Error()), nil
	}
	word, err := graphWordNormalize(string(rawWord))
	if err != nil {
		return microFail("graph_words_get_requires_word_or_concept"), nil
	}
	limit := graphWordsMaxAssociates
	if raw := args.get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return microFail("invalid_limit"), nil
		}
		limit = min(parsed, graphWordsMaxPeers)
	}
	concepts, err := db.graphWordRow(graphWordKey(word))
	if err != nil {
		return microSilent(), err
	}
	if len(concepts) == 0 {
		return microFail("not_found"), nil
	}
	associates, _, err := db.graphWordAssociates(word, limit, nil)
	if err != nil {
		return microSilent(), err
	}
	views := make([]graphWordView, 0, len(associates))
	for _, associate := range associates {
		nodes, err := db.graphWordNodes(associate.Word)
		if err != nil {
			return microSilent(), err
		}
		views = append(views, graphWordView{
			Word:     associate.Word,
			Strength: graphRoundConfidence(associate.Strength),
			Indexed:  len(nodes) > 0,
		})
	}
	payload, err := recordPayloadField(map[string]any{
		"word": word, "concepts": graphWordRowView("concept", concepts), "associates": views,
	})
	if err != nil {
		return microSilent(), err
	}
	return microOK(mfi("concepts", len(concepts)), mfi("associates", len(views)), payload), nil
}

func (db *Database) microGraphWordsStats() (microResponse, error) {
	words, err := db.PairSummaryWithOptions([]byte(graphWordsWordPrefix), 0, 0, true)
	if err != nil {
		return microSilent(), err
	}
	concepts, err := db.PairSummaryWithOptions([]byte(graphWordsConceptPrefix), 0, 0, true)
	if err != nil {
		return microSilent(), err
	}
	return microOK(
		mf("concepts", fmt.Sprint(concepts.TerminalCount)),
		mf("words", fmt.Sprint(words.TerminalCount)),
	), nil
}

func (db *Database) microDelGraphWords(args microArgs) (microResponse, error) {
	if args.flag("all", false) {
		removed, err := db.graphWordsForgetAll()
		if err != nil {
			return microSilent(), err
		}
		return microOK(mfi("deleted", removed)), nil
	}
	var deleted bool
	var err error
	if concept := args.get("concept", "id"); concept != "" {
		deleted, err = db.graphWordsForgetConcept(concept)
	} else if args.get("word") != "" {
		word, parseErr := microParseBytes(args.get("word"))
		if parseErr != nil {
			return microRawResponse(parseErr.Error()), nil
		}
		deleted, err = db.graphWordsForgetWord(string(word))
	} else {
		return microFail("del_graph_words_requires_word_concept_or_all"), nil
	}
	if err != nil {
		if reason, known := graphWordsFailure(err); known {
			return microFail(reason), nil
		}
		return microSilent(), err
	}
	if !deleted {
		return microFail("not_found"), nil
	}
	return microOK(mfi("deleted", 1)), nil
}
