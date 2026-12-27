package main

import (
	"encoding/base64"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
)

func learnWords(t *testing.T, db *Database, lessons string) string {
	t.Helper()
	return assertCommandPrefix(t, db,
		"GRAPH_WORDS learn items="+base64.StdEncoding.EncodeToString([]byte(lessons)), "SUCCESS")
}

type wordsReply struct {
	Word       string
	Concepts   []struct{ Concept string }
	Associates []graphWordView
	Words      []struct {
		Word   string
		Weight float64
	}
}

func getWords(t *testing.T, db *Database, selector string) wordsReply {
	t.Helper()
	var reply wordsReply
	decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_WORDS get "+selector, "SUCCESS"), &reply)
	return reply
}

func seedMatches(payload graphRecallPayload, term string) map[string]graphRecallSeedMatch {
	out := map[string]graphRecallSeedMatch{}
	for _, seed := range payload.Seeds {
		if seed.Term == term {
			for _, match := range seed.Matches {
				out[match.ID] = match
			}
		}
	}
	return out
}

func recallSeeds(t *testing.T, db *Database, seeds string, options string) graphRecallPayload {
	t.Helper()
	encoded := base64.StdEncoding.EncodeToString([]byte(seeds))
	return recallPayload(t, assertCommandPrefix(t, db,
		"GRAPH_RECALL seeds=base64:"+encoded+" hops=1 cache=off include_seeds=1 precision=0.01 "+options, "SUCCESS"))
}

func TestGraphWordsLeadToTheSameContextInAnyLanguage(t *testing.T) {
	db := newRecallTestDB(t)
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=river:elva to=length:210km type=has_length", "SUCCESS")

	if before := recallSeeds(t, db, "fiume", ""); len(before.Seeds) != 0 {
		t.Fatalf("an untaught word must not resolve: %+v", before.Seeds)
	}
	learnWords(t, db, `[{"concept":"river-n","words":["river","fiume","río"]}]`)

	direct := recallSeeds(t, db, "river", "")
	for _, word := range []string{"fiume", "río", "Fiume"} {
		payload := recallSeeds(t, db, word, "")
		match := seedMatches(payload, word)["river:elva"]
		if match.Match != "learned" || match.Word != "river" || match.Strength != 0 {
			t.Fatalf("%s: expected river:elva through the learned word, got %+v", word, payload.Seeds)
		}
		// Un solo senso condiviso da tutti: la traduzione vale quanto l'originale.
		if len(payload.Associations) != len(direct.Associations) {
			t.Fatalf("%s reaches %+v, river reaches %+v", word, payload.Associations, direct.Associations)
		}
		for i := range payload.Associations {
			if payload.Associations[i].ID != direct.Associations[i].ID ||
				math.Abs(payload.Associations[i].Score-direct.Associations[i].Score) > 1e-5 {
				t.Fatalf("%s reaches %+v, river reaches %+v", word, payload.Associations, direct.Associations)
			}
		}
	}
	if exact := seedMatches(direct, "river")["river:elva"]; exact.Match != "lexical" || exact.Word != "" {
		t.Fatalf("the word itself is still a lexical match: %+v", exact)
	}
	for _, off := range []string{"expand=exact", "expand=lexical,synonym"} {
		if payload := recallSeeds(t, db, "fiume", off); len(payload.Seeds) != 0 {
			t.Fatalf("%s must ignore learned words: %+v", off, payload.Seeds)
		}
	}
	if payload := recallSeeds(t, db, "fiume", "expand=learned"); len(payload.Seeds) != 1 {
		t.Fatalf("expand=learned must be enough: %+v", payload)
	}
}

func TestGraphWordsAmbiguityLowersTheAssociation(t *testing.T) {
	db := newRecallTestDB(t)
	learnWords(t, db, `[
		{"concept":"mass-n","words":["weight","peso"]},
		{"concept":"heaviness-n","words":["weight","peso"]},
		{"concept":"burden-n","words":["burden","peso"]},
		{"concept":"load-v","words":["burden"]},
		{"concept":"load-n","words":["burden"]},
		{"concept":"currency-n","words":["peso"]}]`)
	strength := map[string]float64{}
	for _, associate := range getWords(t, db, "word=peso").Associates {
		strength[associate.Word] = associate.Strength
		if associate.Indexed {
			t.Fatalf("no node holds %s yet", associate.Word)
		}
	}
	// peso ha quattro sensi: ne condivide 2 su 2 con weight, 1 su 3 con burden.
	if math.Abs(strength["weight"]-math.Sqrt(2/math.Sqrt(8))) > 1e-5 ||
		math.Abs(strength["burden"]-math.Sqrt(1/math.Sqrt(12))) > 1e-5 {
		t.Fatalf("unexpected strengths: %+v", strength)
	}

	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=fact:weight", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=fact:burden", "SUCCESS")
	payload := recallSeeds(t, db, "peso", "")
	matches := seedMatches(payload, "peso")
	if math.Abs(matches["fact:weight"].Strength-strength["weight"]) > 1e-5 ||
		math.Abs(matches["fact:burden"].Strength-strength["burden"]) > 1e-5 {
		t.Fatalf("a match must say how much the word it followed is worth: %+v", matches)
	}
	order := []string{}
	for _, association := range payload.Associations {
		order = append(order, association.ID)
	}
	if fmt.Sprint(order) != "[fact:weight fact:burden]" {
		t.Fatalf("the closest meaning first: got %v", order)
	}
	// Un peso maggiore dice quale senso è il più comune.
	learnWords(t, db, `[{"concept":"burden-n","words":[{"word":"burden","weight":10},{"word":"peso","weight":10}]}]`)
	if best := getWords(t, db, "word=peso").Associates[0]; best.Word != "burden" || !best.Indexed {
		t.Fatalf("the heavier sense must win: %+v", best)
	}
}

func TestGraphWordsPhrases(t *testing.T) {
	db := newRecallTestDB(t)
	for _, id := range []string{"animal:cavia", "animal:maiale", "animal:guinea_pig", "place:guinea"} {
		assertCommandPrefix(t, db, "GRAPH_NODE_SET id="+id, "SUCCESS")
	}
	learnWords(t, db, `[
		{"concept":"cavy-n","words":["guinea pig","cavia"]},
		{"concept":"swine-n","words":["pig","maiale"]}]`)

	phrase := seedMatches(recallSeeds(t, db, "guinea pig", ""), "guinea pig")
	if phrase["animal:cavia"].Word != "cavia" {
		t.Fatalf("a phrase inside one seed must be recognised: %+v", phrase)
	}
	if _, ok := phrase["animal:maiale"]; ok {
		t.Fatalf("a learned phrase wins over its words: %+v", phrase)
	}
	// Da parola a locuzione: il nodo deve contenerla tutta.
	back := seedMatches(recallSeeds(t, db, "cavia", ""), "cavia")
	if back["animal:guinea_pig"].Word != "guinea pig" {
		t.Fatalf("expected the phrase node: %+v", back)
	}
	if _, ok := back["place:guinea"]; ok {
		t.Fatalf("half a phrase is not the phrase: %+v", back)
	}
	// Semi già spezzati: solo phrases=1 li rilegge come un testo.
	split := recallSeeds(t, db, "guinea,pig", "")
	if _, ok := seedMatches(split, "guinea")["animal:cavia"]; ok {
		t.Fatalf("separate seeds are separate words by default: %+v", split.Seeds)
	}
	joined := recallSeeds(t, db, "guinea,pig", "phrases=1")
	for _, term := range []string{"guinea", "pig"} {
		matches := seedMatches(joined, term)
		if matches["animal:cavia"].Word != "cavia" {
			t.Fatalf("phrases=1 must join %s: %+v", term, joined.Seeds)
		}
		if _, ok := matches["animal:maiale"]; ok {
			t.Fatalf("phrases=1: the phrase wins over its words: %+v", joined.Seeds)
		}
	}
}

func TestGraphWordsLessonsAreIdempotentAdditiveAndForgettable(t *testing.T) {
	db := newRecallTestDB(t)
	lesson := `[{"concept":"dog-n","words":["dog","cane"]}]`
	learnWords(t, db, lesson)
	before := db.graphCache.currentEpoch()
	learnWords(t, db, lesson)
	if after := db.graphCache.currentEpoch(); after != before {
		t.Fatalf("repeating a lesson must write nothing: epoch %d -> %d", before, after)
	}
	learnWords(t, db, `[{"concept":"dog-n","words":["Perro!"]},{"concept":"stick-n","words":["cane","rod"]}]`)
	if words := getWords(t, db, "concept=dog-n").Words; len(words) != 3 {
		t.Fatalf("a lesson adds words: %+v", words)
	}
	assertCommandPrefix(t, db, "GRAPH_WORDS learn concept=dog-n words=cane mode=add weight=2", "SUCCESS")
	if words := getWords(t, db, "concept=dog-n").Words; words[0].Word != "cane" || words[0].Weight != 3 {
		t.Fatalf("mode=add must accumulate: %+v", words)
	}
	assertCommandPrefix(t, db, "GRAPH_WORDS stats", "SUCCESS,concepts=2,words=4")

	assertCommandPrefix(t, db, "DEL graph_words concept=stick-n", "SUCCESS,deleted=1")
	assertCommandPrefix(t, db, "GRAPH_WORDS get word=rod", "ERROR,not_found")
	assertCommandPrefix(t, db, "DEL graph_words word=dog", "SUCCESS,deleted=1")
	for _, associate := range getWords(t, db, "word=cane").Associates {
		if associate.Word != "perro" {
			t.Fatalf("forgotten words must not come back: %+v", associate)
		}
	}
	// Ricostruire l'indice lessicale non tocca ciò che è stato insegnato.
	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=drop", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_WORDS stats", "SUCCESS,concepts=1,words=2")
	assertCommandPrefix(t, db, "DEL graph_words all=1", "SUCCESS,deleted=1")
	assertCommandPrefix(t, db, "GRAPH_WORDS stats", "SUCCESS,concepts=0,words=0")
	assertCommandPrefix(t, db, "DEL graph_words concept=dog-n", "ERROR,not_found")
}

func TestGraphWordsRefusesBadLessonsWhole(t *testing.T) {
	db := newRecallTestDB(t)
	for command, want := range map[string]string{
		"GRAPH_WORDS":                                         "ERROR,graph_words_requires_target",
		"GRAPH_WORDS nope":                                    "ERROR,unknown_graph_words_target",
		"GRAPH_WORDS learn concept=a":                         "ERROR,graph_words_learn_requires_concept_and_words",
		"GRAPH_WORDS learn concept=a words=b mode=x":          "ERROR,invalid_mode",
		"GRAPH_WORDS learn concept=a words=b weight=0":        "ERROR,invalid_weight",
		"GRAPH_WORDS learn concept=a words=a_b_c_d_e":         "ERROR,invalid_word",
		"GRAPH_WORDS learn concept=a words=ok,---":            "ERROR,invalid_word",
		"GRAPH_WORDS learn items=[]":                          "ERROR,graph_words_items",
		"GRAPH_WORDS learn items=!!":                          "ERROR,invalid_items",
		`GRAPH_WORDS learn items=[{"concept":"a"}]`:           "ERROR,graph_words_learn_failed:concept_requires_words,index=0,applied=0",
		`GRAPH_WORDS learn items=[{"words":["b"]}]`:           "ERROR,graph_words_learn_failed:invalid_concept",
		`GRAPH_WORDS learn items=[{"concept":"a","words":3}]`: "ERROR,invalid_items",
		"GRAPH_WORDS get":                                     "ERROR,graph_words_get_requires_word_or_concept",
		"DEL graph_words":                                     "ERROR,del_graph_words_requires_word_concept_or_all",
	} {
		assertCommandPrefix(t, db, command, want)
	}
	assertCommandPrefix(t, db, "GRAPH_WORDS stats", "SUCCESS,concepts=0,words=0")

	resp := assertCommandPrefix(t, db,
		`GRAPH_WORDS learn continue_on_error=1 items=[{"concept":"a","words":["-"]},{"concept":"b","words":["c","d"]}]`, "SUCCESS")
	if !strings.Contains(resp, "applied=1,words=2,failed=1") {
		t.Fatalf("unexpected partial answer: %s", resp)
	}
	for i := 0; i < graphWordsMaxRow; i++ {
		if _, err := db.graphWordsLearn(fmt.Sprintf("sense-%d", i), []graphWordWeight{{Name: "set", Weight: 1}}, false); err != nil {
			t.Fatal(err)
		}
	}
	assertCommandPrefix(t, db, "GRAPH_WORDS learn concept=one-more words=fresh,set", "ERROR,word_has_too_many_concepts:set")
	assertCommandPrefix(t, db, "GRAPH_WORDS get word=fresh", "ERROR,not_found")
}

func TestGraphWordRowCodec(t *testing.T) {
	row := []graphWordWeight{{Name: "guinea pig", Weight: 1}, {Name: "río", Weight: 0.25}}
	raw := encodeGraphWordRow(row)
	decoded, err := decodeGraphWordRow(raw)
	if err != nil || fmt.Sprint(decoded) != fmt.Sprint(row) {
		t.Fatalf("round trip: %v %v", decoded, err)
	}
	for cut := 0; cut < len(raw); cut++ {
		if _, err := decodeGraphWordRow(raw[:cut]); err == nil {
			t.Fatalf("a row cut at %d of %d must be refused", cut, len(raw))
		}
	}
}

func TestGraphWordsLearnConcurrentlyAndSurviveReopen(t *testing.T) {
	cfg := defaultConfig()
	cfg.DataDir = t.TempDir()
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	db, err := engine.GetDatabase(cfg.DefaultDatabase)
	if err != nil {
		t.Fatal(err)
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=animal:dog", "SUCCESS")
	var wait sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := 0; i < 20; i++ {
				word := fmt.Sprintf("dog%c%c", 'a'+worker, 'a'+i)
				if _, err := db.graphWordsLearn("dog-n", []graphWordWeight{{Name: "dog", Weight: 1}, {Name: word, Weight: 1}}, false); err != nil {
					t.Error(err)
				}
				if _, err := db.ExecuteCommand("GRAPH_RECALL seeds=" + word + " hops=1"); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wait.Wait()
	engine.Close()

	engine, err = NewEngine(&cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if db, err = engine.GetDatabase(cfg.DefaultDatabase); err != nil {
		t.Fatal(err)
	}
	assertCommandPrefix(t, db, "GRAPH_WORDS stats", "SUCCESS,concepts=1,words=161")
	if match := seedMatches(recallSeeds(t, db, "doghc", ""), "doghc")["animal:dog"]; match.Word != "dog" {
		t.Fatalf("the association must survive a reopen: %+v", match)
	}
}

// Un export e un import portano con sé anche le parole imparate.
func TestGraphWordsTravelWithAnExport(t *testing.T) {
	cfg := defaultConfig()
	cfg.DataDir = t.TempDir() + "/data"
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	mustControl(t, engine, "DB_CREATE", "source")
	db, err := engine.GetDatabase("source")
	if err != nil {
		t.Fatal(err)
	}
	learnWords(t, db, `[{"concept":"dog-n","words":["dog","cane"]}]`)
	mustControl(t, engine, "DB_EXPORT", "source file=words.chdb")
	mustControl(t, engine, "DB_IMPORT", "copy file=words.chdb")
	if db, err = engine.GetDatabase("copy"); err != nil {
		t.Fatal(err)
	}
	if best := getWords(t, db, "word=cane").Associates; len(best) != 1 || best[0].Word != "dog" {
		t.Fatalf("lost in the copy: %+v", best)
	}
}

type wordsCompared struct{ Score, Covers, Covered float64 }

func compareTexts(t *testing.T, db *Database, text string, others string) []wordsCompared {
	t.Helper()
	var reply []wordsCompared
	decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_WORDS compare text=x"+fmt.Sprintf("%x", text)+
		" with="+base64.StdEncoding.EncodeToString([]byte(others)), "SUCCESS,count="), &reply)
	return reply
}

// Il peso dei sensi non insegnati deve valere quanto insegnarli uno per uno.
func TestGraphWordsOtherSensesWeakenAnAssociation(t *testing.T) {
	db := newRecallTestDB(t)
	learnWords(t, db, `[{"concept":"a","words":["bank","shore"]},{"concept":"b","words":["bank"]},{"concept":"c","words":["bank"]}]`)
	want := getWords(t, db, "word=shore").Associates[0].Strength
	assertCommandPrefix(t, db, "DEL graph_words concept=b", "SUCCESS")
	assertCommandPrefix(t, db, "DEL graph_words concept=c", "SUCCESS")
	if got := getWords(t, db, "word=shore").Associates[0].Strength; got <= want {
		t.Fatalf("without its other senses bank must be closer to shore: %v <= %v", got, want)
	}
	learnWords(t, db, fmt.Sprintf(`[{"word":"bank","other":%v}]`, math.Sqrt2))
	bank := getWords(t, db, "word=bank")
	if got := getWords(t, db, "word=shore").Associates[0].Strength; math.Abs(got-want) > 1e-5 {
		t.Fatalf("other=√2 must weigh like two senses: %v, want %v", got, want)
	}
	if len(bank.Concepts) != 1 {
		t.Fatalf("the untaught senses are not a concept: %+v", bank.Concepts)
	}
	learnWords(t, db, `[{"word":"bank","other":0}]`)
	if got := getWords(t, db, "word=shore").Associates[0].Strength; got != 1 {
		t.Fatalf("other=0 takes them back: %v", got)
	}
}

func TestGraphWordsCompareTexts(t *testing.T) {
	db := newRecallTestDB(t)
	plain := compareTexts(t, db, "The river is long", `["the river is long","Il fiume è lungo","the cat is black"]`)
	if plain[0].Score != 1 || plain[1].Score != 0 || plain[2].Score != 0.5 {
		t.Fatalf("untaught texts share only equal words: %+v", plain)
	}
	learnWords(t, db, `[{"concept":"river-n","words":["river","fiume"]},{"concept":"long-a","words":["long","lungo"]},
		{"concept":"cavy-n","words":["guinea pig","cavia"]},
		{"word":"the","importance":0.1},{"word":"is","importance":0.1},{"word":"il","importance":0.1},{"word":"è","importance":0.1}]`)
	taught := compareTexts(t, db, "The river is long", `["the river is long","Il fiume è lungo","the cat is black"]`)
	if taught[0].Score != 1 || taught[1].Score < 0.9 || taught[2].Score > 0.1 {
		t.Fatalf("a translation must beat shared grammatical words: %+v", taught)
	}
	// Una locuzione vale come una parola sola, nei due versi, e solo intera.
	for _, pair := range [][2]string{{"guinea pig", `["cavia"]`}, {"cavia", `["guinea pig"]`}} {
		if got := compareTexts(t, db, pair[0], pair[1])[0]; got.Score != 1 {
			t.Fatalf("%v: %+v", pair, got)
		}
	}
	if got := compareTexts(t, db, "cavia", `["a pig"]`)[0]; got.Score != 0 {
		t.Fatalf("half a phrase is not the phrase: %+v", got)
	}
	// Una domanda corta è tutta in un testo lungo, non viceversa.
	if got := compareTexts(t, db, "river", `["fiume valley mountain sea"]`)[0]; got.Covers != 1 || got.Covered != 0.25 {
		t.Fatalf("coverage is directional: %+v", got)
	}
	forward := compareTexts(t, db, "the long guinea pig", `["cavia fiume"]`)[0]
	backward := compareTexts(t, db, "cavia fiume", `["the long guinea pig"]`)[0]
	if math.Abs(forward.Score-backward.Score) > 1e-6 || forward.Covers != backward.Covered {
		t.Fatalf("the score is symmetric: %+v, %+v", forward, backward)
	}
	assertCommandPrefix(t, db, "DEL graph_words word=the", "SUCCESS")
	assertCommandPrefix(t, db, "DEL graph_words word=the", "ERROR,not_found")
}

func TestGraphWordsCompareRefusesBadInput(t *testing.T) {
	db := newRecallTestDB(t)
	encode := func(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }
	for command, want := range map[string]string{
		"GRAPH_WORDS compare text=river":                                                     "ERROR,invalid_with",
		"GRAPH_WORDS compare text=river with=" + encode(`[]`):                                "ERROR,graph_words_texts_1_to_256",
		"GRAPH_WORDS compare text=river with=" + encode(`["river","!"]`):                     "ERROR,text_requires_1_to_512_words:index=1",
		"GRAPH_WORDS compare text=river with=" + encode(`["`+strings.Repeat("a ", 513)+`"]`): "ERROR,text_requires_1_to_512_words:index=0",
		"GRAPH_WORDS learn items=" + encode(`[{"word":"the","importance":2}]`):               "ERROR,graph_words_learn_failed:invalid_importance",
		"GRAPH_WORDS learn items=" + encode(`[{"word":"the","other":-1}]`):                   "ERROR,graph_words_learn_failed:invalid_weight",
		"GRAPH_WORDS learn items=" + encode(`[{"word":"the"}]`):                              "ERROR,graph_words_learn_failed:invalid_weight",
	} {
		assertCommandPrefix(t, db, command, want)
	}
}

// Una parola che un nodo contiene già cede poco alle sue sostitute vaghe e tutto
// a una traduzione esatta: in un grafo misto "río" deve ancora trovare "river".
func TestGraphWordsAlreadySaidByTheGraphLeanLessOnSynonyms(t *testing.T) {
	db := newRecallTestDB(t)
	for _, id := range []string{"river:elva", "bank:north"} {
		assertCommandPrefix(t, db, "GRAPH_NODE_SET id="+id, "SUCCESS")
	}
	learnWords(t, db, `[{"concept":"river-n","words":["river","fiume"]},
		{"concept":"edge-n","words":["shore","bank"]},{"word":"bank","other":1}]`)
	loose := seedMatches(recallSeeds(t, db, "shore", ""), "shore")["bank:north"].Strength
	if math.Abs(loose-math.Pow(0.5, 0.25)) > 1e-5 {
		t.Fatalf("shore → bank: %v", loose)
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=shore:south", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=fiume:po", "SUCCESS")
	if got := seedMatches(recallSeeds(t, db, "shore", ""), "shore")["bank:north"].Strength; math.Abs(got-0.5) > 1e-5 {
		t.Fatalf("shore is said by a node now, bank must weigh less: %v", got)
	}
	matches := seedMatches(recallSeeds(t, db, "fiume", ""), "fiume")
	if matches["river:elva"].Match != "learned" || matches["river:elva"].Strength != 0 || matches["fiume:po"].Match != "lexical" {
		t.Fatalf("an exact translation still counts in full: %+v", matches)
	}
}
