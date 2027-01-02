package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func newRecallTestDB(t *testing.T) *Database {
	t.Helper()
	dir := t.TempDir()
	cfg := defaultConfig()
	cfg.DataDir = filepath.Join(dir, "data")
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		t.Fatalf("failed to create engine: %v", err)
	}
	t.Cleanup(func() {
		engine.Close()
	})
	db, err := engine.GetDatabase(cfg.DefaultDatabase)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}
	return db
}

// seedRecallGraph costruisce due domini che si toccano in un punto solo:
// cat:luna e person:marco condividono city:berlin e nient'altro.
func seedRecallGraph(t *testing.T, db *Database) {
	t.Helper()
	edges := []string{
		"GRAPH_EDGE_SET from=cat:luna to=breed:siamese type=has_breed",
		"GRAPH_EDGE_SET from=breed:siamese to=trait:vocal type=has_trait",
		"GRAPH_EDGE_SET from=cat:luna to=city:berlin type=lives_in",
		"GRAPH_EDGE_SET from=person:marco to=city:berlin type=lives_in",
		"GRAPH_EDGE_SET from=person:marco to=hobby:sailing type=likes",
		"GRAPH_EDGE_SET from=city:berlin to=country:germany type=located_in",
	}
	for _, cmd := range edges {
		assertCommandPrefix(t, db, cmd, "SUCCESS")
	}
}

func recallPayload(t *testing.T, resp string) graphRecallPayload {
	t.Helper()
	var payload graphRecallPayload
	decodePayloadField(t, resp, &payload)
	return payload
}

func findAssociation(payload graphRecallPayload, id string) (graphRecallAssociation, bool) {
	for _, association := range payload.Associations {
		if association.ID == id {
			return association, true
		}
	}
	return graphRecallAssociation{}, false
}

func encodeGraphReferences(t *testing.T, references []GraphReferenceSentence) string {
	t.Helper()
	payload, err := json.Marshal(references)
	if err != nil {
		t.Fatalf("failed to encode references: %v", err)
	}
	return base64.StdEncoding.EncodeToString(payload)
}

func TestGraphLexicalPropertiesCorrelateOpaqueIDsAndTrackUpdates(t *testing.T) {
	db := newRecallTestDB(t)
	set := func(id string, props map[string]interface{}) {
		data, err := json.Marshal(props)
		if err != nil {
			t.Fatal(err)
		}
		assertCommandPrefix(t, db, "GRAPH_NODE_SET id="+id+" props="+base64.StdEncoding.EncodeToString(data), "SUCCESS")
	}
	set("opaque:7df4", map[string]interface{}{"name": "Marine constructor", "aliases": []string{"shipwright"}, "terms": []string{"vessel fabrication"}, "private": "neverindexed"})
	set("opaque:9ac2", map[string]interface{}{"name": "River vessel"})
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=opaque:7df4 to=opaque:9ac2 type=builds", "SUCCESS")
	for _, term := range []string{"constructor", "shipwright", "fabrication"} {
		p := recallPayload(t, assertCommandPrefix(t, db, "GRAPH_RECALL seeds="+term+" hops=1 precision=0.1 include_seeds=1 cache=off", "SUCCESS"))
		if _, ok := findAssociation(p, "opaque:7df4"); !ok {
			t.Fatalf("property term %q lost opaque node: %+v", term, p)
		}
	}
	if ids, _ := db.graphTermCandidates("neverindexed", 8); len(ids) != 0 {
		t.Fatal("arbitrary properties must not be indexed")
	}
	set("opaque:7df4", map[string]interface{}{"name": "Marine constructor", "aliases": []string{"boatbuilder"}})
	if ids, _ := db.graphTermCandidates("shipwright", 8); len(ids) != 0 {
		t.Fatal("old alias remains indexed")
	}
	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=drop", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=rebuild", "SUCCESS")
	if ids, _ := db.graphTermCandidates("boatbuilder", 8); len(ids) != 1 {
		t.Fatal("rebuild lost lexical properties")
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_DEL id=opaque:7df4 cascade=1", "SUCCESS")
	if ids, _ := db.graphTermCandidates("boatbuilder", 8); len(ids) != 0 {
		t.Fatal("deleted alias remains indexed")
	}
}

func TestGraphSynonymSeedExpansionHonorsConfidenceAndWeight(t *testing.T) {
	db := newRecallTestDB(t)
	for _, id := range []string{"term:builder", "term:constructor", "term:unrelated", "term:inactive"} {
		assertCommandPrefix(t, db, "GRAPH_NODE_SET id="+id, "SUCCESS")
	}
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=term:builder to=term:constructor type=synonym weight=0.8 confidence=0.5", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=term:builder to=term:unrelated type=synonym confidence=0", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=term:builder to=term:inactive type=alias weight=0", "SUCCESS")
	p := recallPayload(t, assertCommandPrefix(t, db, "GRAPH_RECALL seeds=term:builder expand=exact,synonym precision=0.01 hops=1 include_seeds=1 cache=off", "SUCCESS"))
	for _, match := range p.Seeds[0].Matches {
		if match.ID == "term:unrelated" || match.ID == "term:inactive" {
			t.Fatalf("excluded alias became a seed: %+v", match)
		}
		if match.ID == "term:constructor" && (match.Score < 0.379 || match.Score > 0.381) {
			t.Fatalf("expected weighted synonym score .38, got %+v", match)
		}
	}
	if a, ok := findAssociation(p, "term:constructor"); !ok || a.Score >= 0.96 {
		t.Fatalf("synonym confidence was ignored: %+v", p)
	}
}

func TestGraphNodeReferencesRoundTripAndFeedTheTermIndex(t *testing.T) {
	db := newRecallTestDB(t)
	references := encodeGraphReferences(t, []GraphReferenceSentence{
		{
			Text:    "The numeric parser rejects non-finite values before applying configuration.",
			Source:  "unit-test",
			Ordinal: 1,
		},
		{
			ID:      "parser_fallback",
			Text:    "The parser falls back deterministically when an input is absent.",
			Source:  "unit-test",
			Ordinal: 2,
		},
	})
	assertCommandPrefix(
		t,
		db,
		"GRAPH_NODE_SET id=module:parser labels=module references="+references,
		"SUCCESS",
	)

	resp := assertCommandPrefix(t, db, "GRAPH_NODE_GET id=module:parser", "SUCCESS")
	var record GraphNodeRecord
	decodePayloadField(t, resp, &record)
	if len(record.References) != 2 {
		t.Fatalf("expected two complete references, got %+v", record.References)
	}
	if !strings.HasPrefix(record.References[0].ID, "ref_") {
		t.Fatalf("a missing reference id must be derived deterministically, got %+v", record.References[0])
	}
	if record.References[1].ID != "parser_fallback" {
		t.Fatalf("an explicit reference id must survive, got %+v", record.References[1])
	}

	candidates, err := db.graphTermCandidates("finite", 0)
	if err != nil {
		t.Fatalf("reference term lookup failed: %v", err)
	}
	if len(candidates) != 1 || candidates[0] != "module:parser" {
		t.Fatalf("complete reference text must feed lexical recall, got %+v", candidates)
	}

	// Omettere references le conserva; `references=-` le cancella e riallinea
	// l'indice derivato.
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=module:parser props={\"status\":\"stable\"}", "SUCCESS")
	resp = assertCommandPrefix(t, db, "GRAPH_NODE_GET id=module:parser", "SUCCESS")
	record = GraphNodeRecord{}
	decodePayloadField(t, resp, &record)
	if len(record.References) != 2 {
		t.Fatalf("omitting references must preserve them, got %+v", record.References)
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=module:parser references=-", "SUCCESS")
	if stale, err := db.graphTermCandidates("finite", 0); err != nil {
		t.Fatalf("reference term lookup failed: %v", err)
	} else if len(stale) != 0 {
		t.Fatalf("clearing references must clear their index entries, got %+v", stale)
	}
}

func TestGraphRecallHydratesCompleteNodeAndEpisodeReferences(t *testing.T) {
	db := newRecallTestDB(t)
	references := encodeGraphReferences(t, []GraphReferenceSentence{
		{
			ID:     "parser_contract",
			Text:   "The parser must reject infinity instead of silently accepting it.",
			Source: "design-contract",
		},
	})
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=task:validation labels=task", "SUCCESS")
	assertCommandPrefix(
		t,
		db,
		"GRAPH_NODE_SET id=module:parser labels=module references="+references,
		"SUCCESS",
	)
	episodeText := "A live regression showed that Infinity previously reached the runtime."
	inserted := assertCommandPrefix(
		t,
		db,
		"INSERT:"+strconv.Itoa(len(episodeText))+" "+episodeText,
		"SUCCESS",
	)
	episodeKey := responseField(inserted, "key")
	assertCommandPrefix(
		t,
		db,
		"GRAPH_EDGE_SET from=task:validation to=module:parser type=uses props={\"src\":\""+episodeKey+"\"}",
		"SUCCESS",
	)

	resp := assertCommandPrefix(
		t,
		db,
		"GRAPH_RECALL seeds=task:validation hops=1 precision=0.1 references=1 reference_limit=8",
		"SUCCESS",
	)
	payload := recallPayload(t, resp)
	parser, ok := findAssociation(payload, "module:parser")
	if !ok {
		t.Fatalf("expected module:parser in recall, got %+v", payload.Associations)
	}
	if len(parser.References) != 2 {
		t.Fatalf("expected node and episodic references, got %+v", parser.References)
	}
	texts := map[string]string{}
	for _, reference := range parser.References {
		texts[reference.Source] = reference.Text
	}
	if texts["design-contract"] != "The parser must reject infinity instead of silently accepting it." {
		t.Fatalf("missing the direct complete sentence, got %+v", parser.References)
	}
	if texts["episode:"+episodeKey] != episodeText {
		t.Fatalf("missing the episodic source sentence, got %+v", parser.References)
	}
	if responseField(resp, "references") != "2" {
		t.Fatalf("response must report hydrated references, got %s", resp)
	}

	withoutReferences := recallPayload(
		t,
		assertCommandPrefix(
			t,
			db,
			"GRAPH_RECALL seeds=task:validation hops=1 precision=0.1",
			"SUCCESS",
		),
	)
	parser, ok = findAssociation(withoutReferences, "module:parser")
	if !ok || len(parser.References) != 0 {
		t.Fatalf("reference hydration must stay opt-in, got %+v", parser)
	}
}

// Un nodo raggiunto da due semi vale più di quanto valga per ciascuno: è il
// punto dell'ippocampo, e `min_sources=2` isola esattamente quella vista.
func TestGraphRecallConvergenceAcrossSeeds(t *testing.T) {
	db := newRecallTestDB(t)
	seedRecallGraph(t, db)

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 limit=32", "SUCCESS")
	payload := recallPayload(t, resp)

	berlin, ok := findAssociation(payload, "city:berlin")
	if !ok {
		t.Fatalf("expected city:berlin among associations, got %+v", payload.Associations)
	}
	if berlin.SourceCount != 2 || !berlin.Bridge {
		t.Fatalf("expected city:berlin to be a two-seed bridge, got %+v", berlin)
	}
	for _, source := range berlin.Sources {
		if source.Activation >= berlin.Score {
			t.Fatalf("combined score %.4f must exceed every single activation, got %+v", berlin.Score, source)
		}
	}
	if len(berlin.Via) == 0 {
		t.Fatalf("expected an evidence path on city:berlin, got %+v", berlin)
	}

	siamese, ok := findAssociation(payload, "breed:siamese")
	if !ok {
		t.Fatalf("expected breed:siamese among associations")
	}
	if siamese.SourceCount != 1 {
		t.Fatalf("breed:siamese belongs to one seed only, got %+v", siamese)
	}
	if berlin.Score <= siamese.Score {
		t.Fatalf("the shared node must outrank the single-seed neighbour: %.4f vs %.4f", berlin.Score, siamese.Score)
	}

	resp = assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna,person:marco hops=2 precision=0.1 min_sources=2", "SUCCESS")
	payload = recallPayload(t, resp)
	if len(payload.Associations) == 0 {
		t.Fatalf("min_sources=2 must keep the convergences")
	}
	for _, association := range payload.Associations {
		if association.SourceCount < 2 {
			t.Fatalf("min_sources=2 leaked a single-seed association: %+v", association)
		}
	}
}

// La distanza è la sorpresa: il vicino immediato di un seme è ovvio, il nodo
// lontano co-attivato da più semi no.
func TestGraphRecallNoveltyPrefersDistantConvergence(t *testing.T) {
	db := newRecallTestDB(t)
	seedRecallGraph(t, db)

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna,person:marco hops=3 precision=0.05 limit=64", "SUCCESS")
	payload := recallPayload(t, resp)

	germany, ok := findAssociation(payload, "country:germany")
	if !ok {
		t.Fatalf("expected country:germany at two hops, got %+v", payload.Associations)
	}
	if germany.Distance != 2 {
		t.Fatalf("country:germany sits two hops from each seed, got distance %d", germany.Distance)
	}
	trait, ok := findAssociation(payload, "trait:vocal")
	if !ok {
		t.Fatalf("expected trait:vocal among associations")
	}
	// Stessa distanza, ma trait:vocal lo raggiunge un seme solo.
	if germany.Novelty <= trait.Novelty {
		t.Fatalf("a two-seed node must be more novel than a one-seed node at equal distance: %.4f vs %.4f",
			germany.Novelty, trait.Novelty)
	}
}

// Un termine libero non è un id: l'indice lessicale lo aggancia comunque, e i
// sinonimi dichiarati sul grafo portano il resto.
func TestGraphRecallResolvesLexicalTermsAndSynonyms(t *testing.T) {
	db := newRecallTestDB(t)
	seedRecallGraph(t, db)
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=city:berlin to=city:berlino type=alias", "SUCCESS")

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=berlin hops=1 precision=0.1", "SUCCESS")
	payload := recallPayload(t, resp)
	if len(payload.Seeds) != 1 {
		t.Fatalf("expected the free-text seed to resolve, got %+v payload=%+v", payload.Seeds, payload)
	}
	matches := map[string]string{}
	for _, match := range payload.Seeds[0].Matches {
		matches[match.ID] = match.Match
	}
	if matches["city:berlin"] != "lexical" {
		t.Fatalf("expected city:berlin resolved lexically, got %+v", payload.Seeds[0].Matches)
	}
	if matches["city:berlino"] != "synonym" {
		t.Fatalf("expected city:berlino resolved through the alias edge, got %+v", payload.Seeds[0].Matches)
	}

	// expand=exact spegne entrambe le vie: resta solo l'id esatto, che non esiste.
	resp = assertCommandPrefix(t, db, "GRAPH_RECALL seeds=berlin expand=exact", "SUCCESS")
	payload = recallPayload(t, resp)
	if len(payload.Seeds) != 0 || len(payload.Unresolved) != 1 {
		t.Fatalf("expand=exact must leave a free-text term unresolved, got seeds=%+v unresolved=%+v",
			payload.Seeds, payload.Unresolved)
	}
}

// L'incertezza dichiarata sugli archi entra nel richiamo: un legame `unlikely`
// trasporta un quarto dell'attivazione e cade sotto la precisione di default.
func TestGraphRecallHonoursPrecisionAndConfidence(t *testing.T) {
	db := newRecallTestDB(t)
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=cat:luna to=condition:sterile type=has_condition confidence=unlikely", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=cat:luna to=breed:siamese type=has_breed", "SUCCESS")

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna hops=1", "SUCCESS")
	payload := recallPayload(t, resp)
	if _, ok := findAssociation(payload, "condition:sterile"); ok {
		t.Fatalf("an unlikely edge must not survive the default precision: %+v", payload.Associations)
	}
	if _, ok := findAssociation(payload, "breed:siamese"); !ok {
		t.Fatalf("a plain edge must survive the default precision: %+v", payload.Associations)
	}

	resp = assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna hops=1 precision=0.1", "SUCCESS")
	payload = recallPayload(t, resp)
	sterile, ok := findAssociation(payload, "condition:sterile")
	if !ok {
		t.Fatalf("lowering the precision must surface the uncertain link: %+v", payload.Associations)
	}
	if len(sterile.Via) != 1 || sterile.Via[0].Modality != "unlikely" {
		t.Fatalf("the evidence path must carry the declared modality, got %+v", sterile.Via)
	}

	// `precision=probable` è 0.75 come su edge.confidence: niente sopravvive.
	resp = assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna hops=1 precision=probable", "SUCCESS")
	payload = recallPayload(t, resp)
	if len(payload.Associations) != 0 {
		t.Fatalf("precision=probable is 0.75: nothing at one hop reaches it, got %+v", payload.Associations)
	}
}

// Due nodi si somigliano se ricorrono negli stessi contesti, anche senza un arco
// che li unisca.
func TestGraphSimilarSharesContextAndWords(t *testing.T) {
	db := newRecallTestDB(t)
	edges := []string{
		"GRAPH_EDGE_SET from=cat:luna to=breed:siamese type=has_breed",
		"GRAPH_EDGE_SET from=cat:luna to=city:berlin type=lives_in",
		"GRAPH_EDGE_SET from=cat:mia to=breed:siamese type=has_breed",
		"GRAPH_EDGE_SET from=cat:mia to=city:berlin type=lives_in",
		"GRAPH_EDGE_SET from=person:marco to=hobby:sailing type=likes",
	}
	for _, cmd := range edges {
		assertCommandPrefix(t, db, cmd, "SUCCESS")
	}

	resp := assertCommandPrefix(t, db, "GRAPH_SIMILAR id=cat:luna limit=8", "SUCCESS")
	var matches []graphSimilarMatch
	decodePayloadField(t, resp, &matches)
	if len(matches) == 0 {
		t.Fatalf("expected at least one similar node")
	}
	if matches[0].ID != "cat:mia" {
		t.Fatalf("expected cat:mia first, got %+v", matches)
	}
	if matches[0].Context <= 0 || matches[0].SharedCount != 2 {
		t.Fatalf("cat:mia shares both contexts of cat:luna, got %+v", matches[0])
	}
	if matches[0].Lexical <= 0 {
		t.Fatalf("cat:mia shares the `cat` token with cat:luna, got %+v", matches[0])
	}
	for _, match := range matches {
		if match.ID == "person:marco" {
			t.Fatalf("person:marco shares no context with cat:luna: %+v", match)
		}
	}

	// by=context spegne il lessico: il punteggio resta, la componente lessicale no.
	resp = assertCommandPrefix(t, db, "GRAPH_SIMILAR id=cat:luna by=context limit=8", "SUCCESS")
	matches = nil
	decodePayloadField(t, resp, &matches)
	if len(matches) == 0 || matches[0].ID != "cat:mia" || matches[0].Lexical != 0 {
		t.Fatalf("by=context must score on neighbours only, got %+v", matches)
	}
}

// L'indice lessicale si mantiene da solo in scrittura, si spegne per env e si
// ricostruisce a comando.
func TestGraphTermIndexLifecycle(t *testing.T) {
	db := newRecallTestDB(t)
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:berlin labels=place", "SUCCESS")

	candidates, err := db.graphTermCandidates("berlin", 0)
	if err != nil {
		t.Fatalf("term lookup failed: %v", err)
	}
	if len(candidates) != 1 || candidates[0] != "city:berlin" {
		t.Fatalf("expected city:berlin indexed under `berlin`, got %+v", candidates)
	}
	if labelled, err := db.graphTermCandidates("place", 0); err != nil {
		t.Fatalf("term lookup failed: %v", err)
	} else if len(labelled) != 1 {
		t.Fatalf("labels are searchable words too, got %+v", labelled)
	}

	// Una label rimossa porta via la sua voce; l'id resta.
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:berlin labels=capital", "SUCCESS")
	if stale, err := db.graphTermCandidates("place", 0); err != nil {
		t.Fatalf("term lookup failed: %v", err)
	} else if len(stale) != 0 {
		t.Fatalf("a dropped label must drop its index entry, got %+v", stale)
	}

	assertCommandPrefix(t, db, "GRAPH_NODE_DEL id=city:berlin", "SUCCESS")
	if remaining, err := db.graphTermCandidates("berlin", 0); err != nil {
		t.Fatalf("term lookup failed: %v", err)
	} else if len(remaining) != 0 {
		t.Fatalf("deleting a node must clear its index entries, got %+v", remaining)
	}

	// A indice disattivato la scrittura non indicizza, ma il rebuild sì: è una
	// richiesta esplicita.
	t.Setenv("CHEETAH_GRAPH_TERM_INDEX", "0")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:lisbon labels=place", "SUCCESS")
	if skipped, err := db.graphTermCandidates("lisbon", 0); err != nil {
		t.Fatalf("term lookup failed: %v", err)
	} else if len(skipped) != 0 {
		t.Fatalf("CHEETAH_GRAPH_TERM_INDEX=0 must skip automatic indexing, got %+v", skipped)
	}
	resp := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	if !strings.Contains(resp, "enabled=0") {
		t.Fatalf("stats must report the switch, got %s", resp)
	}

	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=rebuild", "SUCCESS")
	if rebuilt, err := db.graphTermCandidates("lisbon", 0); err != nil {
		t.Fatalf("term lookup failed: %v", err)
	} else if len(rebuilt) != 1 || rebuilt[0] != "city:lisbon" {
		t.Fatalf("rebuild must index regardless of the switch, got %+v", rebuilt)
	}

	beforeDrop := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	drop := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=drop", "SUCCESS")
	if responseField(drop, "removed") != responseField(beforeDrop, "entries") {
		t.Fatalf("drop must report candidate rows, not derived metadata: before=%s drop=%s", beforeDrop, drop)
	}
	resp = assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	if !strings.Contains(resp, "entries=0") {
		t.Fatalf("drop must empty the index, got %s", resp)
	}
}

// La frequenza non è soltanto telemetria: un termine raro deve pesare più di
// una parola generica, e un errore di battitura deve poter arrivare al token
// corretto attraverso i trigrammi senza una scansione globale del lessico.
func TestGraphTermIndexWeightsRareTermsAndRepairsMisspellings(t *testing.T) {
	db := newRecallTestDB(t)
	for i := 0; i < 12; i++ {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_NODE_SET id=concept:item-%02d", i), "SUCCESS")
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=animal:quokka", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:berlin", "SUCCESS")

	conceptFrequency, err := db.graphTermDocumentFrequency("concept")
	if err != nil {
		t.Fatal(err)
	}
	quokkaFrequency, err := db.graphTermDocumentFrequency("quokka")
	if err != nil {
		t.Fatal(err)
	}
	if conceptFrequency != 12 || quokkaFrequency != 1 {
		t.Fatalf("unexpected document frequencies concept=%d quokka=%d", conceptFrequency, quokkaFrequency)
	}

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=concept:quokka hops=1", "SUCCESS")
	payload := recallPayload(t, resp)
	if len(payload.Seeds) != 1 {
		t.Fatalf("weighted compound seed did not resolve: %+v", payload)
	}
	if len(payload.Seeds[0].Matches) != 1 || payload.Seeds[0].Matches[0].ID != "animal:quokka" {
		t.Fatalf("the rare token should outrank and filter generic concept matches: %+v", payload.Seeds[0].Matches)
	}

	resp = assertCommandPrefix(t, db, "GRAPH_RECALL seeds=berln hops=1", "SUCCESS")
	payload = recallPayload(t, resp)
	if len(payload.Seeds) != 1 || len(payload.Seeds[0].Matches) == 0 {
		t.Fatalf("misspelled seed did not resolve: %+v", payload)
	}
	if got := payload.Seeds[0].Matches[0]; got.ID != "city:berlin" || got.Match != "fuzzy" {
		t.Fatalf("expected fuzzy city:berlin, got %+v", got)
	}

	stats := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	if responseField(stats, "weighted") != "1" || responseField(stats, "nodes") != "14" {
		t.Fatalf("stats omit weighted metadata: %s", stats)
	}
	if responseField(stats, "tokens") == "0" || responseField(stats, "trigrams") == "0" {
		t.Fatalf("stats omit frequency/trigram rows: %s", stats)
	}

	assertCommandPrefix(t, db, "GRAPH_NODE_DEL id=city:berlin", "SUCCESS")
	if matches, err := db.graphTermApproximateTokens("berln", 0); err != nil {
		t.Fatal(err)
	} else if len(matches) != 0 {
		t.Fatalf("dropping the last berlin document must remove its fuzzy vocabulary row: %+v", matches)
	}
}

// Gli indici creati dalla revisione precedente conservano le righe token->nodo
// ma non i contatori. Restano servibili in modalità esatta; un rebuild paginato
// aggiunge i metadati v2 e pubblica il marker solo alla fine.
func TestGraphTermIndexRebuildUpgradesLegacyRowsResumably(t *testing.T) {
	db := newRecallTestDB(t)
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:berlin", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=city:lisbon", "SUCCESS")

	db.graphTermMu.Lock()
	if _, err := db.PairPurge([]byte(graphTermMetadataPrefix), 0); err != nil {
		db.graphTermMu.Unlock()
		t.Fatal(err)
	}
	db.graphTermMu.Unlock()
	if ready, _, err := db.graphTermMetadataReady(); err != nil {
		t.Fatal(err)
	} else if ready {
		t.Fatal("legacy candidate rows must not claim weighted metadata")
	}
	if exact, err := db.graphTermCandidates("berlin", 0); err != nil || len(exact) != 1 {
		t.Fatalf("legacy exact lookup stopped working: ids=%+v err=%v", exact, err)
	}
	if fuzzy, err := db.graphTermApproximateTokens("berln", 0); err != nil || len(fuzzy) != 0 {
		t.Fatalf("legacy index should degrade without claiming fuzzy support: %+v err=%v", fuzzy, err)
	}

	resp := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=rebuild limit=1", "SUCCESS")
	cursor := responseField(resp, "next_cursor")
	if cursor == "" || cursor == "*" {
		t.Fatalf("one-node rebuild should be resumable: %s", resp)
	}
	stats := assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	if responseField(stats, "weighted") != "0" {
		t.Fatalf("a partial rebuild must not publish incomplete counts: %s", stats)
	}
	resp = assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=rebuild limit=1 cursor="+cursor, "SUCCESS")
	if responseField(resp, "next_cursor") != "*" {
		t.Fatalf("second page should complete the rebuild: %s", resp)
	}
	stats = assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=stats", "SUCCESS")
	if responseField(stats, "weighted") != "1" || responseField(stats, "nodes") != "2" {
		t.Fatalf("completed rebuild did not publish exact metadata: %s", stats)
	}
	if fuzzy, err := db.graphTermApproximateTokens("berln", 0); err != nil {
		t.Fatal(err)
	} else if len(fuzzy) == 0 || fuzzy[0].Token != "berlin" {
		t.Fatalf("rebuild did not create typo vocabulary: %+v", fuzzy)
	}

	// Ripartire da cursor vuoto ricostruisce da zero e non raddoppia i conti.
	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=rebuild", "SUCCESS")
	if frequency, err := db.graphTermDocumentFrequency("city"); err != nil || frequency != 2 {
		t.Fatalf("idempotent rebuild frequency=%d err=%v", frequency, err)
	}
}

func TestGraphTermIndexSerializesConcurrentFrequencyUpdates(t *testing.T) {
	db := newRecallTestDB(t)
	const nodes = 48
	var writes sync.WaitGroup
	errs := make(chan string, nodes)
	for i := 0; i < nodes; i++ {
		writes.Add(1)
		go func(index int) {
			defer writes.Done()
			response, err := db.ExecuteCommand(fmt.Sprintf("GRAPH_NODE_SET id=shared:item-%02d", index))
			if err != nil || !strings.HasPrefix(response, "SUCCESS") {
				errs <- fmt.Sprintf("response=%q err=%v", response, err)
			}
		}(i)
	}
	writes.Wait()
	close(errs)
	for failure := range errs {
		t.Fatal(failure)
	}
	if frequency, err := db.graphTermDocumentFrequency("shared"); err != nil || frequency != nodes {
		t.Fatalf("concurrent frequency=%d err=%v", frequency, err)
	}
	ready, indexedNodes, err := db.graphTermMetadataReady()
	if err != nil || !ready || indexedNodes != nodes {
		t.Fatalf("concurrent document count ready=%v nodes=%d err=%v", ready, indexedNodes, err)
	}
}

// Il richiamo si degrada invece di fermarsi: budget esaurito significa risposta
// parziale dichiarata, non risposta assente.
func TestGraphRecallBudgetDegradesInsteadOfStalling(t *testing.T) {
	db := newRecallTestDB(t)
	seedRecallGraph(t, db)

	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna hops=3 precision=0.05 budget=1", "SUCCESS")
	if field := responseField(resp, "truncated"); field != "1" {
		t.Fatalf("an exhausted budget must be reported, got %s", resp)
	}
	if !strings.HasPrefix(resp, "SUCCESS") || strings.Contains(resp, "\n") {
		t.Fatalf("the response must stay a single success line: %s", resp)
	}
}

func TestGraphRecallRejectsMissingSeeds(t *testing.T) {
	db := newRecallTestDB(t)
	assertCommandPrefix(t, db, "GRAPH_RECALL hops=2", "ERROR,graph_recall_requires_seeds")
	assertCommandPrefix(t, db, "GRAPH_RECALL seeds=cat:luna decay=2", "ERROR,invalid_decay")
	assertCommandPrefix(t, db, "GRAPH_SIMILAR by=context", "ERROR,graph_similar_requires_id")
	assertCommandPrefix(t, db, "GRAPH_TERM_INDEX action=nope", "ERROR,unknown_action")
}

// Un arco leggero deve restare visibile a un hop: il peso può portare una
// frequenza relativa, e un pavimento fisso a 0.01 ne cancellerebbe la coda.
func TestGraphRecallHonoursPrecisionAtOneHop(t *testing.T) {
	db := newRecallTestDB(t)

	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=seed labels=w", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=heavy labels=img", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=faint labels=img", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=seed to=heavy type=sign weight=0.9", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=seed to=faint type=sign weight=0.0014", "SUCCESS")

	resp := assertCommandPrefix(
		t, db,
		"GRAPH_RECALL seeds=seed hops=1 decay=1 precision=0.0001 direction=out type=sign limit=16",
		"SUCCESS",
	)
	faint, ok := findAssociation(recallPayload(t, resp), "faint")
	if !ok {
		t.Fatalf("a 0.0014 edge was dropped at one hop despite precision=0.0001: %s", resp)
	}
	if faint.Score > graphRecallMinActivation {
		t.Fatalf("expected the faint association to carry its own small weight, got %.6f", faint.Score)
	}

	// Oltre il primo hop il vincolo resta: lì la coda si moltiplica davvero.
	resp = assertCommandPrefix(
		t, db,
		"GRAPH_RECALL seeds=seed hops=2 decay=1 precision=0.0001 direction=out type=sign limit=16",
		"SUCCESS",
	)
	if _, ok := findAssociation(recallPayload(t, resp), "faint"); ok {
		t.Fatalf("the multi-hop activation floor no longer applies: %s", resp)
	}
}

// Un nodo collegato a tutto non deve far convergere due semi qualsiasi più di
// quanto faccia un nodo che li distingue; a un hop invece l'attivazione resta
// seme × arco, qualunque sia il grado del seme.
func TestGraphRecallDampsActivationThroughHubs(t *testing.T) {
	db := newRecallTestDB(t)
	for i := 0; i < 32; i++ {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=member:%02d to=hub:all type=in", i), "SUCCESS")
	}
	for _, cmd := range []string{
		"GRAPH_EDGE_SET from=seed:a to=hub:all type=in",
		"GRAPH_EDGE_SET from=seed:a to=club:chess type=in",
		"GRAPH_EDGE_SET from=member:31 to=club:chess type=in",
	} {
		assertCommandPrefix(t, db, cmd, "SUCCESS")
	}
	payload := recallPayload(t, assertCommandPrefix(t, db, "GRAPH_RECALL seeds=seed:a hops=2 precision=0.01 limit=64 cache=off", "SUCCESS"))
	if payload.Associations[0].Score != payload.Associations[1].Score {
		t.Fatalf("both direct neighbours keep seed × edge: %+v", payload.Associations[:2])
	}
	friend, ok := findAssociation(payload, "member:31")
	if !ok || friend.Via[0].To != "club:chess" {
		t.Fatalf("member:31 is best explained by the small club: %+v", friend)
	}
	stranger, ok := findAssociation(payload, "member:07")
	if !ok {
		t.Fatal("a hub is damped, not cut")
	}
	// 33 legami contro gli 8 liberi: sqrt(8/33) ≈ 0.49.
	if ratio := stranger.Score / friend.Score; ratio < 0.4 || ratio > 0.6 {
		t.Fatalf("through the hub %.4f, through the club %.4f", stranger.Score, friend.Score)
	}

	// Dal lato dell'hub come seme non cambia niente.
	payload = recallPayload(t, assertCommandPrefix(t, db, "GRAPH_RECALL seeds=hub:all hops=1 precision=0.01 limit=64 cache=off", "SUCCESS"))
	for _, association := range payload.Associations {
		if association.Score != graphRecallDefaultDecay {
			t.Fatalf("one hop from a seed is never damped: %+v", association)
		}
	}
}

// Quando il budget finisce, a restare fuori devono essere i cammini deboli e
// non quelli che vengono dopo in ordine di chiave.
func TestGraphRecallSpendsItsBudgetOnTheStrongestPaths(t *testing.T) {
	db := newRecallTestDB(t)
	for i := 0; i < 6; i++ {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=seed:a to=mid:%d type=r weight=%.2f", i, 0.4+0.1*float64(i)), "SUCCESS")
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=mid:%d to=leaf:%d type=r", i, i), "SUCCESS")
	}
	resp := assertCommandPrefix(t, db, "GRAPH_RECALL seeds=seed:a hops=2 precision=0.01 budget=9 cache=off", "SUCCESS")
	payload := recallPayload(t, resp)
	if responseField(resp, "truncated") != "1" {
		t.Fatalf("the budget was meant to run out: %s", resp)
	}
	if _, ok := findAssociation(payload, "leaf:5"); !ok {
		t.Fatalf("the strongest path was dropped: %+v", payload.Associations)
	}
	if _, ok := findAssociation(payload, "leaf:0"); ok {
		t.Fatal("the weakest path was followed before stronger ones")
	}
}

// Una frase nomina più cose: il nodo che ne copre una per intero viene prima di
// quello che ne sfiora una sola parola, e non paga tutte le altre.
func TestGraphRecallResolvesEntitiesInsideAPhrase(t *testing.T) {
	db := newRecallTestDB(t)
	for _, cmd := range []string{
		"GRAPH_NODE_SET id=Aarhus_Airport",
		"GRAPH_NODE_SET id=Airport_Road_Station_North",
		"GRAPH_NODE_SET id=runway:length",
	} {
		assertCommandPrefix(t, db, cmd, "SUCCESS")
	}
	seeds := base64.StdEncoding.EncodeToString([]byte("the runway of Aarhus Airport is almost three thousand metres long"))
	payload := recallPayload(t, assertCommandPrefix(t, db, "GRAPH_RECALL seeds=base64:"+seeds+" expand=lexical hops=1 include_seeds=1 cache=off", "SUCCESS"))
	if len(payload.Seeds) != 1 || len(payload.Seeds[0].Matches) == 0 {
		t.Fatalf("a phrase must resolve to what it names: %+v", payload.Seeds)
	}
	best := payload.Seeds[0].Matches[0]
	if best.ID != "Aarhus_Airport" || best.Score < 0.5 {
		t.Fatalf("best match = %+v", payload.Seeds[0].Matches)
	}
}

// Stesso vicino non vuol dire stesso contesto: conta con quale relazione ci si
// arriva, e un vicino raro distingue più di quello che hanno tutti.
func TestGraphSimilarWeighsRelationAndRarity(t *testing.T) {
	db := newRecallTestDB(t)
	for _, cmd := range []string{
		"GRAPH_EDGE_SET from=ada to=italy type=born_in",
		"GRAPH_EDGE_SET from=bruno to=italy type=born_in",
		"GRAPH_EDGE_SET from=airport to=italy type=located_in",
		"GRAPH_EDGE_SET from=ada to=glassblowing type=practises",
		"GRAPH_EDGE_SET from=carla to=glassblowing type=practises",
	} {
		assertCommandPrefix(t, db, cmd, "SUCCESS")
	}
	for i := 0; i < 20; i++ {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=p%02d to=italy type=born_in", i), "SUCCESS")
	}
	var matches []graphSimilarMatch
	decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_SIMILAR id=ada by=context limit=40 precision=0.01", "SUCCESS"), &matches)
	score := make(map[string]float64)
	for _, match := range matches {
		score[match.ID] = match.Context
	}
	if !(score["carla"] > score["bruno"] && score["bruno"] > score["airport"] && score["airport"] > 0) {
		t.Fatalf("expected carla > bruno > airport, got carla=%v bruno=%v airport=%v", score["carla"], score["bruno"], score["airport"])
	}
}

// Aggiornare un arco tocca solo ciò che cambia: gli indici di proprietà seguono
// i valori nuovi, i vecchi spariscono, e chi rilegge vede l'ultima versione.
func TestGraphEdgeUpdateKeepsIndexesAndReadsCurrent(t *testing.T) {
	db := newRecallTestDB(t)
	props := func(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }
	set := func(weight float64, raw string) {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=a to=b type=r weight=%g props=%s", weight, props(raw)), "SUCCESS")
	}
	indexed := func() int {
		results, _, err := db.PairScanWithOptions([]byte(graphEdgeIndexPrefix), 100, nil, true)
		if err != nil {
			t.Fatal(err)
		}
		return len(results)
	}
	set(0.5, `{"colour":"red","size":"s"}`)
	if got := indexed(); got != 2 {
		t.Fatalf("indexed %d properties, want 2", got)
	}
	for _, step := range []struct {
		weight float64
		raw    string
		rows   int
	}{{0.6, `{"colour":"blue","size":"s"}`, 2}, {0.7, `{"size":"s"}`, 1}, {0.8, `{"size":"s","kind":"k"}`, 2}} {
		set(step.weight, step.raw)
		if got := indexed(); got != step.rows {
			t.Fatalf("after %s: %d index rows, want %d", step.raw, got, step.rows)
		}
		edge, found, err := db.graphGetEdge("a", "b", "r", true)
		if err != nil || !found || edge.Weight != step.weight {
			t.Fatalf("read %+v (%v, %v), want weight %g", edge, found, err, step.weight)
		}
	}
	// Senza props= le proprietà restano, indici compresi.
	assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=a to=b type=r weight=0.9", "SUCCESS")
	if got := indexed(); got != 2 {
		t.Fatalf("a weight-only update left %d index rows, want 2", got)
	}
}

func TestGraphSimilarDirectionalPeers(t *testing.T) {
	for _, stride := range []int{1, 2} {
		t.Run(fmt.Sprint(stride), func(t *testing.T) {
			db := newAdaptiveTestDB(t, stride, true, 4096)
			for _, spec := range []string{
				"from=a to=out type=r", "from=z to=out type=r", "from=z to=out type=s",
				"from=in to=a type=r", "from=in to=y type=r",
				"from=out to=wrong type=r", "from=wrong to=in type=r",
			} {
				assertCommandPrefix(t, db, "GRAPH_EDGE_SET "+spec, "SUCCESS")
			}
			// Il taglio prima dell'idratazione non deve preferire i primi
			// otto id se raggiungono il vicino con un'altra relazione.
			for i := 0; i < graphSimilarCandidateFactor; i++ {
				assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=b%d to=out type=s", i), "SUCCESS")
			}
			for _, tc := range []struct{ direction, want string }{{"out", "z"}, {"in", "y"}} {
				var matches []graphSimilarMatch
				decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_SIMILAR id=a by=context limit=1 direction="+tc.direction, "SUCCESS"), &matches)
				if len(matches) != 1 || matches[0].ID != tc.want || matches[0].SharedCount != 1 || matches[0].Context != 1 {
					t.Fatalf("%s: expected %s with one shared peer, got %+v", tc.direction, tc.want, matches)
				}
			}
		})
	}
}

func TestGraphSimilarRelationProfile(t *testing.T) {
	db := newRecallTestDB(t)
	for _, spec := range []string{
		"from=a to=rome type=home", "from=a to=red type=team",
		"from=other to=rome type=home", "from=blue to=other type=team",
		"from=peer to=rome type=home", "from=peer to=blue type=team",
		"from=unrelated to=milan type=home", "from=unrelated to=green type=team",
	} {
		assertCommandPrefix(t, db, "GRAPH_EDGE_SET "+spec, "SUCCESS")
	}
	var matches []graphSimilarMatch
	decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_SIMILAR id=a by=context", "SUCCESS"), &matches)
	if len(matches) != 2 || matches[0].ID != "peer" || matches[1].ID != "other" || matches[0].Context <= matches[1].Context {
		t.Fatalf("expected same-direction evidence to break the tie: %+v", matches)
	}
}

// Un nodo raggiunto per due strade dallo stesso seme vale più di uno raggiunto per
// una sola, a pari cammino migliore. Un giro che torna indietro non è una strada.
func TestGraphRecallReinforcesDistinctRoutes(t *testing.T) {
	db := newRecallTestDB(t)
	for _, spec := range []string{
		"from=seed to=m1", "from=seed to=m2", "from=seed to=m3",
		"from=m1 to=zz", "from=m2 to=zz", "from=m3 to=aa", "from=m3 to=aa2", "from=aa to=tail",
	} {
		assertCommandPrefix(t, db, "GRAPH_EDGE_SET "+spec+" type=r", "SUCCESS")
	}
	ask := func(hops int) map[string]graphRecallAssociation {
		t.Helper()
		out := make(map[string]graphRecallAssociation)
		for _, item := range recallPayload(t, assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_RECALL seeds=seed hops=%d precision=0.01 cache=off", hops), "SUCCESS")).Associations {
			out[item.ID] = item
		}
		return out
	}
	two := ask(2)
	best := graphRecallDefaultDecay * graphRecallDefaultDecay
	if got := two["aa"].Score; got != graphRoundConfidence(best) {
		t.Fatalf("a single route must keep seed × decay × edge: %v, want %v", got, best)
	}
	want := graphRoundConfidence(best + (1-best)*graphRecallReinforcement*best)
	if got := two["zz"]; got.Score != want || got.Sources[0].Activation != graphRoundConfidence(best) {
		t.Fatalf("two routes: %+v, want score %v over activation %v", got, want, best)
	}
	// m3 → aa → m3 e m3 → aa → tail → aa tornano sui propri passi.
	deep := ask(4)
	for _, id := range []string{"aa", "aa2", "m3", "tail"} {
		if item := deep[id]; item.Score != item.Sources[0].Activation {
			t.Fatalf("%s was reinforced by its own echo: %+v", id, item)
		}
	}
	if got := ask(1)["m1"].Score; got != graphRoundConfidence(graphRecallDefaultDecay) {
		t.Fatalf("one hop must stay exact: %v", got)
	}
}

// Le correzioni ricordate valgono finché l'indice non cambia: una parola nuova, una
// frequenza diversa o un nodo cancellato si vedono subito.
func TestGraphTermRepairsFollowTheIndex(t *testing.T) {
	db := newRecallTestDB(t)
	first := func() string {
		t.Helper()
		matches, err := db.graphTermRepairs("elephnt")
		if err != nil {
			t.Fatal(err)
		}
		words := make([]string, len(matches))
		for i := range matches {
			words[i] = matches[i].Token
		}
		return strings.Join(words, ",")
	}
	if got := first(); got != "" {
		t.Fatalf("empty index repaired to %q", got)
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=animal:elephant", "SUCCESS")
	if got := first(); got != "elephant" {
		t.Fatalf("after insert: %q", got)
	}
	before, _ := db.graphTermRepairs("elephnt")
	assertCommandPrefix(t, db, "GRAPH_NODE_SET id=statue:elephant", "SUCCESS")
	after, _ := db.graphTermRepairs("elephnt")
	if before[0].Frequency == after[0].Frequency {
		t.Fatalf("stale frequency: %+v / %+v", before, after)
	}
	assertCommandPrefix(t, db, "GRAPH_NODE_DEL id=animal:elephant", "SUCCESS")
	assertCommandPrefix(t, db, "GRAPH_NODE_DEL id=statue:elephant", "SUCCESS")
	if got := first(); got != "" {
		t.Fatalf("after delete: %q", got)
	}
}
