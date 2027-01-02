package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Misura insieme velocità e *qualità* del grafo su dati veri: le triple WebNLG
// in studies/datasets/web_nlg diventano archi, e le voci di validation — mai
// caricate — dicono quali entità appartengono davvero allo stesso contesto.
//
// Senza la seconda metà un'ottimizzazione che rende la recall più veloce e
// meno pertinente sembrerebbe un miglioramento.
//
//	CHEETAHDB_GRAPH_BENCH=1 go test -run TestGraphQualityBenchmark -count=1 -v ./src
//
// CHEETAHDB_GRAPH_BENCH_STRIDE (1|2) sceglie lo stride,
// CHEETAHDB_GRAPH_BENCH_SYNTH i nodi del grafo sintetico a legge di potenza.

type qualityTriple struct{ From, Type, To string }

type qualityEntry struct {
	Triples []qualityTriple
	Text    string
}

func loadQualityEntries(t testing.TB, split string) []qualityEntry {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "studies", "datasets", "web_nlg", split+".json"))
	if err != nil {
		t.Skipf("webnlg dataset not available: %v", err)
	}
	var doc struct {
		Values []struct {
			Input  []string `json:"input"`
			Target []string `json:"target"`
		} `json:"values"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode %s: %v", split, err)
	}
	out := make([]qualityEntry, 0, len(doc.Values))
	for _, value := range doc.Values {
		entry := qualityEntry{}
		if len(value.Target) > 0 {
			entry.Text = value.Target[0]
		}
		for _, line := range value.Input {
			parts := strings.SplitN(line, " | ", 3)
			if len(parts) != 3 {
				continue
			}
			entry.Triples = append(entry.Triples, qualityTriple{
				From: strings.TrimSpace(parts[0]),
				Type: strings.TrimSpace(parts[1]),
				To:   strings.TrimSpace(parts[2]),
			})
		}
		out = append(out, entry)
	}
	return out
}

func qualityBenchDatabase(t testing.TB, stride int) (*Database, string) {
	t.Helper()
	cfg := defaultConfig()
	cfg.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.DatabaseDefaults.PairIndexBytes = stride
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		t.Fatalf("engine: %v", err)
	}
	t.Cleanup(func() { engine.Close() })
	db, err := engine.GetDatabase("quality")
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	return db, db.Path()
}

func qualityExec(t testing.TB, db *Database, line string) string {
	t.Helper()
	resp, err := db.ExecuteCommand(line)
	if err != nil || !strings.HasPrefix(resp, "SUCCESS") {
		t.Fatalf("%.120s -> %.200s (%v)", line, resp, err)
	}
	return resp
}

func qualityWriteEdges(t testing.TB, db *Database, items []map[string]any) {
	t.Helper()
	const batch = 256
	for start := 0; start < len(items); start += batch {
		end := min(start+batch, len(items))
		raw, _ := json.Marshal(items[start:end])
		qualityExec(t, db, "GRAPH_EDGE_SET_BATCH items="+base64.StdEncoding.EncodeToString(raw))
	}
}

func qualityDiskUsage(root string) (files int, bytes int64) {
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			files++
			bytes += info.Size()
		}
		return nil
	})
	return files, bytes
}

func qualityPercentile(samples []time.Duration, q float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[min(len(sorted)-1, int(q*float64(len(sorted))))]
}

// qualityRanking accumula le metriche di ordinamento contro un insieme atteso.
type qualityRanking struct {
	queries              int
	recall10, ndcg10     float64
	recall30, reciprocal float64
	elapsed              []time.Duration
	truncated            int
}

func (r *qualityRanking) add(ranked []string, want map[string]bool, elapsed time.Duration) {
	r.queries++
	r.elapsed = append(r.elapsed, elapsed)
	hits10, hits30, dcg := 0, 0, 0.0
	first := 0
	for i, id := range ranked {
		if !want[id] {
			continue
		}
		if first == 0 {
			first = i + 1
		}
		if i < 10 {
			hits10++
			dcg += 1 / math.Log2(float64(i)+2)
		}
		if i < 30 {
			hits30++
		}
	}
	ideal := 0.0
	for i := 0; i < min(10, len(want)); i++ {
		ideal += 1 / math.Log2(float64(i)+2)
	}
	r.recall10 += float64(hits10) / float64(len(want))
	r.recall30 += float64(hits30) / float64(len(want))
	r.ndcg10 += dcg / ideal
	if first > 0 {
		r.reciprocal += 1 / float64(first)
	}
}

func (r *qualityRanking) String() string {
	n := math.Max(1, float64(r.queries))
	return fmt.Sprintf("queries=%d recall@10=%.4f recall@30=%.4f ndcg@10=%.4f mrr=%.4f truncated=%d p50=%s p95=%s",
		r.queries, r.recall10/n, r.recall30/n, r.ndcg10/n, r.reciprocal/n, r.truncated,
		qualityPercentile(r.elapsed, 0.50), qualityPercentile(r.elapsed, 0.95))
}

func qualityRecall(t testing.TB, db *Database, line string) ([]string, bool, time.Duration) {
	t.Helper()
	start := time.Now()
	resp := qualityExec(t, db, line)
	elapsed := time.Since(start)
	payload := decodeQualityPayload[graphRecallPayload](t, resp)
	ids := make([]string, 0, len(payload.Associations))
	for _, association := range payload.Associations {
		ids = append(ids, association.ID)
	}
	return ids, strings.Contains(resp, ",truncated=1,"), elapsed
}

func decodeQualityPayload[T any](t testing.TB, resp string) T {
	t.Helper()
	var out T
	_, encoded, ok := strings.Cut(resp, "payload=")
	if !ok {
		t.Fatalf("no payload in %.200s", resp)
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("payload: %v", err)
	}
	return out
}

func TestGraphQualityBenchmark(t *testing.T) {
	if os.Getenv("CHEETAHDB_GRAPH_BENCH") != "1" {
		t.Skip("set CHEETAHDB_GRAPH_BENCH=1 to run")
	}
	stride := 2
	if raw := os.Getenv("CHEETAHDB_GRAPH_BENCH_STRIDE"); raw == "1" {
		stride = 1
	}
	t.Run("webnlg", func(t *testing.T) { runWebNLGQuality(t, stride) })
	t.Run("synthetic", func(t *testing.T) { runSyntheticGraphLoad(t, stride) })
}

func runWebNLGQuality(t *testing.T, stride int) {
	train := loadQualityEntries(t, "train")
	db, path := qualityBenchDatabase(t, stride)

	facts := make(map[qualityTriple]bool)
	nodes := make(map[string]bool)
	var items []map[string]any
	for _, entry := range train {
		for _, triple := range entry.Triples {
			if facts[triple] {
				continue
			}
			facts[triple] = true
			nodes[triple.From], nodes[triple.To] = true, true
			items = append(items, map[string]any{"from": triple.From, "to": triple.To, "type": triple.Type})
		}
	}
	start := time.Now()
	qualityWriteEdges(t, db, items)
	load := time.Since(start)
	files, size := qualityDiskUsage(path)
	t.Logf("load stride=%d nodes=%d edges=%d elapsed=%s edges/s=%.0f files=%d apparent=%.1fMiB",
		stride, len(nodes), len(items), load.Round(time.Millisecond), float64(len(items))/load.Seconds(), files, float64(size)/(1<<20))

	// Contesto: da due entità di una voce mai vista, ritrovare le altre.
	pair := &qualityRanking{}
	// Testo: dalla sola frase, ritrovare tutte le entità di cui parla.
	text := &qualityRanking{}
	for _, split := range []string{"validation", "test"} {
		for _, entry := range loadQualityEntries(t, split) {
			var entities []string
			seen := make(map[string]bool)
			for _, triple := range entry.Triples {
				for _, id := range []string{triple.From, triple.To} {
					if nodes[id] && !seen[id] {
						seen[id] = true
						entities = append(entities, id)
					}
				}
			}
			if len(entities) >= 4 && !strings.ContainsAny(entities[0]+entities[len(entities)-1], ",") {
				seeds := []string{entities[0], entities[len(entities)-1]}
				want := make(map[string]bool)
				for _, id := range entities[1 : len(entities)-1] {
					want[id] = true
				}
				ids, truncated, elapsed := qualityRecall(t, db, "GRAPH_RECALL seeds=base64:"+
					base64.StdEncoding.EncodeToString([]byte(strings.Join(seeds, ",")))+
					" expand=exact hops=2 precision=0.01 limit=64 cache=off")
				if truncated {
					pair.truncated++
				}
				pair.add(ids, want, elapsed)
			}
			if len(entities) >= 2 && entry.Text != "" {
				want := make(map[string]bool)
				for _, id := range entities {
					want[id] = true
				}
				ids, truncated, elapsed := qualityRecall(t, db, "GRAPH_RECALL seeds=base64:"+
					base64.StdEncoding.EncodeToString([]byte(entry.Text))+
					" expand=lexical hops=2 precision=0.01 limit=64 cache=off include_seeds=1")
				if truncated {
					text.truncated++
				}
				text.add(ids, want, elapsed)
			}
		}
	}
	// Correlazioni apprese: tre passate a due hop allenano la cache, poi le
	// stesse domande a un hop solo dicono quanto di ciò che era lontano le
	// scorciatoie hanno reso raggiungibile.
	const learnedQueries = 200
	warm, cold := &qualityRanking{}, &qualityRanking{}
	ask := func(entities []string, hops int, cache string) ([]string, bool, time.Duration) {
		return qualityRecall(t, db, "GRAPH_RECALL seeds=base64:"+
			base64.StdEncoding.EncodeToString([]byte(entities[0]+","+entities[len(entities)-1]))+
			fmt.Sprintf(" expand=exact hops=%d precision=0.01 limit=64 cache=%s", hops, cache))
	}
	var asked [][]string
	for _, entry := range loadQualityEntries(t, "validation") {
		var entities []string
		seen := make(map[string]bool)
		for _, triple := range entry.Triples {
			for _, id := range []string{triple.From, triple.To} {
				if nodes[id] && !seen[id] {
					seen[id] = true
					entities = append(entities, id)
				}
			}
		}
		if len(entities) >= 4 && len(asked) < learnedQueries && !strings.ContainsAny(entities[0]+entities[len(entities)-1], ",") {
			asked = append(asked, entities)
		}
	}
	var training []time.Duration
	for pass := 0; pass < 3; pass++ {
		for _, entities := range asked {
			_, _, elapsed := ask(entities, 2, "on")
			training = append(training, elapsed)
		}
	}
	for _, entities := range asked {
		want := make(map[string]bool)
		for _, id := range entities[1 : len(entities)-1] {
			want[id] = true
		}
		ids, _, elapsed := ask(entities, 1, "off")
		cold.add(ids, want, elapsed)
		ids, _, elapsed = ask(entities, 1, "on")
		warm.add(ids, want, elapsed)
	}
	t.Logf("learned training p50=%s p95=%s", qualityPercentile(training, 0.5), qualityPercentile(training, 0.95))
	t.Logf("learned cold %s", cold)
	t.Logf("learned warm %s", warm)
	t.Logf("context %s", pair)
	t.Logf("text    %s", text)

	// Somiglianza: due soggetti sono "dello stesso genere" se WebNLG li
	// descrive con gli stessi predicati; il grafo deve arrivarci dai vicini.
	profile := make(map[string]map[string]bool)
	for triple := range facts {
		if profile[triple.From] == nil {
			profile[triple.From] = make(map[string]bool)
		}
		profile[triple.From][triple.Type] = true
	}
	subjects := make([]string, 0, len(profile))
	for id, types := range profile {
		if len(types) >= 5 && !strings.ContainsAny(id, " \t") {
			subjects = append(subjects, id)
		}
	}
	sort.Strings(subjects)
	overlap, samples := 0.0, 0
	var elapsed []time.Duration
	for _, id := range subjects {
		start := time.Now()
		resp := qualityExec(t, db, "GRAPH_SIMILAR id="+id+" by=context limit=10")
		elapsed = append(elapsed, time.Since(start))
		for _, match := range decodeQualityPayload[[]graphSimilarMatch](t, resp) {
			shared, union := 0, len(profile[id])
			for relation := range profile[match.ID] {
				if profile[id][relation] {
					shared++
				} else {
					union++
				}
			}
			overlap += float64(shared) / float64(union)
			samples++
		}
	}
	t.Logf("similar queries=%d profile_overlap@10=%.4f p50=%s p95=%s", len(subjects),
		overlap/math.Max(1, float64(samples)), qualityPercentile(elapsed, 0.5), qualityPercentile(elapsed, 0.95))
}

// runSyntheticGraphLoad misura caricamento e lettura su un grafo più grande di
// WebNLG, con hub a legge di potenza e comunità note.
func runSyntheticGraphLoad(t *testing.T, stride int) {
	count := 20000
	if raw := os.Getenv("CHEETAHDB_GRAPH_BENCH_SYNTH"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			count = parsed
		}
	}
	if count <= 0 {
		t.Skip("synthetic graph disabled")
	}
	rng := rand.New(rand.NewSource(42))
	const community = 25
	hubs := max(4, count/1000)
	name := func(i int) string { return fmt.Sprintf("topic%05d:item%06d", i/community, i) }
	hub := func(i int) string { return fmt.Sprintf("hub:%04d", i) }
	var items []map[string]any
	for i := 0; i < count; i++ {
		base := i - i%community
		for k := 0; k < 3; k++ {
			items = append(items, map[string]any{"from": name(i), "to": name(min(count-1, base+rng.Intn(community))), "type": "related", "weight": 0.5 + rng.Float64()/2})
		}
		items = append(items, map[string]any{"from": name(i), "to": hub(rng.Intn(hubs)), "type": "kind", "weight": 0.9})
	}
	db, path := qualityBenchDatabase(t, stride)
	start := time.Now()
	const report = 8
	last := start
	for part := 0; part < report; part++ {
		qualityWriteEdges(t, db, items[part*len(items)/report:(part+1)*len(items)/report])
		now := time.Now()
		t.Logf("load part %d/%d %.0f edges/s", part+1, report, float64(len(items)/report)/now.Sub(last).Seconds())
		last = now
	}
	load := time.Since(start)
	files, size := qualityDiskUsage(path)
	t.Logf("load stride=%d nodes=%d edges=%d elapsed=%s edges/s=%.0f files=%d apparent=%.1fMiB",
		stride, count+hubs, len(items), load.Round(time.Millisecond), float64(len(items))/load.Seconds(), files, float64(size)/(1<<20))

	ranking := &qualityRanking{}
	for q := 0; q < 400; q++ {
		base := rng.Intn(count/community) * community
		seeds := []string{name(base + rng.Intn(community)), name(base + rng.Intn(community))}
		if seeds[0] == seeds[1] {
			continue
		}
		want := make(map[string]bool)
		for i := base; i < min(count, base+community); i++ {
			if id := name(i); id != seeds[0] && id != seeds[1] {
				want[id] = true
			}
		}
		ids, truncated, elapsed := qualityRecall(t, db, "GRAPH_RECALL seeds="+strings.Join(seeds, ",")+" expand=exact hops=2 precision=0.01 limit=64 cache=off")
		if truncated {
			ranking.truncated++
		}
		ranking.add(ids, want, elapsed)
	}
	t.Logf("community %s", ranking)

	var neighbours []time.Duration
	for q := 0; q < 2000; q++ {
		line := "GRAPH_NEIGHBORS id=" + name(rng.Intn(count)) + " limit=32"
		begin := time.Now()
		qualityExec(t, db, line)
		neighbours = append(neighbours, time.Since(begin))
	}
	t.Logf("neighbors p50=%s p95=%s", qualityPercentile(neighbours, 0.5), qualityPercentile(neighbours, 0.95))

	start = time.Now()
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	t.Logf("close elapsed=%s", time.Since(start).Round(time.Millisecond))
}

// La sovrapposizione dei tipi è anche un segnale dell'ordinamento. Per
// misurarne l'utilità nascondiamo un fatto per soggetto prima del caricamento:
// uno dei primi dieci vicini suggerisce proprio quel predicato e oggetto?
func TestGraphSimilarHeldOutFacts(t *testing.T) {
	if os.Getenv("CHEETAHDB_GRAPH_BENCH") != "1" {
		t.Skip("set CHEETAHDB_GRAPH_BENCH=1 to run")
	}
	bySubject := make(map[string][]qualityTriple)
	known := make(map[qualityTriple]bool)
	for _, entry := range loadQualityEntries(t, "train") {
		for _, fact := range entry.Triples {
			if !known[fact] {
				known[fact] = true
				bySubject[fact.From] = append(bySubject[fact.From], fact)
			}
		}
	}
	var subjects []string
	for id := range bySubject {
		subjects = append(subjects, id)
	}
	sort.Strings(subjects)
	rng := rand.New(rand.NewSource(42))
	var held []qualityTriple
	var items []map[string]any
	for _, id := range subjects {
		facts := bySubject[id]
		if len(facts) >= 4 && !strings.ContainsAny(id, " \t") {
			fact := facts[rng.Intn(len(facts))]
			delete(known, fact)
			held = append(held, fact)
		}
		for _, fact := range facts {
			if known[fact] {
				items = append(items, map[string]any{"from": id, "type": fact.Type, "to": fact.To})
			}
		}
	}
	db, _ := qualityBenchDatabase(t, 2)
	qualityWriteEdges(t, db, items)
	stated := make(map[[2]string]bool, len(known))
	for fact := range known {
		stated[[2]string{fact.Type, fact.To}] = true
	}
	// Un fatto che nessun altro soggetto ha non si può proporre: reachable dice
	// quanti dei nascosti sono alla portata.
	reachable, suggested, typed := 0, 0, 0
	proposed := func(fact qualityTriple, options string) int {
		resp := qualityExec(t, db, "GRAPH_SUGGEST id="+fact.From+" limit=10"+options)
		for _, item := range decodeQualityPayload[[]graphSuggestion](t, resp) {
			if item.Type == fact.Type && item.ID == fact.To {
				return 1
			}
		}
		return 0
	}
	hits := 0
	for _, fact := range held {
		if stated[[2]string{fact.Type, fact.To}] {
			reachable++
		}
		suggested += proposed(fact, "")
		typed += proposed(fact, " type="+fact.Type)
		resp := qualityExec(t, db, "GRAPH_SIMILAR id="+fact.From+" by=context limit=10")
		for _, match := range decodeQualityPayload[[]graphSimilarMatch](t, resp) {
			if known[qualityTriple{match.ID, fact.Type, fact.To}] {
				hits++
				break
			}
		}
	}
	t.Logf("similar held-out queries=%d hits@10=%d", len(held), hits)
	t.Logf("suggest held-out queries=%d reachable=%d hits@10=%d with_type@10=%d", len(held), reachable, suggested, typed)
}
