package main

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

// "equìvoco" come la scrive un file system di macOS: i e accento separati.
const decomposedEquivoco = "equi\u0300voco"

func TestTextWordsAndFold(t *testing.T) {
	words := map[string][]string{
		"Un equìvoco!":                 {"un", "equìvoco"},
		"UN " + decomposedEquivoco:     {"un", "equìvoco"},
		"EQUÌVOCO":                     {"equìvoco"},
		"equi\u00advoco":               {"equivoco"}, // trattino facoltativo
		"हिन्दी भाषा":                  {"हिन्दी", "भाषा"},
		"\u30ab\u3099 \u30ac":          {"ガ", "ガ"},
		"東京、大阪":                        {"東京", "大阪"},
		"👍 — …":                        nil,
		"snake_case l'altro perché-no": {"snake", "case", "l", "altro", "perché", "no"},
	}
	for raw, want := range words {
		if got := textWords(raw); len(got)+len(want) > 0 && !reflect.DeepEqual(got, want) {
			t.Errorf("textWords(%q) = %q, want %q", raw, got, want)
		}
	}
	same := [][2]string{
		{"equìvoco", "equivoco"}, {"perché", "perche"}, {"schön", "schon"},
		{"straße", "strasse"}, {"łódź", "lodz"}, {"οδός", "οδοσ"},
	}
	for _, pair := range same {
		if textFold(pair[0]) != textFold(pair[1]) {
			t.Errorf("%q and %q must fold together: %q, %q", pair[0], pair[1], textFold(pair[0]), textFold(pair[1]))
		}
	}
	// Qui il segno fa un'altra lettera, non un accento.
	for _, pair := range [][2]string{{"й", "и"}, {"が", "か"}, {"हिन्दी", "हनद"}} {
		if textFold(pair[0]) == textFold(pair[1]) {
			t.Errorf("%q and %q must stay apart, both fold to %q", pair[0], pair[1], textFold(pair[0]))
		}
	}
	for limit := 0; limit <= 12; limit++ {
		clipped := textClip("città東京", limit)
		if len(clipped) > limit || !utf8.ValidString(clipped) || !strings.HasPrefix("città東京", clipped) {
			t.Errorf("textClip at %d = %q", limit, clipped)
		}
	}
}

func recallSeed(t *testing.T, db *Database, seed string) (string, float64) {
	t.Helper()
	payload := recallPayload(t, mustCommand(t, db, "GRAPH_RECALL seeds="+seed+" expand=lexical cache=off"))
	if len(payload.Seeds) != 1 || len(payload.Seeds[0].Matches) == 0 {
		return "", 0
	}
	best := payload.Seeds[0].Matches[0]
	return best.ID, best.Score
}

func TestGraphRecallFindsAccentedSpellings(t *testing.T) {
	for _, stride := range []int{1, 2} {
		db, err := NewDatabase("unicode", t.TempDir(), nil, DatabaseConfig{
			PairIndexBytes: stride, AdaptivePairIndex: true, PackedPairNodes: true, PayloadCacheEntries: 64, PayloadCacheBytes: 1 << 20,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		mustCommand(t, db, "GRAPH_NODE_SET id=n1 labels=equìvoco")
		mustCommand(t, db, "GRAPH_NODE_SET id=n2 labels=schon")
		mustCommand(t, db, "GRAPH_NODE_SET id=n3 labels=schön")
		check := func(stage string) {
			t.Helper()
			id, exact := recallSeed(t, db, "equìvoco")
			if id != "n1" {
				t.Fatalf("stride %d, %s: exact spelling resolved to %q", stride, stage, id)
			}
			if id, score := recallSeed(t, db, decomposedEquivoco); id != "n1" || score != exact {
				t.Fatalf("stride %d, %s: decomposed spelling gave %q %.3f, want n1 %.3f", stride, stage, id, score, exact)
			}
			if id, score := recallSeed(t, db, "EQUIVOCO"); id != "n1" || score >= exact {
				t.Fatalf("stride %d, %s: plain spelling gave %q %.3f, want n1 below %.3f", stride, stage, id, score, exact)
			}
			// La grafia esatta viene prima dell'altra.
			if id, _ := recallSeed(t, db, "schön"); id != "n3" {
				t.Fatalf("stride %d, %s: schön resolved to %q", stride, stage, id)
			}
			if id, _ := recallSeed(t, db, "schon"); id != "n2" {
				t.Fatalf("stride %d, %s: schon resolved to %q", stride, stage, id)
			}
		}
		check("written")
		mustCommand(t, db, "GRAPH_TERM_INDEX action=drop")
		mustCommand(t, db, "GRAPH_TERM_INDEX action=rebuild")
		check("rebuilt")
		mustCommand(t, db, "GRAPH_NODE_DEL id=n1")
		if spellings, err := db.graphTermSpellings("equivoco"); err != nil || len(spellings) != 0 {
			t.Fatalf("stride %d: spelling rows left after delete: %q %v", stride, spellings, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGraphWordsAcceptAccentedSpellings(t *testing.T) {
	db := newRecallTestDB(t)
	mustCommand(t, db, "GRAPH_NODE_SET id=n1 labels=misunderstanding")
	mustCommand(t, db, "GRAPH_WORDS learn concept=c words=equìvoco,misunderstanding")
	for _, seed := range []string{"equìvoco", "equivoco", decomposedEquivoco} {
		payload := recallPayload(t, mustCommand(t, db, "GRAPH_RECALL seeds="+seed+" cache=off"))
		if len(payload.Seeds) != 1 || len(payload.Seeds[0].Matches) == 0 || payload.Seeds[0].Matches[0].ID != "n1" {
			t.Fatalf("%q did not reach n1: %+v", seed, payload)
		}
	}

	// La parola insegnata senza accento, i nodi con.
	mustCommand(t, db, "GRAPH_NODE_SET id=n2 labels=città")
	mustCommand(t, db, "GRAPH_WORDS learn concept=d words=citta,town")
	payload := recallPayload(t, mustCommand(t, db, "GRAPH_RECALL seeds=town cache=off"))
	if len(payload.Seeds) != 1 || len(payload.Seeds[0].Matches) == 0 || payload.Seeds[0].Matches[0].ID != "n2" {
		t.Fatalf("town did not reach the accented node: %+v", payload)
	}

	compare := func(text, with string) float64 {
		t.Helper()
		results, err := db.graphWordsCompare(text, []string{with})
		if err != nil {
			t.Fatal(err)
		}
		return results[0].Score
	}
	if score := compare("equìvoco", decomposedEquivoco); score != 1 {
		t.Fatalf("same word in two normal forms scored %v", score)
	}
	if score := compare("equìvoco", "equivoco"); score < textSpellingWeight || score >= 1 {
		t.Fatalf("missing accent scored %v", score)
	}

	folds := func() int {
		t.Helper()
		result, err := db.PairSummaryWithOptions([]byte(graphWordsFoldPrefix), 0, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		return int(result.TerminalCount)
	}
	if folds() != 1 {
		t.Fatalf("want one spelling row, got %d", folds())
	}
	mustCommand(t, db, "DEL graph_words word=equìvoco")
	if folds() != 0 {
		t.Fatalf("spelling row survived its word")
	}
}

func TestProtocolKeepsUnicodeSpacesAndNames(t *testing.T) {
	db := newRecallTestDB(t)
	// Lo spazio ideografico è contenuto; solo quelli ASCII separano.
	payload := "東京\u3000"
	resp := mustCommand(t, db, "INSERT "+payload)
	key := resp[strings.Index(resp, "key=")+4:]
	if got := mustCommand(t, db, "READ "+strings.SplitN(key, ",", 2)[0]); !strings.HasSuffix(got, "value="+payload) {
		t.Fatalf("trailing U+3000 lost: %q", got)
	}
	mustCommand(t, db, "GRAPH_NODE_SET id=a\u00a0b")
	assertCommandPrefix(t, db, "GRAPH_NODE_GET id=a\u00a0b", "SUCCESS")

	props := base64.StdEncoding.EncodeToString([]byte(`{"qualità":"città"}`))
	mustCommand(t, db, "GRAPH_EDGE_SET from=x to=y type=è props="+props)
	for _, where := range []string{`edge.props.qualità = 'città'`, `edge.props.qualità = 'citt\xc3\xa0'`} {
		resp := mustCommand(t, db, "GRAPH_QUERY MATCH (id='x')-[:è]->(*) WHERE "+where+" RETURN edges")
		if !strings.Contains(resp, "matches=1") {
			t.Fatalf("%s: %s", where, resp)
		}
	}

	assertCommandPrefix(t, db, "RECORD define table=città fields=qualità:string:16", "SUCCESS")
	assertCommandPrefix(t, db, "RECORD set table=città key=k qualita\u0300=più", "SUCCESS")
	row := mustCommand(t, db, "RECORD get table=citta\u0300 key=k")
	if !strings.HasPrefix(row, "SUCCESS") {
		t.Fatalf("decomposed table name not found: %s", row)
	}
	for _, name := range []string{"a/b", "..", "a\u2215\u0000", "a\u202eb", "\u0301x", "\xff"} {
		if textValidName(name, "_-") {
			t.Errorf("%q must not be a valid name", name)
		}
	}
	for _, name := range []string{"../città", "città/..", "..", ".discarded-città", "a\u202eb"} {
		if err := validateDatabaseName(name); err == nil {
			t.Errorf("database name %q must be refused", name)
		}
	}
	if err := validateDatabaseName("città"); err != nil {
		t.Errorf("città must be a valid database name: %v", err)
	}
}

func TestPredictionTableNamesStayApart(t *testing.T) {
	db := newRecallTestDB(t)
	mustCommand(t, db, "PREDICT_SET table=città key=k value=a prob=0.5")
	assertCommandPrefix(t, db, "PREDICT_QUERY table=citta\u0300 key=k", "SUCCESS")
	if resp, _ := db.ExecuteCommand("PREDICT_QUERY table=cittè key=k"); strings.HasPrefix(resp, "SUCCESS") {
		t.Fatalf("cittè answered with the rows of città: %s", resp)
	}

	// Una tabella scritta con la regola di prima resta raggiungibile.
	mustCommand(t, db, "PREDICT_SET table=per_ key=k value=a prob=0.5")
	assertCommandPrefix(t, db, "PREDICT_QUERY table=però key=k", "SUCCESS")
}
