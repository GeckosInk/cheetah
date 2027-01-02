package main

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Un nodo riceve le proposte dai nodi che gli somigliano: quelle sostenute da più
// simili davanti, mai un fatto che ha già o che qualcuno ha escluso.
func TestGraphSuggestProposesWhatSimilarNodesHave(t *testing.T) {
	for _, stride := range []int{1, 2} {
		t.Run(fmt.Sprint(stride), func(t *testing.T) {
			db := newAdaptiveTestDB(t, stride, true, 4096)
			for _, spec := range []string{
				"from=ada to=math type=studies", "from=ada to=london type=lives",
				"from=bob to=math type=studies", "from=bob to=london type=lives", "from=bob to=uk type=citizen",
				"from=eve to=math type=studies", "from=eve to=paris type=lives", "from=eve to=uk type=citizen",
				"from=eve to=chess type=plays confidence=0",
				"from=club to=bob type=member", "from=far to=mars type=lives",
			} {
				assertCommandPrefix(t, db, "GRAPH_EDGE_SET "+spec, "SUCCESS")
			}
			assertCommandPrefix(t, db, "GRAPH_NODE_SET id=uk labels=country", "SUCCESS")
			ask := func(options string) []graphSuggestion {
				t.Helper()
				var out []graphSuggestion
				decodePayloadField(t, assertCommandPrefix(t, db, "GRAPH_SUGGEST id=ada "+options, "SUCCESS,command=GRAPH_SUGGEST,id=ada"), &out)
				return out
			}
			out := ask("")
			if len(out) != 2 {
				t.Fatalf("want citizen→uk and lives→paris, got %+v", out)
			}
			best := out[0]
			if best.Type != "citizen" || best.ID != "uk" || best.Direction != "out" || best.Support != 2 || best.Existing != 0 ||
				!reflect.DeepEqual(best.Peers, []string{"bob", "eve"}) || !reflect.DeepEqual(best.Labels, []string{"country"}) {
				t.Fatalf("unexpected best proposal: %+v", best)
			}
			if out[1].ID != "paris" || out[1].Existing != 1 || out[1].Score >= best.Score {
				t.Fatalf("a second home must rank below and report the one already known: %+v", out[1])
			}
			if again := ask(""); !reflect.DeepEqual(out, again) {
				t.Fatalf("same question, different answers: %+v / %+v", out, again)
			}
			if out = ask("type=lives"); len(out) != 1 || out[0].ID != "paris" {
				t.Fatalf("type filter: %+v", out)
			}
			if out = ask("direction=in"); len(out) != 1 || out[0].ID != "club" || out[0].Direction != "in" {
				t.Fatalf("incoming facts: %+v", out)
			}
			if out = ask("direction=both limit=1"); len(out) != 1 || out[0].ID != "uk" {
				t.Fatalf("limit: %+v", out)
			}
			if out = ask("precision=certain"); len(out) != 0 {
				t.Fatalf("precision: %+v", out)
			}
			// Proporre non scrive: il fatto non c'è finché nessuno lo aggiunge.
			assertCommandPrefix(t, db, "GRAPH_EDGE_GET from=ada to=uk type=citizen", "ERROR,")
			assertCommandPrefix(t, db, "GRAPH_EDGE_SET from=ada to=uk type=citizen confidence=possible", "SUCCESS")
			if out = ask("type=citizen"); len(out) != 0 {
				t.Fatalf("a known fact was proposed again: %+v", out)
			}
		})
	}
}

func TestGraphSuggestBoundsAndErrors(t *testing.T) {
	db := newRecallTestDB(t)
	for i := 0; i < 12; i++ {
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=n%02d to=hub type=r", i), "SUCCESS")
		assertCommandPrefix(t, db, fmt.Sprintf("GRAPH_EDGE_SET from=n%02d to=x%02d type=s", i, i), "SUCCESS")
	}
	if resp := assertCommandPrefix(t, db, "GRAPH_SUGGEST id=n00 peers=3", "SUCCESS"); !strings.Contains(resp, ",count=3,peers=3,") {
		t.Fatalf("peers= must bound the voters: %s", resp)
	}
	if resp := assertCommandPrefix(t, db, "GRAPH_SUGGEST id=n00 budget=4", "SUCCESS"); !strings.Contains(resp, ",truncated=1,") {
		t.Fatalf("an exhausted budget must be declared: %s", resp)
	}
	assertCommandPrefix(t, db, "GRAPH_SUGGEST id=nobody", "SUCCESS,command=GRAPH_SUGGEST,id=nobody,count=0,peers=0,truncated=0,")
	for options, want := range map[string]string{
		"":                       "ERROR,graph_suggest_requires_id",
		"id=n00 direction=up":    "ERROR,invalid_direction",
		"id=n00 limit=0":         "ERROR,invalid_limit",
		"id=n00 peers=x":         "ERROR,invalid_peers",
		"id=n00 branch_limit=-1": "ERROR,invalid_branch_limit",
		"id=n00 budget=no":       "ERROR,invalid_budget",
		"id=n00 precision=often": "ERROR,invalid_precision",
	} {
		assertCommandPrefix(t, db, strings.TrimSpace("GRAPH_SUGGEST "+options), want)
	}
}
