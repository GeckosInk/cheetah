// graph_suggest.go
//
// GRAPH_SUGGEST — i fatti che un nodo probabilmente ha e che il grafo non dice.
//
// I nodi che si comportano come lui (gli stessi di GRAPH_SIMILAR by=context)
// votano con i propri archi: ogni `tipo → nodo` che loro hanno e lui no è una
// proposta, e più simili la sostengono più vale. È una proposta e basta: niente
// viene scritto, e chi chiede decide se farne un arco e con quale confidence.
package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

const (
	graphSuggestDefaultLimit = 10
	// Quanti simili votano. Con 8 mancano proposte giuste, con 100 non se ne
	// guadagnano: vedi TestGraphSuggestHeldOutFacts.
	graphSuggestDefaultPeers = 32
	graphSuggestMaxPeers     = 256
	// Quanti sostenitori vengono mostrati per proposta; `support` li conta tutti.
	graphSuggestPeerSample = 5
)

type graphSuggestion struct {
	Type      string   `json:"type"`
	Direction string   `json:"direction"`
	ID        string   `json:"id"`
	Score     float64  `json:"score"`
	Support   int      `json:"support"`
	Peers     []string `json:"peers"`
	// Existing conta gli archi di questo tipo e verso che il nodo ha già: per
	// una relazione che ammette un valore solo la proposta è in conflitto.
	Existing int      `json:"existing,omitempty"`
	Labels   []string `json:"labels,omitempty"`
}

func (db *Database) handleGraphSuggest(args string) (string, error) {
	params := parseKeyValueArgs(args)
	nodeID := graphNormalizeID(params["id"])
	if nodeID == "" {
		return "ERROR,graph_suggest_requires_id", nil
	}
	direction := strings.ToLower(strings.TrimSpace(params["direction"]))
	switch direction {
	case "":
		direction = "out"
	case "out", "in", "both":
	default:
		return "ERROR,invalid_direction", nil
	}
	precision := 0.0
	if raw := strings.TrimSpace(params["precision"]); raw != "" {
		value, _, err := graphParseConfidenceToken(raw)
		if err != nil {
			return fmt.Sprintf("ERROR,invalid_precision:%v", err), nil
		}
		precision = value
	}
	limit, peers := graphSuggestDefaultLimit, graphSuggestDefaultPeers
	branch, budget := graphRecallDefaultBranch, graphRecallDefaultBudget
	for _, option := range []struct {
		name    string
		target  *int
		ceiling int
	}{
		{"limit", &limit, graphNormalizeLimit(int(^uint(0) >> 1))},
		{"peers", &peers, graphSuggestMaxPeers},
		{"branch_limit", &branch, graphRecallMaxBranch},
		{"budget", &budget, graphRecallMaxBudget},
	} {
		raw := strings.TrimSpace(params[option.name])
		if raw == "" {
			continue
		}
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			return "ERROR,invalid_" + option.name, nil
		}
		*option.target = min(parsed, option.ceiling)
	}
	rawTypes := params["type"]
	if strings.TrimSpace(rawTypes) == "" {
		rawTypes = params["types"]
	}

	suggestions, voters, truncated, err := db.graphSuggestFacts(
		nodeID, direction, graphParseTypeList(rawTypes), precision, limit, peers, branch, budget)
	if err != nil {
		return "", err
	}
	payload, err := graphEncodeJSON(suggestions)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		"SUCCESS,command=GRAPH_SUGGEST,id=%s,count=%d,peers=%d,truncated=%d,payload=%s",
		nodeID, len(suggestions), voters, boolToInt(truncated), payload,
	), nil
}

func (db *Database) graphSuggestFacts(
	nodeID string,
	direction string,
	types map[string]struct{},
	precision float64,
	limit int,
	peers int,
	branch int,
	budget int,
) ([]graphSuggestion, int, bool, error) {
	// La somiglianza guarda tutto il vicinato: filtro e verso valgono solo per
	// ciò che si propone, altrimenti chiedere il luogo di nascita cercherebbe
	// simili solo fra chi condivide quello.
	opts := graphRecallOptions{
		Limit:       peers,
		Direction:   "both",
		BranchLimit: branch,
		Budget:      budget,
		SeedLimit:   graphRecallDefaultSeedLimit,
		Expand:      graphRecallExpansion{Exact: true},
	}
	type fact struct{ direction, edgeType, id string }
	type relation struct{ direction, edgeType string }
	own, err := db.graphRecallLinks(nodeID, &opts)
	if err != nil {
		return nil, 0, false, err
	}
	known := make(map[fact]struct{}, len(own))
	existing := make(map[relation]int)
	for i := range own {
		link := &own[i]
		known[fact{link.Direction, link.Edge.Type, link.Peer}] = struct{}{}
		existing[relation{link.Direction, link.Edge.Type}]++
	}
	similar, truncated, err := db.graphSimilarMatches(nodeID, &opts, true, false)
	if err != nil {
		return nil, 0, false, err
	}

	// I simili arrivano dal più forte, quindi i primi sostenitori sono i
	// migliori e il prodotto si accumula sempre nello stesso ordine.
	proposals := make(map[fact]*graphSuggestion)
	for i := range similar {
		peer := &similar[i]
		for j := range peer.links {
			link := &peer.links[j]
			if link.Peer == nodeID || (direction != "both" && link.Direction != direction) {
				continue
			}
			if _, wanted := types[link.Edge.Type]; len(types) > 0 && !wanted {
				continue
			}
			candidate := fact{link.Direction, link.Edge.Type, link.Peer}
			if _, has := known[candidate]; has {
				continue
			}
			vote := peer.Score * graphRecallAffinity(&link.Edge)
			if vote <= 0 {
				continue
			}
			proposal := proposals[candidate]
			if proposal == nil {
				proposal = &graphSuggestion{
					Type: candidate.edgeType, Direction: candidate.direction, ID: candidate.id,
					Existing: existing[relation{candidate.direction, candidate.edgeType}],
				}
				proposals[candidate] = proposal
			}
			proposal.Score += (1 - proposal.Score) * vote
			proposal.Support++
			if len(proposal.Peers) < graphSuggestPeerSample {
				proposal.Peers = append(proposal.Peers, peer.ID)
			}
		}
	}

	out := make([]graphSuggestion, 0, len(proposals))
	for _, proposal := range proposals {
		if proposal.Score >= precision {
			out = append(out, *proposal)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		left, right := &out[i], &out[j]
		if left.Score != right.Score {
			return left.Score > right.Score
		}
		if left.Type != right.Type {
			return left.Type < right.Type
		}
		if left.ID != right.ID {
			return left.ID < right.ID
		}
		return left.Direction < right.Direction
	})
	if len(out) > limit {
		out = out[:limit]
	}
	for i := range out {
		out[i].Score = graphRoundConfidence(out[i].Score)
		out[i].Labels = db.graphNodeLabels(out[i].ID)
	}
	return out, len(similar), truncated, nil
}
