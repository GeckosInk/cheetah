"""Graph encodings, recall bounds, and the batched merge."""

from __future__ import annotations

import base64
import json
import unittest

from cheetah_db import graph
from cheetah_db.client import CheetahError
from cheetah_db.protocol import parse_response

from .fakes import FakeConnection


class EncodingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = FakeConnection()

    def test_props_travel_base64_because_the_dialect_splits_on_whitespace(self) -> None:
        graph.set_node(self.conn, "term:rain", props={"gloss": "water falling"})
        line = self.conn.commands[-1]
        encoded = line.split("props=", 1)[1].split(" ")[0]
        self.assertEqual(
            json.loads(base64.b64decode(encoded).decode("utf-8")), {"gloss": "water falling"}
        )
        self.assertEqual(self.conn.server.nodes["term:rain"]["props"], {"gloss": "water falling"})

    def test_an_id_that_is_not_a_token_is_refused_rather_than_truncated(self) -> None:
        for bad in ("two words", "a,b", "  "):
            with self.assertRaises(CheetahError):
                graph.set_node(self.conn, bad)

    def test_labels_join_with_commas(self) -> None:
        graph.set_node(self.conn, "n:1", labels=["dbslm_term", "lexical"])
        self.assertIn("labels=dbslm_term,lexical", self.conn.commands[-1])

    def test_missing_node_reads_as_none_not_as_a_failure(self) -> None:
        self.assertIsNone(graph.get_node(self.conn, "n:absent"))

    def test_get_nodes_reads_many_records_in_one_command_per_chunk(self) -> None:
        graph.set_node(self.conn, "n:1", labels=["a"])
        graph.set_node(self.conn, "n:2", labels=["b"])
        sent = len(self.conn.commands)
        found = graph.get_nodes(self.conn, ["n:2", "n:absent", "n:1", "n:2"])
        self.assertEqual(list(found), ["n:2", "n:1"])
        self.assertEqual(found["n:1"]["labels"], ["a"])
        self.assertEqual(self.conn.commands[sent:], ["GRAPH_NODE_GET ids=n:2,n:absent,n:1"])
        many = [f"m:{index}" for index in range(graph.MAX_NODE_GET_IDS + 1)]
        sent = len(self.conn.commands)
        self.assertEqual(graph.get_nodes(self.conn, many), {})
        self.assertEqual(len(self.conn.commands) - sent, 2)
        with self.assertRaises(CheetahError):
            graph.get_nodes(self.conn, ["a,b"])

    def test_references_can_be_cleared_explicitly(self) -> None:
        graph.set_node(self.conn, "n:1", references=[{"id": "s1", "text": "A sentence."}])
        self.assertEqual(len(self.conn.server.nodes["n:1"]["references"]), 1)
        graph.set_node(self.conn, "n:1", references="-")
        self.assertEqual(self.conn.server.nodes["n:1"]["references"], [])

    def test_edge_batch_reports_the_server_accounting(self) -> None:
        result = graph.edge_set_batch(
            self.conn,
            [{"from": "a", "to": "b"}, {"from": "a", "to": "c"}],
            type="evokes",
        )
        self.assertEqual(result["requested"], 2)
        self.assertEqual(result["applied"], 2)
        self.assertIn("type=evokes", self.conn.commands[-1])

    def test_suggest_sends_its_options_and_fills_in_defaults(self) -> None:
        proposal = {"type": "lives", "direction": "out", "id": "rome", "score": 0.4, "support": 2, "peers": ["a"]}
        payload = base64.b64encode(json.dumps([proposal]).encode()).decode()

        class Scripted:
            lines: list[str] = []
            reply = f"SUCCESS,command=GRAPH_SUGGEST,id=n:1,count=1,peers=3,truncated=1,payload={payload}"

            def send(self, line: str):
                self.lines.append(line)
                return parse_response(self.reply)

        conn = Scripted()
        found = graph.suggest(conn, "n:1", types=["lives", "works"], direction="both", limit=5, peers=8)
        self.assertEqual(
            conn.lines, ["GRAPH_SUGGEST id=n:1 types=lives,works direction=both limit=5 peers=8"]
        )
        self.assertEqual(
            found,
            {"suggestions": [{**proposal, "existing": 0, "labels": []}], "peers": 3, "truncated": True},
        )
        conn.reply = "ERROR,invalid_peers"
        with self.assertRaises(CheetahError):
            graph.suggest(conn, "n:1")

    def test_degree_of_an_unwritten_node_is_zero(self) -> None:
        self.assertEqual(graph.degree(self.conn, "n:absent")["degree"], 0)

    def test_relational_query_preserves_literal_whitespace_and_grouped_payload(self) -> None:
        clause = "MATCH (id='a')-[:knows]->(*) JOIN (to)-[:works_at]->(*) WHERE edge.props.name <> 'two  spaces' GROUP BY join1.to.id RETURN groups"
        groups = [{"key": {"join1.to.id": "org"}, "count": 2, "weight_sum": 1.5}]
        payload = base64.b64encode(json.dumps(groups).encode()).decode()
        lines = []

        class Connection:
            def send(self, line):
                lines.append(line)
                return parse_response(f"SUCCESS,return=groups,matches=1,next_cursor=*,payload={payload}")

        result = graph.query(Connection(), clause)
        self.assertEqual(lines, [f"GRAPH_QUERY {clause}"])
        self.assertEqual(result["return"], "groups")
        self.assertEqual(result["payload"], groups)
        for separator in ("\n", "\r"):
            with self.assertRaises(CheetahError):
                graph.query(Connection(), f"MATCH{separator}(id='a')")


    def test_query_exposes_completion_and_bound_selection(self) -> None:
        clause = "MATCH (id='a')-[:t]->(*) JOIN (to)-[:u]->(*) WHERE from.id != @join1.to.id RETURN DISTINCT join1.to.id AS value LIMIT 1"
        lines = []

        class Connection:
            def send(self, line):
                lines.append(line)
                payload = base64.b64encode(b'[{"value":"c"}]').decode()
                return parse_response(f"SUCCESS,return=values,matches=1,next_cursor=base64:opaque,complete=false,payload={payload}")

        result = graph.query(Connection(), clause)
        self.assertEqual(lines, [f"GRAPH_QUERY {clause}"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["cursor"], "base64:opaque")
        self.assertEqual(result["payload"], [{"value": "c"}])


class RecallTests(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = FakeConnection()

    def test_bounds_are_clamped_to_the_server_maxima(self) -> None:
        graph.recall(self.conn, ["a"], hops=99, branch_limit=99999, budget=10**9)
        line = self.conn.commands[-1]
        self.assertIn(f"hops={graph.MAX_RECALL_HOPS}", line)
        self.assertIn(f"branch_limit={graph.MAX_RECALL_BRANCH}", line)
        self.assertIn(f"budget={graph.MAX_RECALL_BUDGET}", line)

    def test_spaced_seeds_travel_base64_prefixed(self) -> None:
        graph.recall(self.conn, ["heavy rain", "storm"])
        seeds = self.conn.commands[-1].split("seeds=", 1)[1].split(" ")[0]
        self.assertTrue(seeds.startswith("base64:"))
        decoded = base64.b64decode(seeds[len("base64:") :]).decode("utf-8")
        self.assertEqual(decoded, "heavy rain,storm")

    def test_references_ask_for_seed_nodes_so_their_sentences_hydrate(self) -> None:
        result = graph.recall(self.conn, ["a"], references=True, reference_limit=4, include_seeds=True)
        line = self.conn.commands[-1]
        self.assertIn("references=1", line)
        self.assertIn("reference_limit=4", line)
        self.assertIn("include_seeds=1", line)
        self.assertEqual(result["decay"], 0.55)
        self.assertEqual(result["cache_decay"], 1.1)
        self.assertEqual(result["decay_relations"], 2)
        self.assertEqual(result["decay_profile"], "abcd")

    def test_expansion_is_spelled_by_name(self) -> None:
        for value, spelled in ((True, "all"), (False, "exact"), ("lexical,learned", "lexical,learned")):
            graph.recall(self.conn, ["a"], expand=value, phrases=True)
            self.assertIn(f"expand={spelled} phrases=1", self.conn.commands[-1])

    def test_learned_words_travel_as_one_json_token(self) -> None:
        lines: list[str] = []

        class Connection:
            def send(self, line):
                lines.append(line)
                if " learn " in line:
                    return parse_response("SUCCESS,requested=2,applied=2,words=3,failed=0")
                return parse_response("ERROR,not_found")

        conn = Connection()
        result = graph.learn_words(conn, {"dog": ["dog", "cane"], "pig": {"guinea pig": 2}}, add=True)
        self.assertEqual((result["applied"], result["words"], result["errors"]), (2, 3, []))
        encoded = lines[0].split("items=", 1)[1].split(" ")[0]
        self.assertEqual(
            json.loads(base64.b64decode(encoded)),
            [
                {"concept": "dog", "words": ["dog", "cane"]},
                {"concept": "pig", "words": [{"word": "guinea pig", "weight": 2}]},
            ],
        )
        self.assertTrue(lines[0].endswith(" mode=add"))
        self.assertIsNone(graph.learned_words(conn, word="guinea pig"))
        self.assertEqual(lines[-1], "GRAPH_WORDS get word=x" + b"guinea pig".hex())
        self.assertEqual(graph.forget_words(conn, concept="dog"), 0)
        self.assertEqual(lines[-1], "DEL graph_words concept=dog")
        with self.assertRaises(CheetahError):
            graph.forget_words(conn)

    def test_term_index_exposes_weighted_vocabulary_statistics(self) -> None:
        result = graph.term_index(self.conn)
        self.assertTrue(result["weighted"])
        self.assertEqual(result["tokens"], 8)
        self.assertEqual(result["trigrams"], 31)
        self.assertEqual(result["nodes"], 6)

    def test_detached_recall_is_retrieved_and_decoded_by_job_id(self) -> None:
        job_id = graph.recall_async(self.conn, ["heavy rain"], hops=2)
        submitted = next(command for command in self.conn.commands if command.startswith("JOB submit"))
        encoded = submitted.split("command=", 1)[1]
        recall_line = base64.b64decode(encoded).decode("utf-8")
        self.assertTrue(recall_line.startswith("GRAPH_RECALL "))
        self.assertNotIn(" budget=", recall_line)

        result = graph.fetch_recall(self.conn, job_id)
        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result["job_id"], job_id)
        self.assertEqual(result["associations"][0]["id"], "hit:heavy rain")

    def test_more_than_the_seed_cap_is_refused_by_recall_and_batched_by_recall_batched(self) -> None:
        seeds = [f"s{index}" for index in range(graph.MAX_RECALL_SEEDS + 5)]
        with self.assertRaises(CheetahError):
            graph.recall(self.conn, seeds)
        merged = graph.recall_batched(self.conn, seeds)
        self.assertEqual(len(merged), len(seeds))
        recall_calls = [c for c in self.conn.commands if c.startswith("GRAPH_RECALL")]
        self.assertEqual(len(recall_calls), 2)

    def test_batched_scores_combine_with_the_same_noisy_or_the_server_uses(self) -> None:
        conn = FakeConnection()
        payload = base64.b64encode(
            json.dumps(
                {
                    "seeds": [],
                    "associations": [
                        {
                            "id": "hit",
                            "score": 0.5,
                            "source_count": 1,
                            "sources": [{"seed": "a", "activation": 0.5}],
                        }
                    ],
                }
            ).encode("utf-8")
        ).decode("ascii")
        conn.server._do_graph_recall = lambda rest: f"SUCCESS,count=1,payload={payload}"  # type: ignore[assignment]
        merged = graph.recall_batched(conn, [f"s{index}" for index in range(40)])
        # 1 - (1-0.5)(1-0.5) = 0.75 across the two batches, source counts summed.
        self.assertAlmostEqual(merged[0]["score"], 0.75)
        self.assertEqual(merged[0]["source_count"], 2)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
