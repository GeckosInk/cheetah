"""Typed access to Cheetah's graph, query and associative-recall commands.

The authority for every format here is this repository's handbook
(``AGENTS.md``) and the ``ExecuteCommand`` switch — this module only spells the
commands, it does not restate their semantics.

Four encoding rules the family imposes, and why each one matters here:

  1. ``GRAPH_*`` speaks ``key=value`` tokens split on **whitespace**
     (``src/database.go`` → ``parseKeyValueArgs`` uses ``strings.Fields``), so no
     value may contain a space. Anything free-form — props, references, batch
     items — travels base64. A sentence is the common case.
  2. The split is on the **first** ``=`` (``strings.Cut``), so base64 padding is
     safe inside a value.
  3. Ids are single tokens. A caller that mints ids from free text must slug
     them first; :func:`normalize_id` rejects a value that would be silently
     truncated rather than sending half an id.
  4. ``GRAPH_RECALL`` accepts at most 32 seeds per call (``graphRecallMaxSeeds``)
     and clamps ``hops``/``branch_limit``/``budget``/``reference_limit`` to its
     own maxima. Callers with more seeds must batch and merge, which is what
     :func:`recall_batched` does.
"""

from __future__ import annotations

import base64
from typing import Any, Iterable, Mapping, Sequence

from . import jobs as job_ops
from .client import CheetahError
from .protocol import (
    encode_argument,
    Response,
    build_key_value_command,
    encode_json_argument,
    join_csv,
    numeric_field,
)

__all__ = [
    "MAX_RECALL_BRANCH",
    "MAX_RECALL_BUDGET",
    "MAX_RECALL_HOPS",
    "MAX_RECALL_REFERENCES",
    "MAX_RECALL_SEEDS",
    "ambiguity_get",
    "ambiguity_resolve",
    "ambiguity_set",
    "await_recall",
    "degree",
    "delete_edge",
    "delete_node",
    "edge_set_batch",
    "encode_json_argument",
    "fetch_recall",
    "get_edge",
    "get_node",
    "get_nodes",
    "neighbor_types",
    "neighbors",
    "normalize_id",
    "query",
    "recall",
    "recall_async",
    "recall_batched",
    "set_edge",
    "set_node",
    "similar",
    "suggest",
    "term_index",
    "learn_words",
    "learned_words",
    "word_stats",
    "forget_words",
]

#: Server-side caps, mirrored from ``src/graph_recall.go``. Requests above them
#: are clamped by the server; clamping here keeps the intent visible client-side.
MAX_RECALL_SEEDS = 32
MAX_RECALL_HOPS = 6
MAX_RECALL_BRANCH = 1024
MAX_RECALL_BUDGET = 262144
MAX_RECALL_REFERENCES = 256
#: Most ids one ``GRAPH_NODE_GET ids=…`` reads (``graphNodeGetMaxIDs`` in ``src/graph.go``).
MAX_NODE_GET_IDS = 256


def normalize_id(value: Any) -> str:
    """A graph id as a single protocol token, or a raised error.

    Truncating is never right: a node written under half its id is a node the
    caller can neither find nor delete, and nothing about the response says so.
    """
    text = str(value or "").strip()
    if not text:
        raise CheetahError("cheetah graph id must not be empty")
    if any(character.isspace() for character in text) or "," in text:
        raise CheetahError(
            f"cheetah graph id must be a single token without commas: {text!r}"
        )
    return text


def _send(conn: Any, command: str, fields: Mapping[str, Any], what: str) -> Response:
    response = conn.send(build_key_value_command(command, fields))
    if not response.ok:
        raise CheetahError(f"cheetah {what} failed: {response.reason}", command=command, response=response)
    return response


def _props(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return encode_json_argument(value)


# --------------------------------------------------------------------------- #
# Writing what is the case
# --------------------------------------------------------------------------- #
def set_node(
    conn: Any,
    node_id: str,
    *,
    labels: Iterable[str] | str | None = None,
    props: Any = None,
    references: Sequence[Mapping[str, Any]] | str | None = None,
) -> Response:
    """Upsert one node. Omitted fields keep whatever is stored.

    ``references`` **replaces** the stored sentence list — there is no
    server-side merge — and ``references='-'`` clears it. A caller extending
    provenance across runs must read the stored list back with :func:`get_node`
    and write the union.
    """
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "labels": join_csv(labels),
        "props": _props(props),
    }
    if references is not None:
        fields["references"] = references if isinstance(references, str) else encode_json_argument(references)
    return _send(conn, "GRAPH_NODE_SET", fields, f"GRAPH_NODE_SET {node_id}")


def get_node(conn: Any, node_id: str) -> Any:
    """One node record, or ``None`` when nothing was ever written about it.

    ``ERROR,node_not_found`` is an answer, not a failure.
    """
    response = conn.send(build_key_value_command("GRAPH_NODE_GET", {"id": normalize_id(node_id)}))
    if response.ok:
        return response.payload()
    if response.error and "not_found" in response.error:
        return None
    raise CheetahError(f"cheetah GRAPH_NODE_GET {node_id} failed: {response.reason}", response=response)


def get_nodes(conn: Any, node_ids: Iterable[str]) -> dict[str, Any]:
    """Node records by id for every id that was ever written; absent ids are left out.

    One ``GRAPH_NODE_GET ids=…`` per :data:`MAX_NODE_GET_IDS` distinct ids, so
    hydrating a neighbour list costs one round trip instead of one per node.
    The result keeps the order of first appearance in ``node_ids``.
    """
    ids = list(dict.fromkeys(normalize_id(node_id) for node_id in node_ids))
    found: dict[str, Any] = {}
    for start in range(0, len(ids), MAX_NODE_GET_IDS):
        chunk = ids[start : start + MAX_NODE_GET_IDS]
        response = _send(conn, "GRAPH_NODE_GET", {"ids": ",".join(chunk)}, "GRAPH_NODE_GET ids")
        payload = response.payload() or {}
        for record in payload.get("nodes") or ():
            found[record["id"]] = record
    return {node_id: found[node_id] for node_id in ids if node_id in found}


def delete_node(conn: Any, node_id: str, *, cascade: bool = False) -> bool:
    """Forget an entity. Without ``cascade`` its incident edges are left dangling."""
    fields: dict[str, Any] = {"node": normalize_id(node_id)}
    if cascade:
        fields["cascade"] = 1
    response = conn.send(build_key_value_command("DEL graph", fields))
    if response.ok:
        return True
    if response.error and "not_found" in response.error:
        return False
    raise CheetahError(f"cheetah DEL graph {node_id} failed: {response.reason}", response=response)


def set_edge(
    conn: Any,
    *,
    from_id: str,
    to_id: str,
    edge_type: str | None = None,
    weight: float | None = None,
    directed: bool | None = None,
    confidence: Any = None,
    modality: str | None = None,
    ambiguity: str | None = None,
    props: Any = None,
    autocreate: bool | None = None,
) -> Response:
    """Upsert one relation, identified by ``(from, to, type, directed)``."""
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "to": normalize_id(to_id),
        "type": edge_type,
        "weight": weight,
        "directed": None if directed is None else int(bool(directed)),
        "confidence": confidence,
        "modality": modality,
        "ambiguity": ambiguity,
        "props": _props(props),
        "autocreate": None if autocreate is None else int(bool(autocreate)),
    }
    return _send(conn, "GRAPH_EDGE_SET", fields, f"GRAPH_EDGE_SET {from_id}->{to_id}")


def edge_set_batch(
    conn: Any,
    items: Sequence[Mapping[str, Any]],
    *,
    continue_on_error: bool = True,
    **defaults: Any,
) -> dict[str, int]:
    """Upsert many edges in one round trip; ``defaults`` fill the shared fields.

    Returns the server's own accounting, ``applied`` included: a batch that
    reports fewer applied than requested has silently dropped edges, and a
    caller that ignores the difference builds an index with holes in it.
    """
    if not items:
        return {"requested": 0, "applied": 0, "created": 0, "updated": 0, "failed": 0}
    fields: dict[str, Any] = {
        "items": encode_json_argument(list(items)),
        "continue_on_error": 1 if continue_on_error else 0,
    }
    for key, value in defaults.items():
        if key == "props":
            value = _props(value)
        if value is not None:
            fields[key] = value
    response = _send(
        conn, "GRAPH_EDGE_SET_BATCH", fields, f"GRAPH_EDGE_SET_BATCH of {len(items)}"
    )
    return {
        "requested": int(numeric_field(response.fields, "requested", len(items)) or 0),
        "applied": int(numeric_field(response.fields, "applied", 0) or 0),
        "created": int(numeric_field(response.fields, "created", 0) or 0),
        "updated": int(numeric_field(response.fields, "updated", 0) or 0),
        "failed": int(numeric_field(response.fields, "failed", 0) or 0),
    }


def delete_edge(
    conn: Any,
    *,
    from_id: str,
    to_id: str,
    edge_type: str | None = None,
    directed: bool | None = None,
) -> bool:
    """Forget a relation.

    Different from writing ``confidence=ruled_out``, which keeps it on record as
    excluded and still answerable.
    """
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "to": normalize_id(to_id),
        "type": edge_type,
        "directed": None if directed is None else int(bool(directed)),
    }
    response = conn.send(build_key_value_command("DEL graph", fields))
    if response.ok:
        return True
    if response.error and "not_found" in response.error:
        return False
    raise CheetahError(
        f"cheetah DEL graph {from_id}->{to_id} failed: {response.reason}", response=response
    )


# --------------------------------------------------------------------------- #
# Calling it back
# --------------------------------------------------------------------------- #
def get_edge(
    conn: Any,
    *,
    from_id: str,
    to_id: str,
    edge_type: str | None = None,
    directed: bool | None = None,
) -> Any:
    """One edge record addressed by its identifying tuple, or ``None``."""
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "to": normalize_id(to_id),
        "type": edge_type,
        "directed": None if directed is None else int(bool(directed)),
    }
    response = conn.send(build_key_value_command("GRAPH_EDGE_GET", fields))
    if response.ok:
        return response.payload()
    if response.error and "not_found" in response.error:
        return None
    raise CheetahError(f"cheetah GRAPH_EDGE_GET failed: {response.reason}", response=response)


def neighbors(
    conn: Any,
    node_id: str,
    *,
    direction: str = "out",
    edge_type: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
) -> tuple[list[Any], str | None]:
    """A page of edge records around a node, plus the resumption cursor."""
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "direction": direction,
        "type": edge_type,
        "limit": limit,
        "cursor": cursor,
    }
    response = conn.send(build_key_value_command("GRAPH_NEIGHBORS", fields))
    if not response.ok:
        if response.error and "not_found" in response.error:
            return [], None
        raise CheetahError(f"cheetah GRAPH_NEIGHBORS {node_id} failed: {response.reason}", response=response)
    payload = response.payload() or []
    return list(payload), response.cursor()


def degree(
    conn: Any,
    node_id: str,
    *,
    direction: str = "out",
    edge_type: str | None = None,
    weighted: bool = False,
) -> dict[str, float]:
    """How many edges a node carries, and how heavy.

    The cheapest question in the family — no edge record is hydrated — which is
    what makes it usable as a per-seed stop-word test at query time.
    """
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "direction": direction,
        "type": edge_type,
        "weighted": 1 if weighted else 0,
    }
    response = conn.send(build_key_value_command("GRAPH_DEGREE", fields))
    if not response.ok:
        # A node nobody has written yet is a legitimate answer of zero.
        if response.error and "not_found" in response.error:
            return {"degree": 0, "weighted": 0.0}
        raise CheetahError(f"cheetah GRAPH_DEGREE {node_id} failed: {response.reason}", response=response)
    return {
        "degree": int(numeric_field(response.fields, "degree", 0) or 0),
        "weighted": float(numeric_field(response.fields, "weighted_degree", 0) or 0),
    }


def neighbor_types(
    conn: Any,
    node_id: str,
    *,
    direction: str = "out",
    limit: int | None = None,
    cursor: str | None = None,
    weighted: bool = False,
) -> tuple[list[Any], str | None]:
    """``[{type,count,weighted}]`` without hydrating a single edge.

    The fast probe before deciding what to hydrate.
    """
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "direction": direction,
        "limit": limit,
        "cursor": cursor,
        "weighted": 1 if weighted else 0,
    }
    response = conn.send(build_key_value_command("GRAPH_NEIGHBOR_TYPES", fields))
    if not response.ok:
        if response.error and "not_found" in response.error:
            return [], None
        raise CheetahError(
            f"cheetah GRAPH_NEIGHBOR_TYPES {node_id} failed: {response.reason}", response=response
        )
    return list(response.payload() or []), response.cursor()


def query(conn: Any, clause: str) -> dict[str, Any]:
    """``GRAPH_QUERY`` — the clause dialect, passed through verbatim.

    Supports bound comparisons, resumable JOINs, aliased/distinct selection,
    exact aggregates, INCLUDE / EXCLUDE and GROUP BY. The left node must be
    ID-anchored so execution stays index-backed. The server validates the clause; a
    client-side parser would only drift from it.
    """
    text = str(clause).strip()
    if not text:
        raise CheetahError("cheetah GRAPH_QUERY requires a clause")
    if "\n" in text or "\r" in text:
        raise CheetahError("cheetah GRAPH_QUERY requires one line")
    response = conn.send(f"GRAPH_QUERY {text}")
    if not response.ok:
        raise CheetahError(f"cheetah GRAPH_QUERY failed: {response.reason}", response=response)
    result = {
        "return": response.field_value("return", ""),
        "matches": int(numeric_field(response.fields, "matches", 0) or 0),
        "payload": response.payload(),
        "cursor": response.cursor(),
    }
    if "complete" in response.fields:
        result["complete"] = response.field_value("complete") == "true"
    return result


def recall(
    conn: Any,
    seeds: Sequence[str],
    *,
    hops: int = 1,
    decay: float = 1.0,
    precision: float = 0.05,
    direction: str = "out",
    edge_type: str | None = None,
    limit: int = 64,
    branch_limit: int = 1024,
    budget: int = 65536,
    min_sources: int = 1,
    expand: bool | str | None = None,
    phrases: bool = False,
    references: bool = False,
    reference_limit: int | None = None,
    include_seeds: bool = False,
) -> dict[str, Any]:
    """Spread activation from every seed at once and return what they co-activate.

    ``associations[].source_count`` is how many of the seeds reached that node
    and ``score`` is the noisy-OR of their activations — which is exactly the
    question "given these observations, what do they have in common?".

    ``references=True`` also hydrates the stored sentences. Ask for
    ``include_seeds`` with it: a seed node is otherwise excluded from its own
    answer, so the node the turn is *about* never returns its own provenance.

    ``expand`` is ``True`` (all), ``False`` (exact ids only) or a list such as
    ``"lexical,learned"``. ``phrases=True`` reads the seeds as consecutive words
    of one text, so a phrase taught by :func:`learn_words` is found even when
    the caller already split it.
    """
    seed_list = [str(seed).strip() for seed in seeds if str(seed).strip()]
    if not seed_list:
        return {"seeds": [], "associations": [], "truncated": False, "response": None}
    if len(seed_list) > MAX_RECALL_SEEDS:
        raise CheetahError(
            f"GRAPH_RECALL accepts at most {MAX_RECALL_SEEDS} seeds, got {len(seed_list)}; "
            "use recall_batched"
        )
    fields = _recall_fields(
        seed_list,
        hops=hops,
        decay=decay,
        precision=precision,
        direction=direction,
        edge_type=edge_type,
        limit=limit,
        branch_limit=branch_limit,
        budget=budget,
        min_sources=min_sources,
        expand=expand,
        phrases=phrases,
        references=references,
        reference_limit=reference_limit,
        include_seeds=include_seeds,
    )
    response = _send(
        conn, "GRAPH_RECALL", fields, f"GRAPH_RECALL over {len(seed_list)} seeds"
    )
    return _recall_result(response)


def _recall_fields(
    seed_list: Sequence[str],
    *,
    hops: int,
    decay: float,
    precision: float,
    direction: str,
    edge_type: str | None,
    limit: int,
    branch_limit: int,
    budget: int | None,
    min_sources: int,
    expand: bool | str | None,
    phrases: bool,
    references: bool,
    reference_limit: int | None,
    include_seeds: bool,
) -> dict[str, Any]:
    fields: dict[str, Any] = {
        "seeds": _encode_seeds(seed_list),
        "hops": max(1, min(int(hops), MAX_RECALL_HOPS)),
        "decay": _precision(decay),
        "precision": _precision(precision),
        "direction": direction,
        "type": edge_type,
        "limit": limit,
        "branch_limit": max(1, min(int(branch_limit), MAX_RECALL_BRANCH)),
        "budget": None if budget is None else max(1, min(int(budget), MAX_RECALL_BUDGET)),
        "min_sources": min_sources,
    }
    if expand is not None:
        # The server names the expansions; it has no 1/0 spelling.
        fields["expand"] = expand if isinstance(expand, str) else ("all" if expand else "exact")
    if phrases:
        fields["phrases"] = 1
    if references:
        fields["references"] = 1
        if reference_limit is not None:
            fields["reference_limit"] = max(1, min(int(reference_limit), MAX_RECALL_REFERENCES))
    if include_seeds:
        fields["include_seeds"] = 1
    return fields


def _recall_result(response: Response, job_id: str | None = None) -> dict[str, Any]:
    payload = response.payload() or {}
    result = {
        "seeds": payload.get("seeds") or [],
        "associations": payload.get("associations") or [],
        "truncated": (numeric_field(response.fields, "truncated", 0) or 0) > 0,
        "decay": numeric_field(response.fields, "decay", 0) or 0,
        "cache_decay": numeric_field(response.fields, "cache_decay", 1) or 1,
        "decay_relations": numeric_field(response.fields, "decay_relations", 0) or 0,
        "decay_profile": response.field_value("decay_profile"),
        "response": response,
    }
    resolved_job_id = response.field_value("job", job_id)
    if resolved_job_id:
        result["job_id"] = resolved_job_id
    return result


def recall_async(
    conn: Any,
    seeds: Sequence[str],
    *,
    hops: int = 1,
    decay: float = 1.0,
    precision: float = 0.05,
    direction: str = "out",
    edge_type: str | None = None,
    limit: int = 64,
    branch_limit: int = 1024,
    budget: int | None = None,
    min_sources: int = 1,
    expand: bool | str | None = None,
    phrases: bool = False,
    references: bool = False,
    reference_limit: int | None = None,
    include_seeds: bool = False,
) -> str:
    """Detach one recall and return its ``graph_recall_<n>`` id.

    When ``budget`` is omitted the server assigns the maximum bounded async
    sweep; passing a value keeps that explicit limit.
    """
    seed_list = [str(seed).strip() for seed in seeds if str(seed).strip()]
    if not seed_list:
        raise CheetahError("cheetah GRAPH_RECALL requires at least one seed")
    if len(seed_list) > MAX_RECALL_SEEDS:
        raise CheetahError(
            f"GRAPH_RECALL accepts at most {MAX_RECALL_SEEDS} seeds, got {len(seed_list)}"
        )
    fields = _recall_fields(
        seed_list,
        hops=hops,
        decay=decay,
        precision=precision,
        direction=direction,
        edge_type=edge_type,
        limit=limit,
        branch_limit=branch_limit,
        budget=budget,
        min_sources=min_sources,
        expand=expand,
        phrases=phrases,
        references=references,
        reference_limit=reference_limit,
        include_seeds=include_seeds,
    )
    command = build_key_value_command("GRAPH_RECALL", fields)
    return job_ops.submit(conn, command)


def fetch_recall(conn: Any, job_id: str) -> dict[str, Any] | None:
    """Retrieve and decode a detached recall by id, or ``None`` while running."""
    response = job_ops.fetch(conn, job_id)
    return None if response is None else _recall_result(response, job_id)


def await_recall(conn: Any, job_id: str, **options: Any) -> dict[str, Any]:
    """Poll a detached recall by id and decode its terminal result."""
    return _recall_result(job_ops.await_job(conn, job_id, **options), job_id)


def _encode_seeds(seeds: Sequence[str]) -> str:
    """``seeds=`` as one whitespace-free token.

    Free-text seeds legitimately contain spaces, and the whole argument list is
    split on whitespace, so a spaced seed list travels as
    ``base64:<b64 of the comma-joined list>`` — the spelling
    ``graphParseRecallSeeds`` decodes before splitting on commas. A seed's own
    commas are turned into spaces first: they are the list separator, so a seed
    containing one cannot survive as a single seed either way.
    """
    cleaned = [" ".join(str(seed).replace(",", " ").split()) for seed in seeds]
    joined = ",".join(seed for seed in cleaned if seed)
    if any(character.isspace() for character in joined):
        return "base64:" + base64.b64encode(joined.encode("utf-8")).decode("ascii")
    return joined


def _precision(value: float | str) -> str:
    if isinstance(value, str):
        return value
    return f"{float(value):.6f}".rstrip("0").rstrip(".") or "0"


def recall_batched(conn: Any, seeds: Sequence[str], **options: Any) -> list[dict[str, Any]]:
    """:func:`recall` over any number of seeds.

    Scores are combined with a noisy-OR across batches, which is the same rule
    the server uses to combine seeds *inside* one batch — so splitting 40 seeds
    into two calls ranks the same way as one impossible call of 40 would.
    ``source_count`` sums instead, because the batches are disjoint sets of
    seeds.

    ``sources`` — **which** seeds reached each hit, with how much activation —
    is kept rather than collapsed. It is the only part of the answer a caller
    can reweight: the server has no way to know that some seeds are far more
    telling than others.
    """
    unique = list(dict.fromkeys(str(seed).strip() for seed in seeds if str(seed).strip()))
    merged: dict[str, dict[str, Any]] = {}
    for start in range(0, len(unique), MAX_RECALL_SEEDS):
        batch = unique[start : start + MAX_RECALL_SEEDS]
        for association in recall(conn, batch, **options)["associations"]:
            node_id = str(association.get("id") or "")
            if not node_id:
                continue
            current = merged.setdefault(
                node_id,
                {"id": node_id, "score": 0.0, "source_count": 0, "sources": {}, "references": []},
            )
            score = float(association.get("score") or 0.0)
            current["score"] = 1 - (1 - current["score"]) * (1 - score)
            current["source_count"] += int(association.get("source_count") or 0)
            for source in association.get("sources") or ():
                seed = str(source.get("seed") or "")
                activation = float(source.get("activation") or 0.0)
                current["sources"][seed] = max(current["sources"].get(seed, 0.0), activation)
            for reference in association.get("references") or ():
                current["references"].append(reference)
    return sorted(
        merged.values(), key=lambda entry: (entry["score"], entry["source_count"]), reverse=True
    )


def similar(
    conn: Any,
    node_id: str,
    *,
    by: str = "all",
    limit: int | None = None,
    precision: float | None = None,
) -> list[Any]:
    """"What else behaves like this?" — same neighbours, or same words in the id.

    No edge between the two nodes is required.
    """
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "by": by,
        "limit": limit,
        "precision": None if precision is None else _precision(precision),
    }
    response = conn.send(build_key_value_command("GRAPH_SIMILAR", fields))
    if not response.ok:
        if response.error and "not_found" in response.error:
            return []
        raise CheetahError(f"cheetah GRAPH_SIMILAR {node_id} failed: {response.reason}", response=response)
    return list(response.payload() or [])


def suggest(
    conn: Any,
    node_id: str,
    *,
    types: Iterable[str] | None = None,
    direction: str | None = None,
    limit: int | None = None,
    peers: int | None = None,
    precision: float | str | None = None,
    budget: int | None = None,
) -> dict[str, Any]:
    """Facts ``node_id`` probably has and the graph does not state.

    They are the links its similar nodes have and it lacks, each with a ``score``, how many of
    those nodes ``support`` it and, in ``existing``, how many links of that relation the node has
    already. ``types`` filters what is proposed, never which nodes count as similar. Nothing is
    written: turning a proposal into an edge is the caller's decision.
    """
    fields: dict[str, Any] = {
        "id": normalize_id(node_id),
        "types": ",".join(types) if types else None,
        "direction": direction,
        "limit": limit,
        "peers": peers,
        "precision": None if precision is None else _precision(precision),
        "budget": budget,
    }
    response = conn.send(build_key_value_command("GRAPH_SUGGEST", fields))
    if not response.ok:
        raise CheetahError(f"cheetah GRAPH_SUGGEST {node_id} failed: {response.reason}", response=response)
    return {
        "suggestions": [{"existing": 0, "labels": [], **item} for item in response.payload() or []],
        "peers": response.int_field("peers"),
        "truncated": response.int_field("truncated") > 0,
    }


def term_index(
    conn: Any,
    *,
    action: str = "stats",
    limit: int | None = None,
    cursor: str | None = None,
) -> dict[str, Any]:
    """Maintenance of the derived lexical index free-text seeds resolve through.

    It is never authoritative: exact ids and synonym edges keep working without
    it, and ``rebuild`` is resumable through ``next_cursor``.
    """
    fields: dict[str, Any] = {"action": action, "limit": limit, "cursor": cursor}
    response = _send(conn, "GRAPH_TERM_INDEX", fields, f"GRAPH_TERM_INDEX {action}")
    return {
        "entries": response.int_field("entries"),
        "enabled": response.bool_field("enabled", True),
        "weighted": response.bool_field("weighted", False),
        "tokens": response.int_field("tokens"),
        "trigrams": response.int_field("trigrams"),
        "nodes": response.int_field("nodes"),
        "terms": response.int_field("terms"),
        "removed": response.int_field("removed"),
        "cursor": response.cursor(),
        "response": response,
    }


# --------------------------------------------------------------------------- #
# Learned words: spellings that mean the same thing, in any language
# --------------------------------------------------------------------------- #
def learn_words(
    conn: Any,
    concepts: Mapping[str, Sequence[str] | Mapping[str, float]],
    *,
    add: bool = False,
    continue_on_error: bool = False,
) -> dict[str, Any]:
    """Teach which words name the same concept; recall then follows any of them.

    ``concepts`` maps a concept id to its words, or to ``{word: weight}`` when
    some words mean it more often than others. A lesson only adds: words the
    concept already had stay. Repeating it changes nothing unless ``add=True``,
    which counts it as one more observation.

    Teach *every* sense a word has, not just the useful one: how strongly two
    words are associated falls with the senses they do not share.
    """
    if not concepts:
        return {"requested": 0, "applied": 0, "words": 0, "failed": 0, "errors": []}
    items = [
        {
            "concept": concept,
            "words": [{"word": word, "weight": weight} for word, weight in words.items()]
            if isinstance(words, Mapping)
            else list(words),
        }
        for concept, words in concepts.items()
    ]
    return _teach(conn, items, add=add, continue_on_error=continue_on_error)


def describe_words(conn: Any, words: Mapping[str, Mapping[str, float]]) -> dict[str, Any]:
    """Teach what concerns one word alone: ``{word: {"other": 2.5, "importance": 0.15}}``.

    ``other`` is the weight of the senses it has and no taught concept covers,
    a short way to say it is ambiguous. ``importance`` (0 to 1, default 1) is
    how much it counts in :func:`compare_texts`: little for "the" and "of".
    """
    if not words:
        return {"requested": 0, "applied": 0, "words": 0, "failed": 0, "errors": []}
    return _teach(conn, [{"word": word, **traits} for word, traits in words.items()])


def compare_texts(conn: Any, text: str, others: Sequence[str]) -> list[dict[str, float]]:
    """How much ``text`` says the same as each of ``others``, in their order.

    Every word looks for itself, or for a learned synonym or translation, in the
    other text. ``score`` is the mean of ``covers`` (the share of ``text`` the
    other one repeats) and ``covered`` (the reverse). Up to 256 texts of 512
    words; they need not be in the graph.
    """
    fields = {"text": encode_argument(text), "with": encode_json_argument(list(others))}
    response = conn.send(build_key_value_command("GRAPH_WORDS compare", fields))
    if not response.ok:
        raise CheetahError(f"cheetah GRAPH_WORDS compare failed: {response.reason}", response=response)
    return response.payload()


def _teach(
    conn: Any, items: list[dict[str, Any]], *, add: bool = False, continue_on_error: bool = False
) -> dict[str, Any]:
    fields = {
        "items": encode_json_argument(items),
        "mode": "add" if add else None,
        "continue_on_error": 1 if continue_on_error else None,
    }
    line = build_key_value_command("GRAPH_WORDS learn", fields)
    response = conn.send(line)
    if not response.ok:
        raise CheetahError(f"cheetah GRAPH_WORDS learn failed: {response.reason}", response=response)
    return {
        "requested": response.int_field("requested"),
        "applied": response.int_field("applied"),
        "words": response.int_field("words"),
        "failed": response.int_field("failed"),
        "errors": response.payload() or [],
    }


def learned_words(
    conn: Any, *, word: str | None = None, concept: str | None = None, limit: int | None = None
) -> dict[str, Any] | None:
    """What was learned about one word or one concept, or ``None``.

    For a word: its ``concepts`` and its ``associates``, strongest first, each
    with ``strength`` and whether any node holds it (``indexed``). For a
    concept: its ``words``.
    """
    fields = {**_word_selector(word, concept), "limit": limit}
    response = conn.send(build_key_value_command("GRAPH_WORDS get", fields))
    if not response.ok:
        if response.error == "not_found":
            return None
        raise CheetahError(f"cheetah GRAPH_WORDS get failed: {response.reason}", response=response)
    return response.payload()


def word_stats(conn: Any) -> dict[str, int]:
    """How many concepts and distinct words the database has learned."""
    response = conn.send("GRAPH_WORDS stats")
    if not response.ok:
        raise CheetahError(f"cheetah GRAPH_WORDS stats failed: {response.reason}", response=response)
    return {"concepts": response.int_field("concepts"), "words": response.int_field("words")}


def forget_words(
    conn: Any, *, word: str | None = None, concept: str | None = None, everything: bool = False
) -> int:
    """Forget one word, one concept or ``everything``; returns how many went."""
    fields = {"all": 1} if everything else _word_selector(word, concept)
    response = conn.send(build_key_value_command("DEL graph_words", fields))
    if not response.ok:
        if response.error == "not_found":
            return 0
        raise CheetahError(f"cheetah DEL graph_words failed: {response.reason}", response=response)
    return response.int_field("deleted")


def _word_selector(word: str | None, concept: str | None) -> dict[str, str]:
    if (word is None) == (concept is None):
        raise CheetahError("give exactly one of word and concept")
    return {"word": encode_argument(word)} if word is not None else {"concept": normalize_id(concept)}


# --------------------------------------------------------------------------- #
# Ambiguity: the readings that exclude each other
# --------------------------------------------------------------------------- #
def ambiguity_set(
    conn: Any,
    *,
    from_id: str,
    group: str,
    options: Mapping[str, float] | Sequence[str],
    edge_type: str | None = None,
    normalize: bool = True,
) -> Response:
    """Write a whole set of mutually exclusive readings and normalize their shares.

    The engine has no ``OR``, so a disjunction is stored as a group rather than
    expressed as a query.
    """
    if isinstance(options, Mapping):
        rendered = ",".join(f"{normalize_id(key)}={value}" for key, value in options.items())
    else:
        rendered = ",".join(normalize_id(option) for option in options)
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "group": group,
        "options": rendered,
        "type": edge_type,
        "normalize": 1 if normalize else 0,
    }
    return _send(conn, "GRAPH_AMBIGUITY_SET", fields, f"GRAPH_AMBIGUITY_SET {group}")


def ambiguity_get(
    conn: Any,
    *,
    from_id: str,
    group: str,
    direction: str | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    """One alternative group read back, strongest reading first."""
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "group": group,
        "direction": direction,
        "limit": limit,
    }
    response = conn.send(build_key_value_command("GRAPH_AMBIGUITY_GET", fields))
    if not response.ok:
        if response.error and "not_found" in response.error:
            return {"count": 0, "alternatives": [], "top": None, "confidence_sum": 0.0}
        raise CheetahError(f"cheetah GRAPH_AMBIGUITY_GET failed: {response.reason}", response=response)
    return {
        "count": int(numeric_field(response.fields, "count", 0) or 0),
        "confidence_sum": float(numeric_field(response.fields, "confidence_sum", 0) or 0),
        "top": response.field_value("top"),
        "top_modality": response.field_value("top_modality"),
        "alternatives": list(response.payload() or []),
    }


def ambiguity_resolve(
    conn: Any, *, from_id: str, group: str, winner: str, drop: bool = False
) -> Response:
    """Collapse the set: the winner becomes ``certain``, the others ``ruled_out``."""
    fields: dict[str, Any] = {
        "from": normalize_id(from_id),
        "group": group,
        "winner": normalize_id(winner),
        "drop": 1 if drop else 0,
    }
    return _send(conn, "GRAPH_AMBIGUITY_RESOLVE", fields, f"GRAPH_AMBIGUITY_RESOLVE {group}")
