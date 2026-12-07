"""Read-only ANN arm comparison (2026-12-07): exact vs halfvec HNSW vs halfvec+FP32 rerank.

Investigation script, not production code. Connects read-only, sets a
statement timeout, and measures with the query chunk's own embedding as
the query vector (self excluded). Exactness is defined within the same
scalar-filtered universe the ANN query uses. The vector IVFFlat arm is
not measurable: that index does not exist in production (see
Docs/references/RAG_PRODUCTION_BASELINE_20261207.md §1).
"""

from __future__ import annotations

import json
import math
import statistics
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT_TMP = Path("/private/var/folders/8w/tldgpcz57b7cv9jgmhg3w9lc0000gn/T/opencode")


def _database_url() -> str:
    """Read DATABASE_URL from the repo .env without printing it."""
    for raw_line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if line.startswith("DATABASE_URL="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("DATABASE_URL not found in .env")


def _parse_vector(text: str) -> list[float]:
    """Parse pgvector text output into floats."""
    return [float(x) for x in text.strip().strip("[]").split(",") if x]


def _cosine(a: list[float], b: list[float]) -> float:
    """Return cosine similarity between two vectors."""
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


def _timed(fn):  # type: ignore[no-untyped-def]
    """Run fn, returning (result, elapsed_seconds)."""
    started = time.perf_counter()
    result = fn()
    return result, time.perf_counter() - started


def main() -> None:
    """Run the three-arm comparison and print JSON metrics."""
    import psycopg

    conn = psycopg.connect(_database_url(), connect_timeout=10)
    conn.set_read_only(True)
    cur = conn.cursor()
    cur.execute("SET statement_timeout = 180000")
    cur.execute("BEGIN TRANSACTION READ ONLY")
    cur.execute("SELECT NULL::vector")  # register ANN GUCs for this session

    samples: list[dict] = []
    cur.execute(
        """
        SELECT id, source_table, embedding::text FROM (
            SELECT id, source_table, embedding,
                   ROW_NUMBER() OVER (PARTITION BY source_table ORDER BY id) AS rn
            FROM rag_chunks
            WHERE embedding IS NOT NULL AND index_status = 'ACTIVE'
              AND source_table IN ('game', 'player_season_batting', 'game_play_by_play')
        ) s WHERE rn = 2
        ORDER BY source_table
        """
    )
    for chunk_id, source_table, emb_text in cur.fetchall():
        samples.append({"id": chunk_id, "source_table": source_table, "vector": _parse_vector(emb_text)})

    def exact_ids(qtext: str, source: str | None, limit: int = 10) -> list[int]:
        if source:
            cur.execute(
                "SELECT id FROM rag_chunks WHERE embedding IS NOT NULL AND source_table = %s "
                "ORDER BY embedding <=> %s::vector LIMIT %s",
                (source, qtext, limit + 1),
            )
        else:
            cur.execute(
                "SELECT id FROM rag_chunks WHERE embedding IS NOT NULL ORDER BY embedding <=> %s::vector LIMIT %s",
                (qtext, limit + 1),
            )
        return [r[0] for r in cur.fetchall()]

    def halfvec_ids(qtext: str, source: str | None, limit: int, ef: int) -> list[int]:
        cur.execute(f"SET LOCAL hnsw.ef_search = {int(ef)}")  # int() coerced literal
        expr = "CAST(embedding AS halfvec(1536)) <=> CAST(CAST(%s AS vector(1536)) AS halfvec(1536))"
        if source:
            # Placeholder order is textual: source_table binds first, then
            # the query vector inside the ORDER BY expression, then LIMIT.
            cur.execute(
                "SELECT id FROM rag_chunks WHERE embedding IS NOT NULL AND source_table = %s "
                f"ORDER BY {expr} LIMIT %s",  # fixed local fragment, values bound
                (source, qtext, limit + 1),
            )
        else:
            cur.execute(
                f"SELECT id FROM rag_chunks WHERE embedding IS NOT NULL ORDER BY {expr} LIMIT %s",
                (qtext, limit + 1),
            )
        return [r[0] for r in cur.fetchall()]

    def rerank_ids(qvec: list[float], qtext: str, source: str, cand_limit: int = 50) -> list[int]:
        cand = halfvec_ids(qtext, source, cand_limit, 200)
        cur.execute(
            "SELECT id, embedding::text FROM rag_chunks WHERE id = ANY(%s)",
            (cand,),
        )
        scored = [(cid, _cosine(qvec, _parse_vector(text))) for cid, text in cur.fetchall()]
        scored.sort(key=lambda kv: kv[1], reverse=True)
        return [cid for cid, _ in scored]

    def recall(got: list[int], want: list[int], k: int) -> float:
        return len(set(got[:k]) & set(want[:k])) / k if want else 0.0

    results = []
    for idx, sample in enumerate(samples):
        qtext = "[" + ",".join(repr(v) for v in sample["vector"]) + "]"
        source = sample["source_table"]
        self_id = sample["id"]

        exact, exact_s = _timed(
            lambda qtext=qtext, source=source, self_id=self_id: [i for i in exact_ids(qtext, source) if i != self_id]
        )

        half_runs = []
        half = []
        for _ in range(2):
            half, half_s = _timed(
                lambda qtext=qtext, source=source, self_id=self_id: [
                    i for i in halfvec_ids(qtext, source, 10, 200) if i != self_id
                ]
            )
            half_runs.append(half_s)

        reranked, rerank_s = _timed(
            lambda sample=sample, qtext=qtext, source=source, self_id=self_id: [
                i for i in rerank_ids(sample["vector"], qtext, source) if i != self_id
            ]
        )
        reranked = reranked[:10]

        entry = {
            "sample_id": self_id,
            "source_table": source,
            "exact_filtered_s": round(exact_s, 3),
            "halfvec_filtered_median_s": round(statistics.median(half_runs), 3),
            "rerank_filtered_s": round(rerank_s, 3),
            "halfvec_recall_at_5": round(recall(half, exact, 5), 3),
            "halfvec_recall_at_10": round(recall(half, exact, 10), 3),
            "rerank_recall_at_5": round(recall(reranked, exact, 5), 3),
            "rerank_recall_at_10": round(recall(reranked, exact, 10), 3),
            "exact_top10": exact[:10],
        }
        results.append(entry)
        print(json.dumps(entry), flush=True)

        if idx == 0:
            cur.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) "
                "SELECT id FROM rag_chunks WHERE embedding IS NOT NULL AND source_table = %s "
                "ORDER BY CAST(embedding AS halfvec(1536)) <=> CAST(CAST(%s AS vector(1536)) AS halfvec(1536)) LIMIT 10",
                (source, qtext),
            )
            plan = "\n".join(row[0] for row in cur.fetchall())
            entry["explain_halfvec_filtered"] = plan[-3000:]
            print("EXPLAIN:\n" + plan, flush=True)

    # One unfiltered exact anchor (heavy; guarded by statement_timeout).
    if samples:
        q0 = samples[0]
        qtext0 = "[" + ",".join(repr(v) for v in q0["vector"]) + "]"
        try:
            unfiltered, unfiltered_s = _timed(lambda: [i for i in exact_ids(qtext0, None) if i != q0["id"]])
            half_unf, half_unf_s = _timed(lambda: [i for i in halfvec_ids(qtext0, None, 10, 200) if i != q0["id"]])
            anchor = {
                "unfiltered_exact_s": round(unfiltered_s, 3),
                "unfiltered_halfvec_s": round(half_unf_s, 3),
                "unfiltered_halfvec_recall_at_10": round(recall(half_unf, unfiltered, 10), 3),
            }
        except psycopg.Error as exc:  # record timeout/failure as the measurement
            anchor = {"unfiltered_error": f"{type(exc).__name__}: {exc}"}
            conn.rollback()
        print("UNFILTERED:", json.dumps(anchor), flush=True)
        results.append(anchor)

    conn.rollback()
    conn.close()
    OUT_TMP.joinpath("ann_compare_result.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("WROTE", OUT_TMP / "ann_compare_result.json")


if __name__ == "__main__":
    main()
