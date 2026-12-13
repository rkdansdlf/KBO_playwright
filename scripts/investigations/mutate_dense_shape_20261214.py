"""Apply each mutation in turn, run the target suite, record the verdict, revert.

Mutation testing only means something if the suite turns red for the reason the
mutation names, so each entry pairs one textual edit with the tests it should
break. Runs strictly sequentially: an earlier session measured three false
failures caused by parallel mutation scripts rewriting the same sources.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
PY = str(ROOT / "venv" / "bin" / "python")
TESTS = [
    "tests/services/test_rag_search_index_contract.py",
    "tests/cli/test_audit_rag_index.py",
    "tests/services/test_rag_measurement.py",
]


class Mutation(NamedTuple):
    name: str
    path: str
    old: str
    new: str
    expectation: str


MUTATIONS = [
    Mutation(
        "M1 the query casts the indexed column again (the 2026-12-07 shape)",
        "src/repositories/vector_search_repository.py",
        '    return text(\n'
        '        f"rag_chunks.embedding {RAG_DENSE_DISTANCE_OPERATOR} "\n'
        '        f"CAST(:qv_text AS {RAG_DENSE_VECTOR_TYPE}({RAG_EMBEDDING_DIMENSION}))"\n'
        '    ).bindparams',
        '    return text(\n'
        '        f"CAST(rag_chunks.embedding AS halfvec({RAG_EMBEDDING_DIMENSION})) <=> "\n'
        '        f"CAST(:qv_text AS halfvec({RAG_EMBEDDING_DIMENSION}))"\n'
        '    ).bindparams',
        "halfvec cast returns; the bare-column and derivation tests fail",
    ),
    Mutation(
        "M2 the declaration says halfvec while the catalog is plain vector",
        "src/constants.py",
        'RAG_DENSE_VECTOR_TYPE = "vector"',
        'RAG_DENSE_VECTOR_TYPE = "halfvec"',
        "006 stops satisfying the contract; the chain test fails",
    ),
    Mutation(
        "M3 the contract restates the token instead of importing it",
        "src/services/rag_search_index_contract.py",
        "from src.constants import RAG_DENSE_INDEX_OPERATOR_CLASS\n",
        'RAG_DENSE_INDEX_OPERATOR_CLASS = "vector_cosine_ops"\n',
        "importable and value-identical, so only the source coupling test can see it",
    ),
    Mutation(
        "M3b the contract hardcodes the operator class and drops the import",
        "src/services/rag_search_index_contract.py",
        "from src.constants import RAG_DENSE_INDEX_OPERATOR_CLASS\n",
        '',
        "the module no longer exposes the name; collection fails",
    ),
    Mutation(
        "M4 the expression builder restates the type instead of reading it",
        "src/repositories/vector_search_repository.py",
        '        f"CAST(:qv_text AS {RAG_DENSE_VECTOR_TYPE}({RAG_EMBEDDING_DIMENSION}))"',
        '        f"CAST(:qv_text AS vector({RAG_EMBEDDING_DIMENSION}))"',
        "changing the declaration no longer moves the query; the derivation test fails",
    ),
    Mutation(
        "M5 the distance operator swaps to L2 without its operator class",
        "src/constants.py",
        'RAG_DENSE_DISTANCE_OPERATOR = "<=>"',
        'RAG_DENSE_DISTANCE_OPERATOR = "<->"',
        "the derived class becomes l2_ops and no catalog matches",
    ),
    Mutation(
        "M6 the declaration stops deriving the operator class",
        "src/constants.py",
        'RAG_DENSE_INDEX_OPERATOR_CLASS = f"{RAG_DENSE_VECTOR_TYPE}_{RAG_DENSE_OPCLASS_BY_OPERATOR[RAG_DENSE_DISTANCE_OPERATOR]}"',
        'RAG_DENSE_INDEX_OPERATOR_CLASS = "halfvec_cosine_ops"',
        "an operator class disconnected from the metric and the cast type",
    ),
]


def run_tests() -> tuple[bool, str]:
    result = subprocess.run(  # noqa: S603 - fixed argv, no shell
        [PY, "-m", "pytest", *TESTS, "-q", "--no-header"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    tail = result.stdout.strip().splitlines()[-1] if result.stdout.strip() else result.stderr.strip()[-200:]
    return result.returncode == 0, tail


def main() -> int:
    baseline_ok, baseline_tail = run_tests()
    if not baseline_ok:
        sys.stderr.write(f"baseline is already red: {baseline_tail}\n")
        return 2
    print(f"baseline: {baseline_tail}\n")

    escaped: list[str] = []
    for mutation in MUTATIONS:
        path = ROOT / mutation.path
        original = path.read_text(encoding="utf-8")
        if original.count(mutation.old) != 1:
            sys.stderr.write(f"{mutation.name}: anchor found {original.count(mutation.old)} times, skipped\n")
            escaped.append(mutation.name)
            continue
        path.write_text(original.replace(mutation.old, mutation.new), encoding="utf-8")
        try:
            passed, tail = run_tests()
        finally:
            path.write_text(original, encoding="utf-8")
        verdict = "ESCAPED" if passed else "killed"
        print(f"{verdict:8} {mutation.name}\n         expected: {mutation.expectation}\n         suite: {tail}")
        if passed:
            escaped.append(mutation.name)

    restored_ok, restored_tail = run_tests()
    print(f"\nrestored: {restored_tail}")
    if not restored_ok:
        sys.stderr.write("sources did not return to green\n")
        return 3
    if escaped:
        sys.stderr.write(f"escaped mutations: {escaped}\n")
        return 1
    print(f"all {len(MUTATIONS)} mutations killed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
