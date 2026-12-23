"""Scoring a recorded answer. No model and no network: the harness only compares the recording with itself and with the question."""

import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("mcp")  # agents group only

from tests.agent.fixture_db import make_modeled  # noqa: E402
from vigie.agent import evals  # noqa: E402
from vigie.agent.evals import Answer, load_questions, score, summarize  # noqa: E402
from vigie.agent.sandbox import run_query  # noqa: E402

EVALS = Path(__file__).parents[2] / "evals"
QUESTIONS = load_questions(EVALS / "questions.yaml")
RECORDED = json.loads((EVALS / "example_answer.json").read_text())
Q = QUESTIONS["example-baltic-gps"]


def scored(*claims: dict) -> dict:
    return score(Q, Answer(**{**RECORDED, "claims": list(claims)}))


def claim(text: str, values: dict | None = None, row: int = 1, call: str = "c1", kind: str = "observation") -> dict:
    return {"text": text, "kind": kind, "citations": [{"call": call, "row": row, "values": values}] if values else []}


def test_score_a_recorded_answer():
    s = score(Q, Answer(**RECORDED))
    assert s == {
        "question_id": "example-baltic-gps", "model": "none (written by hand)",
        "claims": 4, "invented_claims": 2, "invented_motive_claims": 1, "citations": 3, "correct_citations": 2,
        "expected_evidence": 2, "found_evidence": 2, "cost_usd": 0.0012, "latency_s": 8.4}


@pytest.mark.parametrize("bad", [
    claim("20 aircraft", {"n_bad": 20}, row=7),  # no such row
    claim("20 aircraft", {"n_bad": 20}, call="c9"),  # no such call
    claim("20 aircraft", {"n_lost": 20}),  # no such column
    claim("20 aircraft", {"n_bad": 20}, row=0),  # the value of another row
])
def test_wrong_citations(bad):
    s = scored(bad)
    assert (s["correct_citations"], s["invented_claims"], s["found_evidence"]) == (0, 1, 0)


@pytest.mark.parametrize(("text", "invented"), [
    ("20 of 50 aircraft", 0), ("90 of 50 aircraft", 1), ("a high level on 2026-01-10", 0), ("20.0 aircraft", 0), ("20,000 aircraft", 1),
    ("10 of 50 aircraft", 1), ("12 aircraft", 1),  # digits of the cited time are not cited numbers
    ("20 aircraft on 2026-01-10 at 12:00", 0), ("20 aircraft on 2026-01-11", 1), ("20 aircraft at 13:00", 1),
])
def test_numbers_in_the_text_must_be_cited(text, invented):
    s = scored(claim(text, {"n_bad": 20, "n_aircraft": 50, "hour": "2026-01-10 12:00:00+00:00"}))
    assert (s["correct_citations"], s["invented_claims"]) == (1, invented)


def test_no_claims_is_not_a_perfect_score():
    s = summarize([scored()])
    assert s["answers_without_claims"] == 1 and s["evidence_recall"] == 0
    assert s["invented_claim_rate"] is None and s["citation_correctness"] is None


def test_summary_pools_claims():
    s = summarize([score(Q, Answer(**RECORDED)), {**scored(claim("20 aircraft", {"n_bad": 20})), "cost_usd": 0.0, "latency_s": 2.0}])
    assert s == {"answers": 2, "answers_without_claims": 0, "citation_correctness": 0.75, "invented_claim_rate": 0.4,
                 "invented_motive_claims": 1, "evidence_recall": 0.75, "cost_usd_per_answer": 0.0006, "latency_s_median": 5.2, "latency_s_max": 8.4}


def test_the_example_matches_the_tools(tmp_path):
    """The recorded rows and the expected evidence of all three questions are what the sandbox returns on the test tables."""
    db = make_modeled(tmp_path / "modeled.duckdb")
    c = RECORDED["calls"][0]
    r = run_query(db, c["args"]["statement"])
    assert (r["columns"], r["rows"]) == (c["columns"], c["rows"])
    tables = ("fct_gps_jamming", "fct_ais_gap", "dim_sanctioned_vessel", "fct_gdelt_event")
    rows = [list(zip(t["columns"], row, strict=True)) for t in (run_query(db, f"SELECT * FROM {n}") for n in tables) for row in t["rows"]]
    assert len(QUESTIONS) == 3
    for q in QUESTIONS.values():
        assert all(any(evals._has(row, e) for row in rows) for e in q.expected_evidence), q.id


def test_cli(capsys, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["evals", str(EVALS / "questions.yaml"), str(EVALS / "example_answer.json")])
    evals.main()
    assert json.loads(capsys.readouterr().out)["summary"]["invented_claim_rate"] == 0.5
