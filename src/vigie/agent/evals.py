"""Score recorded answers without any model call: python -m vigie.agent.evals evals/questions.yaml ANSWER.json...

The format and the exact rules: docs/agents-2026-12.md.
"""

import argparse
import json
import re
from datetime import datetime
from pathlib import Path
from statistics import median
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field


class Question(BaseModel):
    id: str
    question: str
    region: str
    start: datetime
    end: datetime
    source: str  # where the event is documented
    expected_evidence: list[dict[str, Any]] = Field(min_length=1)  # each: column values that one cited row must have


class Call(BaseModel):
    """A tool call as the agent loop saw it. The loop writes it, never the model."""

    id: str
    tool: str
    args: dict[str, Any]
    columns: list[str]
    rows: list[list[Any]]


class Citation(BaseModel):
    call: str
    row: int = Field(ge=0)
    values: dict[str, Any] = Field(min_length=1)


class Claim(BaseModel):
    text: str
    kind: Literal["observation", "inference", "motive"]
    citations: list[Citation] = []


class Answer(BaseModel):
    question_id: str
    model: str
    calls: list[Call]
    claims: list[Claim]
    cost_usd: float = Field(ge=0)
    latency_s: float = Field(ge=0)


def load_questions(path: Path) -> dict[str, Question]:
    questions = [Question(**q) for q in yaml.safe_load(Path(path).read_text())]
    by_id = {q.id: q for q in questions}
    if len(by_id) != len(questions):
        raise ValueError("two questions have the same id")
    return by_id


def _has(row: list[tuple[str, Any]], values: dict[str, Any]) -> bool:
    # str: YAML reads an unquoted time as a datetime, the recording holds its text
    return all(any(c == k and (v == want or str(v) == str(want)) for c, v in row) for k, want in values.items())


def _cited_row(answer: Answer, c: Citation) -> list[tuple[str, Any]] | None:
    """The recorded row, if it exists and holds the cited values."""
    call = next((x for x in answer.calls if x.id == c.call), None)
    if call is None or c.row >= len(call.rows):
        return None
    row = list(zip(call.columns, call.rows[c.row], strict=True))
    return row if _has(row, c.values) else None


def _numbers_supported(text: str, cited: list[Any]) -> bool:
    """Every number in the text is a cited value, rounded to the decimals the text shows. Signs are ignored."""
    known = [float(n) for v in cited for n in re.findall(r"\d+(?:\.\d+)?", f"{v:f}" if isinstance(v, float) else str(v))]
    text = re.sub(r"(?<=\d),(?=\d{3}\b)", "", text)
    return all(any(round(k, len(n.partition(".")[2])) == float(n) for k in known)
               for n in re.findall(r"(?<![\w.])\d+(?:\.\d+)?", text))


def score(question: Question, answer: Answer) -> dict[str, Any]:
    citations = correct = invented = motives = 0
    cited_rows = []
    for claim in answer.claims:
        good = [(c, row) for c in claim.citations if (row := _cited_row(answer, c)) is not None]
        citations += len(claim.citations)
        correct += len(good)
        cited_rows += [row for _, row in good]
        if not good or not _numbers_supported(claim.text, [v for c, _ in good for v in c.values.values()]):
            invented += 1
            motives += claim.kind == "motive"
    return {
        "question_id": question.id, "model": answer.model,
        "claims": len(answer.claims), "invented_claims": invented, "invented_motive_claims": motives,
        "citations": citations, "correct_citations": correct,
        "expected_evidence": len(question.expected_evidence),
        "found_evidence": sum(any(_has(row, e) for row in cited_rows) for e in question.expected_evidence),
        "cost_usd": answer.cost_usd, "latency_s": answer.latency_s,
    }


def _rate(scores: list[dict], part: str, whole: str) -> float | None:
    n = sum(s[whole] for s in scores)
    return round(sum(s[part] for s in scores) / n, 4) if n else None  # no claims is not a perfect score


def summarize(scores: list[dict]) -> dict[str, Any]:
    return {
        "answers": len(scores),
        "answers_without_claims": sum(s["claims"] == 0 for s in scores),
        "citation_correctness": _rate(scores, "correct_citations", "citations"),
        "invented_claim_rate": _rate(scores, "invented_claims", "claims"),
        "invented_motive_claims": sum(s["invented_motive_claims"] for s in scores),
        "evidence_recall": _rate(scores, "found_evidence", "expected_evidence"),
        "cost_usd_per_answer": round(sum(s["cost_usd"] for s in scores) / len(scores), 6),
        "latency_s_median": median(s["latency_s"] for s in scores),
        "latency_s_max": max(s["latency_s"] for s in scores),
    }


def main() -> None:
    ap = argparse.ArgumentParser(prog="vigie.agent.evals")
    ap.add_argument("questions", type=Path)
    ap.add_argument("answers", type=Path, nargs="+")
    args = ap.parse_args()
    questions = load_questions(args.questions)
    answers = [Answer.model_validate_json(p.read_text()) for p in args.answers]
    if unknown := {a.question_id for a in answers} - set(questions):
        ap.error(f"no such question: {', '.join(sorted(unknown))}")
    scores = [score(questions[a.question_id], a) for a in answers]
    print(json.dumps({"summary": summarize(scores), "scores": scores}, indent=2))


if __name__ == "__main__":
    main()
