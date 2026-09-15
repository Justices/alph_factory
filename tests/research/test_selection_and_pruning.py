"""Pure selection and pruning policies for ResearchRound."""

from __future__ import annotations

from alpha_operator_framework.research.pruning import AstPrePruner
from alpha_operator_framework.research.round import Candidate, KnowledgeSnapshot, ResearchPolicy
from alpha_operator_framework.research.selection import TaskPoolSelector


def test_pre_pruning_rejects_ast_equivalent_candidates_with_reason() -> None:
    policy = ResearchPolicy(region="GBR", universe="TOP700", max_backtests=2)
    candidates = [
        Candidate("nested", "rank(rank(close))", "family", ("close",), ("rank",), "template"),
        Candidate("canonical", "rank(close)", "family", ("close",), ("rank",), "template"),
    ]

    decisions = AstPrePruner().evaluate(candidates, policy)

    assert decisions[0].rejected is False
    assert decisions[1].rejected is True
    assert decisions[1].reason_code == "AST_CANONICAL_DUPLICATE"


def test_task_pool_selector_queues_every_candidate_without_scoring() -> None:
    candidates = [
        Candidate("second", "rank(second)", "family", ("second",), ("rank",), "second-template"),
        Candidate("first", "rank(first)", "family", ("first",), ("rank",), "rejected-template"),
    ]

    decisions = TaskPoolSelector().select(
        candidates,
        ResearchPolicy("USA", "TOP3000", max_backtests=1),
        KnowledgeSnapshot(version=4, rejected_templates=("rejected-template",)),
        random_source=None,
    )

    assert [decision.candidate_id for decision in decisions] == ["second", "first"]
    assert all(decision.selected for decision in decisions)
    assert all(decision.score_components == {} for decision in decisions)
    assert {decision.reason for decision in decisions} == {"Queued in task pool without scoring"}
