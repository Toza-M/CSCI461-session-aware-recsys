"""Unit tests for the pure-Python metrics (no Spark needed).

Run from the repo root:  python -m pytest spark/jobs/batch/tests -q
"""
import math
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from metrics import score_user, summarize  # noqa: E402


def test_ndcg_hand_computed():
    # list A B C D, relevant {B, D}: hits at positions 2 and 4
    # DCG  = 1/log2(3) + 1/log2(5) = 0.630930 + 0.430677 = 1.061606
    # IDCG = 1/log2(2) + 1/log2(3) = 1.000000 + 0.630930 = 1.630930   (2 relevant items at the top)
    # NDCG = 1.061606 / 1.630930 = 0.650921
    hit, ndcg, top = score_user(["A", "B", "C", "D"], {"B", "D"}, k=4)
    assert hit == 1.0
    assert ndcg == pytest.approx(0.650921, abs=1e-6)
    assert top == ["A", "B", "C", "D"]


def test_perfect_list_scores_one():
    assert score_user(["B", "D", "A"], {"B", "D"}, k=3)[1] == pytest.approx(1.0)


def test_miss_scores_zero():
    assert score_user(["A", "C"], {"B"}, k=10)[:2] == (0.0, 0.0)


def test_only_top_k_counts():
    # the relevant item is 3rd, k = 2: a miss
    assert score_user(["A", "C", "B"], {"B"}, k=2)[:2] == (0.0, 0.0)


def test_ideal_dcg_is_capped_at_k():
    # 5 relevant items, k = 2, both slots hit: the ideal list also has only 2 slots, so NDCG = 1
    assert score_user(["A", "B"], {"A", "B", "C", "D", "E"}, k=2)[1] == pytest.approx(1.0)


def test_single_hit_at_position_three():
    assert score_user(["A", "C", "B"], {"B"}, k=10)[1] == pytest.approx(1 / math.log2(4))


def test_seen_items_removed_from_both_sides():
    # A was seen in training: removed from the list (B moves to position 1) and from the relevant set
    hit, ndcg, top = score_user(["A", "B", "C"], {"A", "B"}, k=2, seen={"A"})
    assert top == ["B", "C"]
    assert (hit, ndcg) == (1.0, pytest.approx(1.0))


def test_nothing_new_to_find_is_skipped():
    assert score_user(["A", "B"], {"A"}, k=10, seen={"A"}) is None
    assert score_user(["A", "B"], set(), k=10) is None


def test_summarize_averages_and_coverage():
    per_user = [score_user(["A", "B"], {"A"}, 2), score_user(["A", "C"], {"D"}, 2)]
    s = summarize(per_user, catalogue_size=10)
    assert s["users"] == 2
    assert s["hit_rate"] == pytest.approx(0.5)
    assert s["ndcg"] == pytest.approx(0.5)
    assert s["coverage"] == pytest.approx(3 / 10)   # A, B, C


def test_summarize_empty():
    assert summarize([], 10) == {"users": 0, "hit_rate": 0.0, "ndcg": 0.0, "coverage": 0.0}
