"""Acceptance: run the 36 000-frame / ~4.15 MB benchmark inside pytest."""

from __future__ import annotations

import pytest

from tests import bench


@pytest.mark.slow
def test_36k_replay_benchmark_meets_hard_bars(capsys):
    rc = bench.main()
    captured = capsys.readouterr()
    assert rc == 0, captured.out + captured.err
    assert "RESULT: PASS" in captured.out
