import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'tools'))

import rename_atomicity  # noqa: E402


@pytest.mark.parametrize('hold', [False, True])
def test_local_renames_over_a_name_never_hide_it(tmp_path, hold):
    outcomes = rename_atomicity.run(str(tmp_path), str(tmp_path), duration=0.5, hold=hold)
    assert len(outcomes) == (3 if hold else 2)
    for side, ops, failures in outcomes:
        assert ops > 100 and not failures, (side, failures)
