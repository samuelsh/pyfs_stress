import os
import sys

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'client'))

from response_actions import BLOCK, describe_block, first_bad_block, stamped  # noqa: E402

RUN, WRITE, OFFSET = 7, 42, 1000


def expected():
    return stamped(RUN, WRITE, OFFSET, 3 * BLOCK)


def test_every_block_names_its_own_offset():
    data = expected()
    assert len(data) == 3 * BLOCK
    for i in range(3):
        block = describe_block(data[i * BLOCK:(i + 1) * BLOCK], OFFSET + i * BLOCK)
        assert block == {'at': OFFSET + i * BLOCK, 'kind': 'stamp', 'run_id': RUN, 'write_id': WRITE,
                         'offset': OFFSET + i * BLOCK}


def test_intact_data_has_no_bad_block():
    assert first_bad_block(expected(), expected(), OFFSET) is None


def test_block_written_at_another_offset_is_located():
    data = bytearray(expected())
    data[BLOCK:2 * BLOCK] = stamped(RUN, WRITE, OFFSET + 5 * BLOCK, BLOCK)
    assert first_bad_block(bytes(data), expected(), OFFSET) == {
        'at': OFFSET + BLOCK, 'kind': 'stamp', 'run_id': RUN, 'write_id': WRITE, 'offset': OFFSET + 5 * BLOCK}


def test_block_from_another_run_is_told_apart():
    other_run = stamped(RUN + 1, WRITE, OFFSET, 3 * BLOCK)
    assert first_bad_block(other_run, expected(), OFFSET)['run_id'] == RUN + 1


def test_torn_hole_short_and_foreign_blocks():
    old, new = stamped(RUN, 1, OFFSET, BLOCK), stamped(RUN, 2, OFFSET, BLOCK)
    assert describe_block(new[:BLOCK // 2] + old[BLOCK // 2:], OFFSET)['kind'] == 'torn'
    assert describe_block(b'\0' * BLOCK, OFFSET)['kind'] == 'zeros'
    assert describe_block(b'', OFFSET)['kind'] == 'eof'
    assert describe_block(b'x' * BLOCK, OFFSET)['kind'] == 'unknown'
    assert first_bad_block(expected()[:BLOCK], expected(), OFFSET) == {'at': OFFSET + BLOCK, 'kind': 'eof'}
