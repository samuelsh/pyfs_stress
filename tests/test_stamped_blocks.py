import os
import sys

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'client'))

import random  # noqa: E402

from response_actions import BLOCK, SCRUB_LEN, check_region, describe_block, first_bad_block, stamped  # noqa: E402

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


# --- scrub --------------------------------------------------------------------------------------------------------

def written_file(rng, size=256 * BLOCK, ops=60):
    """A file image after overlapping writes at any byte offset and truncates to any size (holes are zeros)."""
    image, write_id = bytearray(size), 0
    for _ in range(ops):
        if rng.random() < 0.15:
            cut = rng.randrange(size)
            image[cut:] = bytes(size - cut)
        else:
            write_id += 1
            at, length = rng.randrange(size - 8 * BLOCK), BLOCK * rng.choice([1, 2, 4, 8])
            image[at:at + length] = stamped(RUN, write_id, at, length)
    return bytes(image), write_id


def test_a_scrub_accepts_any_mix_of_overlapping_writes_truncates_and_holes():
    rng = random.Random(5)
    stamps = 0
    for _ in range(30):
        image, last = written_file(rng)
        for _ in range(40):
            at = rng.randrange(len(image))
            bad, n, max_write = check_region(image[at:at + SCRUB_LEN], at, RUN)
            assert bad is None, (at, bad)
            assert max_write <= last
            stamps += n
    assert stamps > 100_000


def test_a_scrub_finds_data_written_at_another_offset():
    image, _ = written_file(random.Random(1))
    image = bytearray(image)
    image[50 * BLOCK:51 * BLOCK] = stamped(RUN, 1, 90 * BLOCK + 7, BLOCK)
    bad, _, _ = check_region(bytes(image[48 * BLOCK:54 * BLOCK]), 48 * BLOCK, RUN)
    assert bad == {'at': 50 * BLOCK, 'kind': 'stamp', 'run_id': RUN, 'write_id': 1, 'offset': 90 * BLOCK + 7}


def test_a_scrub_finds_data_of_another_run():
    data = stamped(RUN + 1, 3, 4096, 2 * BLOCK)
    assert check_region(data, 4096, RUN)[0] == {'at': 4096, 'kind': 'stamp', 'run_id': RUN + 1, 'write_id': 3,
                                                'offset': 4096}


def test_a_scrub_finds_garbage_in_a_hole_or_over_stamps():
    hole = bytearray(4 * BLOCK)
    hole[5000:5040] = b'x' * 40
    assert check_region(bytes(hole), 0, RUN)[0] == {'at': 5000, 'kind': 'unknown'}
    data = bytearray(stamped(RUN, 3, 0, 4 * BLOCK))
    data[6000:6070] = b'x' * 70
    assert check_region(bytes(data), 0, RUN)[0]['kind'] == 'unknown'
