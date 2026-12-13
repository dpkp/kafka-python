import argparse

import pytest

from kafka.admin import OffsetTimestamp
from kafka.cli.admin.groups.reset_offsets import ResetGroupOffsets
from kafka.structs import TopicPartition


@pytest.mark.parametrize('value', [
    '2024-01-01T00:00:00.123Z',
    '2024-01-01T00:00:00.123',
    '2024-01-01T02:00:00.123+02:00',
])
def test_reset_offsets_datetime(value):
    parser = argparse.ArgumentParser()
    ResetGroupOffsets.add_arguments(parser)
    args = parser.parse_args(['-g', 'group', '-p', 'topic:0', '--to-datetime', value])

    targets = ResetGroupOffsets._build_targets(None, args)
    target = targets[TopicPartition('topic', 0)]
    assert isinstance(target, OffsetTimestamp)
    assert target == 1704067200123


def test_reset_offsets_invalid_datetime():
    with pytest.raises(ValueError, match='Invalid ISO-8601 datetime: invalidZ'):
        ResetGroupOffsets._parse_datetime('invalidZ')
