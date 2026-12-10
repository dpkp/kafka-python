import io

import pytest

from kafka.protocol.schemas.fields import SimpleField, StructField
from kafka.protocol.schemas.fields.codecs import TaggedFields, UnsignedVarInt32


def test_tagged_fields():
    tags = TaggedFields([
        SimpleField({'name': 'foo', 'tag': 0, 'type': 'int16', 'versions': "0+"}),
        SimpleField({'name': 'bar', 'tag': 1, 'type': 'string', 'versions': "0+"}),
    ])
    val = {'foo': 2, 'bar': 'foobar'}
    encoded = tags.encode(val, version=0)
    # num_tags(2), tag(0), size(2), b'\x00\x02', tag(1), size(7), len(6+1), 'foobar'
    expected = (UnsignedVarInt32.encode(2) +
                UnsignedVarInt32.encode(0) + UnsignedVarInt32.encode(2) + b'\x00\x02' +
                UnsignedVarInt32.encode(1) + UnsignedVarInt32.encode(7) + UnsignedVarInt32.encode(7) + b'foobar')
    assert encoded == expected
    decoded = tags.decode(io.BytesIO(encoded), version=0)
    assert decoded == val


def test_tagged_fields_struct():
    tags = TaggedFields([
        StructField({'name': 'foo', 'tag': 0, 'type': 'Bar', 'versions': "0+", "fields": [
            {'name': 'bar', 'tag': 1, 'type': 'string', 'versions': "0+"},
        ]}),
    ])
    val = {'foo': {'bar': 'foobar'}}
    encoded = tags.encode(val, version=0)
    # num_tags(1), tag(0), size(8), len(6+1), 'foobar', empty tags(\x00)
    expected = (UnsignedVarInt32.encode(1) + UnsignedVarInt32.encode(0) + UnsignedVarInt32.encode(8) +
                UnsignedVarInt32.encode(7) + b'foobar' +
                UnsignedVarInt32.encode(0))
    assert encoded == expected
    decoded = tags.decode(io.BytesIO(encoded), version=0)
    assert decoded == val


def test_buffer_reader_matches_bytesio():
    from kafka.protocol.schemas.fields.codecs.tagged_fields import BufferReader
    data = memoryview(b'0123456789')
    reader, bio = BufferReader(data, 3), io.BytesIO(bytes(data[3:]))
    for size in (2, 0, 1, -1, 3):
        assert reader.read(size) == bio.read(size)
        assert reader.tell() == 3 + bio.tell()


class _SliceRecorder(bytearray):
    """bytearray that records the size of every slice taken from it."""
    def __init__(self, *args):
        super().__init__(*args)
        self.sliced = []

    def __getitem__(self, key):
        ret = super().__getitem__(key)
        if isinstance(key, slice):
            self.sliced.append(len(ret))
        return ret


def test_compiled_decode_tagged_fields_does_not_copy_remaining_buffer():
    # Each struct with tagged fields used to copy the whole rest of the
    # buffer (bytes(data[pos:])) before decoding its tags, which made a
    # FetchResponse with many tagged partitions ahead of large record sets
    # quadratic in the response size.
    from kafka.protocol.consumer import FetchResponse
    Topic = FetchResponse.FetchableTopicResponse
    Partition = Topic.PartitionData
    partitions = []
    for i in range(50):
        p = Partition(partition_index=i, error_code=6, records=None)
        p.current_leader = Partition.LeaderIdAndEpoch(leader_id=1, leader_epoch=5)
        p.tags = {'current_leader'}
        partitions.append(p)
    partitions.append(Partition(partition_index=50, error_code=0, records=b'x' * 100000))
    resp = FetchResponse[16](throttle_time_ms=0, error_code=0, session_id=0,
                             responses=[Topic(topic_id=None, partitions=partitions)])
    encoded = bytes(resp.encode(version=16))

    decoded = FetchResponse.decode(encoded, version=16)
    assert decoded == resp
    assert decoded.responses[0].partitions[0].current_leader.leader_epoch == 5

    decode = FetchResponse._struct.compiled_decode_from(
        16, compact=True, tagged=True, data_class=FetchResponse[None])
    data = _SliceRecorder(encoded)
    obj, pos = decode(data, 0)
    assert pos == len(encoded)
    assert obj == resp
    # Bytes sliced out of the buffer stay proportional to the message size
    # (the record data is copied once), not partitions * message size.
    assert sum(data.sliced) < 2 * len(encoded)
