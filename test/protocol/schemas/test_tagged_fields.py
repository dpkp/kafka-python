import io
import subprocess
import sys
import textwrap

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


def test_decode_empty_consumes_count_byte():
    # decode_empty must read the tagged-fields count with a regular (non-assert)
    # statement so the byte is consumed and validated even under `python -O`.
    # Zero count -> no error, byte fully consumed.
    data = io.BytesIO(UnsignedVarInt32.encode(0))
    assert TaggedFields.decode_empty(data) is None
    assert data.read() == b""

    # Non-zero count -> explicit ValueError, never a silently-stripped assert.
    data = io.BytesIO(UnsignedVarInt32.encode(1))
    with pytest.raises(ValueError, match="Expected empty tagged fields"):
        TaggedFields.decode_empty(data)


def test_api_versions_response_roundtrip_with_tagged_features_under_optimize():
    # Regression test for #3205: KRaft brokers return SupportedFeatures /
    # FinalizedFeatures as tagged fields in ApiVersionsResponse v4. Under
    # PYTHONOPTIMIZE=1 the old `assert` in TaggedFields.decode_empty was
    # stripped, leaving the count byte unconsumed and corrupting every later
    # field (buffer underrun). Decoding must succeed under -O.
    script = textwrap.dedent(
        """
        import io
        from kafka.protocol.metadata.api_versions import ApiVersionsResponse

        R = ApiVersionsResponse[4]
        data = R(
            error_code=0,
            api_keys=[R.ApiVersion(api_key=18, min_version=0, max_version=4)],
            throttle_time_ms=0,
            supported_features=[R.SupportedFeatureKey(name="metadata.version", min_version=1, max_version=21)],
            finalized_features_epoch=1,
            finalized_features=[R.FinalizedFeatureKey(name="metadata.version", max_version_level=21, min_version_level=21)],
        ).encode()
        print(R.decode(io.BytesIO(data)))
        """
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        cwd=str(__import__("pathlib").Path(__file__).resolve().parents[3]),
    )
    assert result.returncode == 0, result.stderr
    assert "finalized_features" in result.stdout

