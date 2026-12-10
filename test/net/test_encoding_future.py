import struct
from unittest.mock import MagicMock

import pytest

from kafka.net.connection import KafkaConnection
from kafka.protocol.metadata import MetadataRequest, MetadataResponse
from kafka.protocol.parser import KafkaProtocol
from kafka.protocol.producer import ProduceRequest


def _invalid_request(value):
    return ProduceRequest[0](acks=1, timeout_ms=value, topic_data=[])


def _make_connection(backend):
    conn = KafkaConnection(backend, node_id='local-fixture')
    conn.transport = MagicMock()
    conn.parser = KafkaProtocol(client_id='local-fixture')
    return [conn]


def _ready(conn):
    conn.initializing = False
    conn.connected = True
    conn.init_future.success(True)


@pytest.mark.parametrize('value', [2**31, 'invalid'])
@pytest.mark.parametrize('buffered', [False, True])
def test_encoding_error_resolves_request_future(all_net, value, buffered):
    # Verify the real codec rejects this field while ordinary requests encode.
    invalid = _invalid_request(value)
    invalid.with_header(correlation_id=1, client_id='local-fixture')
    with pytest.raises(struct.error):
        invalid.encode(framed=True, header=True)

    conn = all_net.run(_make_connection, all_net)[0]
    failures = []
    try:
        if not buffered:
            all_net.run(_ready, conn)
        future = all_net.run(lambda: [conn.send_request(_invalid_request(value))])[0]
        future.add_errback(failures.append)
        if buffered:
            assert not future.is_done
            all_net.run(_ready, conn)
            all_net.run(conn.send_buffered)
        assert future.failed()
        assert isinstance(future.exception, struct.error)
        assert failures == [future.exception]
        assert not conn.in_flight_requests
        assert not conn.parser.in_flight_requests
        assert not conn.parser.bytes_to_send
        conn.transport.write.assert_not_called()

        # Encoding failure does not poison subsequent valid requests.
        request = MetadataRequest[0](topics=[])
        good = all_net.run(lambda: [conn.send_request(request)])[0]
        assert not good.is_done
        conn.transport.write.assert_called_once()
        correlation_id = conn.in_flight_requests[0][0]
        response = MetadataResponse[0]([], [])
        response.with_header(correlation_id=correlation_id)
        all_net.run(conn.data_received, response.encode(framed=True, header=True))
        assert good.succeeded()
        assert not conn.in_flight_requests
    finally:
        all_net.run(conn.connection_lost, None)


def test_buffered_encoding_failure_does_not_abandon_next_request(all_net):
    conn = all_net.run(_make_connection, all_net)[0]
    try:
        bad = all_net.run(lambda: [conn.send_request(_invalid_request(2**31))])[0]
        good = all_net.run(lambda: [conn.send_request(MetadataRequest[0](topics=[]))])[0]
        all_net.run(_ready, conn)
        all_net.run(conn.send_buffered)
        assert bad.failed()
        assert isinstance(bad.exception, struct.error)
        assert not good.is_done
        assert not conn._request_buffer
        assert len(conn.in_flight_requests) == 1
        conn.transport.write.assert_called_once()
    finally:
        all_net.run(conn.connection_lost, None)


def test_valid_request_still_completes_normally(all_net):
    conn = all_net.run(_make_connection, all_net)[0]
    try:
        all_net.run(_ready, conn)
        request = MetadataRequest[0](topics=[])
        future = all_net.run(lambda: [conn.send_request(request)])[0]
        assert not future.is_done
        response = MetadataResponse[0]([], [])
        response.with_header(correlation_id=conn.in_flight_requests[0][0])
        all_net.run(conn.data_received, response.encode(framed=True, header=True))
        assert future.succeeded()
        assert not conn.in_flight_requests
        conn.transport.write.assert_called_once()
    finally:
        all_net.run(conn.connection_lost, None)


def test_empty_request_buffer_is_a_noop(all_net):
    conn = all_net.run(_make_connection, all_net)[0]
    try:
        all_net.run(_ready, conn)
        all_net.run(conn.send_buffered)
        conn.transport.write.assert_not_called()
        assert not conn.in_flight_requests
    finally:
        all_net.run(conn.connection_lost, None)
