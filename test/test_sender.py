# pylint: skip-file
from __future__ import absolute_import

import collections
import io
import socket
import time

import pytest
try:
    from unittest.mock import call
except ImportError:
    from mock import call

from kafka.vendor import six

from kafka.client_async import KafkaClient
from kafka.cluster import ClusterMetadata
from kafka.conn import BrokerConnection, ConnectionStates
import kafka.errors as Errors
from kafka.protocol.broker_api_versions import BROKER_API_VERSIONS
from kafka.producer.kafka import KafkaProducer
from kafka.protocol.produce import ProduceRequest
from kafka.producer.future import FutureRecordMetadata
from kafka.producer.producer_batch import ProducerBatch
from kafka.producer.record_accumulator import RecordAccumulator
from kafka.producer.sender import PartitionResponse, Sender
from kafka.producer.transaction_manager import TransactionManager
from kafka.record.memory_records import MemoryRecordsBuilder
from kafka.structs import TopicPartition


@pytest.fixture
def accumulator():
    return RecordAccumulator()


@pytest.fixture
def sender(client, accumulator):
    return Sender(client, client.cluster, accumulator)


def producer_batch(topic='foo', partition=0, magic=2):
    tp = TopicPartition(topic, partition)
    records = MemoryRecordsBuilder(
        magic=magic, compression_type=0, batch_size=100000)
    batch = ProducerBatch(tp, records)
    batch.try_append(0, None, b'msg', [])
    batch.records.close()
    return batch


@pytest.fixture
def transaction_manager():
    return TransactionManager(
        transactional_id=None,
        transaction_timeout_ms=60000,
        retry_backoff_ms=100,
        api_version=(2, 1),
        metadata=ClusterMetadata())


@pytest.mark.parametrize(("api_version", "produce_version"), [
    ((2, 1), 7),
    ((0, 10, 0), 2),
    ((0, 9), 1),
    ((0, 8, 0), 0)
])
def test_produce_request(sender, api_version, produce_version):
    sender._client._api_versions = BROKER_API_VERSIONS[api_version]
    magic = KafkaProducer.max_usable_produce_magic(api_version)
    batch = producer_batch(magic=magic)
    produce_request = sender._produce_request(0, 0, 0, [batch])
    assert isinstance(produce_request, ProduceRequest[produce_version])


@pytest.mark.parametrize(("api_version", "produce_version"), [
    ((2, 1), 7),
])
def test_create_produce_requests(sender, api_version, produce_version):
    sender._client._api_versions = BROKER_API_VERSIONS[api_version]
    tp = TopicPartition('foo', 0)
    magic = KafkaProducer.max_usable_produce_magic(api_version)
    batches_by_node = collections.defaultdict(list)
    for node in range(3):
        for _ in range(5):
            batches_by_node[node].append(producer_batch(magic=magic))
    produce_requests_by_node = sender._create_produce_requests(batches_by_node)
    assert len(produce_requests_by_node) == 3
    for node in range(3):
        assert isinstance(produce_requests_by_node[node], ProduceRequest[produce_version])


def test_complete_batch_success(sender):
    batch = producer_batch()
    assert not batch.produce_future.is_done

    # No error, base_offset 0
    sender._complete_batch(batch, PartitionResponse(base_offset=0, log_append_time=123))
    assert batch.is_done
    assert batch.produce_future.is_done
    assert batch.produce_future.succeeded()
    assert batch.produce_future.value == (0, 123, None)


def test_complete_batch_transaction(sender, transaction_manager):
    sender._transaction_manager = transaction_manager
    batch = producer_batch()
    assert sender._transaction_manager.sequence_number(batch.topic_partition) == 0
    assert sender._transaction_manager.producer_id_and_epoch.producer_id == batch.producer_id

    # No error, base_offset 0
    sender._complete_batch(batch, PartitionResponse(base_offset=0))
    assert batch.is_done
    assert sender._transaction_manager.sequence_number(batch.topic_partition) == batch.record_count


@pytest.mark.parametrize(("error", "refresh_metadata"), [
    (Errors.KafkaConnectionError, True),
    (Errors.CorruptRecordError, False),
    (Errors.UnknownTopicOrPartitionError, True),
    (Errors.NotLeaderForPartitionError, True),
    (Errors.MessageSizeTooLargeError, False),
    (Errors.InvalidTopicError, False),
    (Errors.RecordListTooLargeError, False),
    (Errors.NotEnoughReplicasError, False),
    (Errors.NotEnoughReplicasAfterAppendError, False),
    (Errors.InvalidRequiredAcksError, False),
    (Errors.TopicAuthorizationFailedError, False),
    (Errors.UnsupportedForMessageFormatError, False),
    (Errors.InvalidProducerEpochError, False),
    (Errors.ClusterAuthorizationFailedError, False),
    (Errors.TransactionalIdAuthorizationFailedError, False),
])
def test_complete_batch_error(sender, error, refresh_metadata):
    sender._client.cluster._last_successful_refresh_ms = (time.time() - 10) * 1000
    sender._client.cluster._need_update = False
    sender.config['retries'] = 0
    assert sender._client.cluster.ttl() > 0
    batch = producer_batch()
    future = FutureRecordMetadata(batch.produce_future, -1, -1, -1, -1, -1, -1)
    sender._complete_batch(batch, PartitionResponse(error=error))
    if refresh_metadata:
        assert sender._client.cluster.ttl() == 0
    else:
        assert sender._client.cluster.ttl() > 0
    assert batch.is_done
    assert future.failed()
    assert isinstance(future.exception, error)


@pytest.mark.parametrize(("error", "retry"), [
    (Errors.KafkaConnectionError, True),
    (Errors.CorruptRecordError, False),
    (Errors.UnknownTopicOrPartitionError, True),
    (Errors.NotLeaderForPartitionError, True),
    (Errors.MessageSizeTooLargeError, False),
    (Errors.InvalidTopicError, False),
    (Errors.RecordListTooLargeError, False),
    (Errors.NotEnoughReplicasError, True),
    (Errors.NotEnoughReplicasAfterAppendError, True),
    (Errors.InvalidRequiredAcksError, False),
    (Errors.TopicAuthorizationFailedError, False),
    (Errors.UnsupportedForMessageFormatError, False),
    (Errors.InvalidProducerEpochError, False),
    (Errors.ClusterAuthorizationFailedError, False),
    (Errors.TransactionalIdAuthorizationFailedError, False),
])
def test_complete_batch_retry(sender, accumulator, mocker, error, retry):
    sender.config['retries'] = 1
    mocker.patch.object(accumulator, 'reenqueue')
    batch = producer_batch()
    future = FutureRecordMetadata(batch.produce_future, -1, -1, -1, -1, -1, -1)
    sender._complete_batch(batch, PartitionResponse(error=error))
    if retry:
        assert not batch.is_done
        accumulator.reenqueue.assert_called_with(batch)
        batch.attempts += 1 # normally handled by accumulator.reenqueue, but it's mocked
        sender._complete_batch(batch, PartitionResponse(error=error))
        assert batch.is_done
        assert future.failed()
        assert isinstance(future.exception, error)
    else:
        assert batch.is_done
        assert future.failed()
        assert isinstance(future.exception, error)


def test_complete_batch_producer_id_changed_no_retry(sender, accumulator, transaction_manager, mocker):
    sender._transaction_manager = transaction_manager
    sender.config['retries'] = 1
    mocker.patch.object(accumulator, 'reenqueue')
    error = Errors.NotLeaderForPartitionError
    batch = producer_batch()
    future = FutureRecordMetadata(batch.produce_future, -1, -1, -1, -1, -1, -1)
    sender._complete_batch(batch, PartitionResponse(error=error))
    assert not batch.is_done
    accumulator.reenqueue.assert_called_with(batch)
    batch.records._producer_id = 123 # simulate different producer_id
    assert batch.producer_id != sender._transaction_manager.producer_id_and_epoch.producer_id
    sender._complete_batch(batch, PartitionResponse(error=error))
    assert batch.is_done
    assert future.failed()
    assert isinstance(future.exception, error)


def test_fail_batch(sender, accumulator, transaction_manager, mocker):
    sender._transaction_manager = transaction_manager
    batch = producer_batch()
    mocker.patch.object(batch, 'done')
    assert sender._transaction_manager.producer_id_and_epoch.producer_id == batch.producer_id
    error = Errors.KafkaError
    sender._fail_batch(batch, PartitionResponse(error=error))
    batch.done.assert_called_with(top_level_exception=error(None), record_exceptions_fn=mocker.ANY)


def test_out_of_order_sequence_number_reset_producer_id(sender, accumulator, transaction_manager, mocker):
    sender._transaction_manager = transaction_manager
    assert transaction_manager.transactional_id is None # this test is for idempotent producer only
    mocker.patch.object(TransactionManager, 'reset_producer_id')
    batch = producer_batch()
    mocker.patch.object(batch, 'done')
    assert sender._transaction_manager.producer_id_and_epoch.producer_id == batch.producer_id
    error = Errors.OutOfOrderSequenceNumberError
    sender._fail_batch(batch, PartitionResponse(base_offset=0, log_append_time=None, error=error))
    sender._transaction_manager.reset_producer_id.assert_called_once()
    batch.done.assert_called_with(top_level_exception=error(None), record_exceptions_fn=mocker.ANY)


def test_handle_produce_response():
    pass


def test_failed_produce(sender, mocker):
    mocker.patch.object(sender, '_complete_batch')
    mock_batches = ['foo', 'bar', 'fizzbuzz']
    sender._failed_produce(mock_batches, 0, 'error')
    sender._complete_batch.assert_has_calls([
        call('foo', PartitionResponse(error='error')),
        call('bar', PartitionResponse(error='error')),
        call('fizzbuzz', PartitionResponse(error='error')),
    ])


def test_maybe_wait_for_producer_id():
    pass


def test_run_once():
    pass


def test__send_producer_data_expiry_time_reset(sender, accumulator, mocker):
    now = time.time()
    tp = TopicPartition('foo', 0)
    mocker.patch.object(sender, '_failed_produce')
    result = accumulator.append(tp, 0, b'key', b'value', [], now=now)
    poll_timeout_ms = sender._send_producer_data(now=now)
    assert poll_timeout_ms == accumulator.config['delivery_timeout_ms']
    sender._failed_produce.assert_not_called()
    now += accumulator.config['delivery_timeout_ms']
    poll_timeout_ms = sender._send_producer_data(now=now)
    assert poll_timeout_ms > 0


def test__record_exceptions_fn(sender):
    record_exceptions_fn = sender._record_exceptions_fn(Errors.KafkaError('top-level'), [(0, 'err-0'), (3, 'err-3')], 'message')
    assert record_exceptions_fn(0) == Errors.InvalidRecordError('err-0')
    assert record_exceptions_fn(1) == Errors.KafkaError('Failed to append record because it was part of a batch which had one more more invalid records')
    assert record_exceptions_fn(2) == Errors.KafkaError('Failed to append record because it was part of a batch which had one more more invalid records')
    assert record_exceptions_fn(3) == Errors.InvalidRecordError('err-3')

    record_exceptions_fn = sender._record_exceptions_fn(Errors.KafkaError('top-level'), [(0, 'err-0')], 'message')
    assert record_exceptions_fn(0) == Errors.KafkaError('err-0')


def test_maybe_abort_batches(sender, accumulator):
    now = time.time()
    tp = TopicPartition('foo', 0)
    accumulator.append(tp, 0, b'key', b'value', [], now=now)
    sender._maybe_abort_batches(Exception('foo'))


def test__send_producer_data_waits_for_throttle_expiry(sender, accumulator, mocker):
    # Use a real connection: connection_delay() is inf while connected, so a
    # throttled node must wake the sender when the throttle expires, not when
    # the batch hits its delivery timeout.
    conn = BrokerConnection('localhost', 9092, socket.AF_INET, api_version=(2, 1))
    conn.state = ConnectionStates.CONNECTED
    conn._maybe_throttle(mocker.Mock(throttle_time_ms=1000))
    mocker.patch.dict(sender._client._conns, {0: conn})
    mocker.patch.object(sender._client, 'maybe_connect')
    mocker.patch.object(accumulator, 'ready', return_value=({0}, float('inf'), False))
    assert not sender._client.is_ready(0)
    assert sender._client.connection_delay(0) == float('inf')
    assert 900 < sender._send_producer_data() <= 1000


def test__send_producer_data_throttle_expired_during_check(sender, accumulator, mocker):
    mocker.patch.object(accumulator, 'ready', return_value=({0}, float('inf'), False))
    mocker.patch.object(sender._client, 'is_ready', side_effect=[False, True])
    mocker.patch.object(sender._client, 'connection_delay', return_value=float('inf'))
    mocker.patch.object(sender._client, 'throttle_delay', return_value=0)
    mocker.patch.object(sender._client, 'maybe_connect')
    assert sender._send_producer_data() == 0
