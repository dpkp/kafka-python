import pytest

from kafka.admin import KafkaAdminClient
from kafka.errors import KafkaConfigurationError, RequestTimedOutError
from kafka.protocol.admin import (
    CreatePartitionsRequest, CreatePartitionsResponse,
    CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse,
)


def test_default_api_timeout_smaller_than_request_timeout_raises():
    # Validation runs before bootstrap/network, so no broker is needed.
    with pytest.raises(KafkaConfigurationError):
        KafkaAdminClient(bootstrap_servers='localhost:9092',
                         request_timeout_ms=70000, default_api_timeout_ms=60000)


@pytest.mark.parametrize('timeout_ms', [None, 0, 25])
@pytest.mark.parametrize('operation', ['create_topics', 'delete_topics', 'create_partitions'])
@pytest.mark.parametrize('error_code', [0, 7])
def test_admin_request_preserves_explicit_timeout(broker, admin, timeout_ms, operation, error_code):
    """Only None selects the default; zero must reach the broker unchanged."""
    captured = []
    topic = 'timeout-test'

    if operation == 'create_topics':
        request_type, response_type = CreateTopicsRequest, CreateTopicsResponse
        result = response_type.CreatableTopicResult(
            name=topic, error_code=error_code, error_message=None,
            num_partitions=1, replication_factor=1, configs=[])
        response = response_type(throttle_time_ms=0, topics=[result])
        args = {topic: {'num_partitions': 1, 'replication_factor': 1}}
    elif operation == 'delete_topics':
        request_type, response_type = DeleteTopicsRequest, DeleteTopicsResponse
        result = response_type.DeletableTopicResult(
            name=topic, error_code=error_code, error_message=None)
        response = response_type(throttle_time_ms=0, responses=[result])
        args = [topic]
    else:
        request_type, response_type = CreatePartitionsRequest, CreatePartitionsResponse
        result = response_type.CreatePartitionsTopicResult(
            name=topic, error_code=error_code, error_message=None)
        response = response_type(throttle_time_ms=0, results=[result])
        args = {topic: 2}

    def handler(api_key, api_version, correlation_id, request_bytes):
        request = request_type.decode(request_bytes, version=api_version, header=True)
        captured.append(request)
        return response

    broker.respond_fn(request_type, handler)
    method = getattr(admin, operation)
    if error_code:
        with pytest.raises(RequestTimedOutError):
            method(args, timeout_ms=timeout_ms)
    else:
        returned = method(args, timeout_ms=timeout_ms)
        if operation == 'create_partitions':
            results = returned.results
            assert [(item.name, item.error_code) for item in results] == [(topic, 0)]
        else:
            assert [(item['name'], item['error_code'])
                    for item in returned['topics']] == [(topic, 0)]

    assert len(captured) == 1
    expected = admin.config['request_timeout_ms'] if timeout_ms is None else timeout_ms
    assert captured[0].timeout_ms == expected
