import pytest

from kafka.errors import ClusterAuthorizationFailedError, UnknownError
from kafka.protocol.admin import DescribeLogDirsRequest, DescribeLogDirsResponse


def test_describe_cluster(admin):
    """On modern brokers (default fixture is (4, 2)), describe_cluster
    uses DescribeClusterRequest and surfaces is_fenced per broker."""
    result = admin.describe_cluster()
    assert result['cluster_id'] == 'mock-cluster'
    assert result['controller_id'] == 0
    assert 'topics' not in result
    assert 'throttle_time_ms' not in result
    assert 'endpoint_type' not in result
    assert len(result['brokers']) == 1
    broker_info = result['brokers'][0]
    assert broker_info['broker_id'] == 0
    assert broker_info['host'] == 'localhost'
    assert broker_info['port'] == 9092
    assert broker_info['is_fenced'] is False


@pytest.mark.parametrize("broker", [(2, 7)], indirect=True)
def test_describe_cluster_fallback_to_metadata(admin):
    """On brokers that don't advertise DescribeCluster (pre-KIP-700),
    describe_cluster() falls back to MetadataRequest and reshapes the
    result to look like the DescribeCluster path (node_id -> broker_id)."""
    result = admin.describe_cluster()
    assert result['cluster_id'] == 'mock-cluster'
    assert result['controller_id'] == 0
    assert 'topics' not in result
    assert 'throttle_time_ms' not in result
    assert len(result['brokers']) == 1
    broker_info = result['brokers'][0]
    assert broker_info['broker_id'] == 0
    assert 'node_id' not in broker_info
    assert broker_info['host'] == 'localhost'
    assert broker_info['port'] == 9092


class TestDescribeLogDirsErrors:
    @pytest.mark.parametrize("broker", [(3, 2), (3, 9), (4, 3)], indirect=True)
    @pytest.mark.parametrize("error_class", [ClusterAuthorizationFailedError, UnknownError])
    def test_top_level_error_raises(self, broker, admin, error_class):
        captured = []

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured.append(DescribeLogDirsRequest.decode(
                request_bytes, version=api_version, header=True))
            assert api_version >= 3
            return DescribeLogDirsResponse(
                throttle_time_ms=0, error_code=error_class.errno, results=[])

        broker.respond_fn(DescribeLogDirsRequest, handler)
        with pytest.raises(error_class, match="broker 0"):
            admin.describe_log_dirs({}, brokers=[0])
        assert len(captured) == 1
        assert len(captured[0].topics) == 0

    @pytest.mark.parametrize("broker", [(2, 7), (3, 0), (3, 2), (3, 9), (4, 3)], indirect=True)
    def test_success_preserves_directory_and_partition_data(self, broker, admin):
        versions = []

        def handler(api_key, api_version, correlation_id, request_bytes):
            versions.append(api_version)
            request = DescribeLogDirsRequest.decode(
                request_bytes, version=api_version, header=True)
            assert len(request.topics) == 0
            directory = DescribeLogDirsResponse.DescribeLogDirsResult
            topic = directory.DescribeLogDirsTopic
            partition = topic.DescribeLogDirsPartition
            return DescribeLogDirsResponse(
                throttle_time_ms=0, error_code=0,
                results=[directory(
                    error_code=0, log_dir='/test/data', total_bytes=1024, usable_bytes=512,
                    topics=[topic(name='example', partitions=[partition(
                        partition_index=0, partition_size=123, offset_lag=2,
                        is_future_key=False)])])])

        broker.respond_fn(DescribeLogDirsRequest, handler)
        result = admin.describe_log_dirs({}, brokers=[0])
        assert len(result) == 1
        assert result[0]['broker'] == 0
        assert len(result[0]['log_dirs']) == 1
        data = result[0]['log_dirs'][0]
        assert data['error_code'] == 0
        assert data['log_dir'] == '/test/data'
        assert data['topics'] == [{'name': 'example', 'partitions': [{
            'partition_index': 0, 'partition_size': 123, 'offset_lag': 2,
            'is_future_key': False}]}]
        if versions[0] >= 4:
            assert data['total_bytes'] == 1024
            assert data['usable_bytes'] == 512
        if broker.broker_version == (2, 7):
            assert versions[0] < 3

    @pytest.mark.parametrize("broker", [(2, 7), (3, 0), (3, 2), (3, 9), (4, 3)], indirect=True)
    def test_directory_error_remains_in_result(self, broker, admin):
        directory = DescribeLogDirsResponse.DescribeLogDirsResult
        broker.respond(DescribeLogDirsRequest, DescribeLogDirsResponse(
            throttle_time_ms=0, error_code=0,
            results=[directory(error_code=56, log_dir='/test/offline', topics=[])]))
        result = admin.describe_log_dirs({}, brokers=[0])
        assert result[0]['broker'] == 0
        assert result[0]['log_dirs'][0]['error_code'] == 56
        assert result[0]['log_dirs'][0]['log_dir'] == '/test/offline'
        assert result[0]['log_dirs'][0]['topics'] == []

    def test_empty_broker_selection_does_not_send(self, broker, admin):
        result = admin.describe_log_dirs({}, brokers=[])
        assert result == []
