import uuid

import pytest

from kafka.admin import OffsetSpec, KafkaAdminClient
from kafka.admin._partitions import PartitionAdminMixin
from kafka.errors import (
    InvalidPartitionsError,
    NotLeaderForPartitionError,
    UnknownTopicOrPartitionError,
    IncompatibleBrokerVersion,
)
from kafka.protocol.admin import (
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse,
    DeleteRecordsRequest, DeleteRecordsResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse,
)
from kafka.protocol.consumer import ListOffsetsRequest, ListOffsetsResponse
from kafka.protocol.metadata import MetadataResponse
from kafka.structs import TopicPartition, OffsetAndTimestamp


# ---------------------------------------------------------------------------
# alter_partition_reassignments
# ---------------------------------------------------------------------------


class TestAlterPartitionReassignmentsMockBroker:
    def test_success_returns_per_partition_none(self, broker, admin):
        Topic = AlterPartitionReassignmentsResponse.ReassignableTopicResponse
        Partition = Topic.ReassignablePartitionResponse
        broker.respond(
            AlterPartitionReassignmentsRequest,
            AlterPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=0,
                error_message=None,
                responses=[
                    Topic(
                        name='topic-a',
                        partitions=[
                            Partition(partition_index=0, error_code=0, error_message=None),
                            Partition(partition_index=1, error_code=0, error_message=None),
                        ],
                    ),
                ],
            ),
        )

        result = admin.alter_partition_reassignments({
            TopicPartition('topic-a', 0): [1, 2, 3],
            TopicPartition('topic-a', 1): [4, 5, 6],
        })

        assert result == {
            TopicPartition('topic-a', 0): None,
            TopicPartition('topic-a', 1): None,
        }

    def test_cancel_reassignment_sends_null_replicas(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = AlterPartitionReassignmentsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return AlterPartitionReassignmentsResponse(
                throttle_time_ms=0, error_code=0, error_message=None, responses=[])

        broker.respond_fn(AlterPartitionReassignmentsRequest, handler)

        admin.alter_partition_reassignments({
            TopicPartition('topic-a', 0): None,
            TopicPartition('topic-a', 1): [4, 5],
        })

        req = captured['request']
        assert len(req.topics) == 1
        assert req.topics[0].name == 'topic-a'
        by_index = {p.partition_index: p for p in req.topics[0].partitions}
        assert by_index[0].replicas is None
        assert list(by_index[1].replicas) == [4, 5]

    def test_partition_level_error_returned_in_dict(self, broker, admin):
        Topic = AlterPartitionReassignmentsResponse.ReassignableTopicResponse
        Partition = Topic.ReassignablePartitionResponse
        broker.respond(
            AlterPartitionReassignmentsRequest,
            AlterPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=0,
                error_message=None,
                responses=[
                    Topic(
                        name='topic-a',
                        partitions=[
                            Partition(partition_index=0, error_code=0, error_message=None),
                            Partition(partition_index=1, error_code=37,
                                      error_message='bad partition'),
                        ],
                    ),
                ],
            ),
        )

        result = admin.alter_partition_reassignments({
            TopicPartition('topic-a', 0): [1, 2, 3],
            TopicPartition('topic-a', 1): [4, 5, 6],
        })

        assert result == {
            TopicPartition('topic-a', 0): None,
            TopicPartition('topic-a', 1): InvalidPartitionsError,
        }

    def test_top_level_error_raises(self, broker, admin):
        broker.respond(
            AlterPartitionReassignmentsRequest,
            AlterPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=38,  # ClusterAuthorizationFailedError
                error_message='not authorized',
                responses=[],
            ),
        )

        with pytest.raises(Exception):
            admin.alter_partition_reassignments({
                TopicPartition('topic-a', 0): [1, 2, 3],
            })

    def test_empty_replica_list_rejected(self, broker, admin):
        with pytest.raises(ValueError, match='non-empty'):
            admin.alter_partition_reassignments({
                TopicPartition('topic-a', 0): [],
            })

    def test_non_int_replica_rejected(self, broker, admin):
        with pytest.raises(ValueError, match='int broker_ids'):
            admin.alter_partition_reassignments({
                TopicPartition('topic-a', 0): ['1', '2', '3'],
            })

    def test_missing_partition_response_is_absent(self, broker, admin):
        broker.respond(
            AlterPartitionReassignmentsRequest,
            AlterPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=0,
                error_message=None,
                responses=[],
            ),
        )

        result = admin.alter_partition_reassignments({
            TopicPartition('topic-a', 0): [1, 2, 3],
        })

        assert result == {}


# ---------------------------------------------------------------------------
# list_partition_reassignments
# ---------------------------------------------------------------------------


class TestListPartitionReassignmentsMockBroker:
    def test_returns_tp_to_reassignment_dict(self, broker, admin):
        Topic = ListPartitionReassignmentsResponse.OngoingTopicReassignment
        Partition = Topic.OngoingPartitionReassignment
        broker.respond(
            ListPartitionReassignmentsRequest,
            ListPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=0,
                error_message=None,
                topics=[
                    Topic(
                        name='topic-a',
                        partitions=[
                            Partition(
                                partition_index=0,
                                replicas=[1, 2, 3],
                                adding_replicas=[4],
                                removing_replicas=[1],
                            ),
                            Partition(
                                partition_index=1,
                                replicas=[2, 3, 4],
                                adding_replicas=[],
                                removing_replicas=[],
                            ),
                        ],
                    ),
                ],
            ),
        )

        result = admin.list_partition_reassignments()

        assert result == {
            TopicPartition('topic-a', 0): {
                'replicas': [1, 2, 3],
                'adding_replicas': [4],
                'removing_replicas': [1],
            },
            TopicPartition('topic-a', 1): {
                'replicas': [2, 3, 4],
                'adding_replicas': [],
                'removing_replicas': [],
            },
        }

    def test_none_topic_partitions_sends_null_topics(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = ListPartitionReassignmentsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return ListPartitionReassignmentsResponse(
                throttle_time_ms=0, error_code=0, error_message=None, topics=[])

        broker.respond_fn(ListPartitionReassignmentsRequest, handler)

        admin.list_partition_reassignments()

        assert captured['request'].topics is None

    def test_dict_input_encodes_topic_partitions(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = ListPartitionReassignmentsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return ListPartitionReassignmentsResponse(
                throttle_time_ms=0, error_code=0, error_message=None, topics=[])

        broker.respond_fn(ListPartitionReassignmentsRequest, handler)

        admin.list_partition_reassignments({'topic-a': [0, 1], 'topic-b': [2]})

        topics = {t.name: list(t.partition_indexes) for t in captured['request'].topics}
        assert topics == {'topic-a': [0, 1], 'topic-b': [2]}

    def test_tp_list_input_groups_by_topic(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = ListPartitionReassignmentsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return ListPartitionReassignmentsResponse(
                throttle_time_ms=0, error_code=0, error_message=None, topics=[])

        broker.respond_fn(ListPartitionReassignmentsRequest, handler)

        admin.list_partition_reassignments([
            TopicPartition('topic-a', 0),
            TopicPartition('topic-a', 1),
            TopicPartition('topic-b', 5),
        ])

        topics = {t.name: sorted(t.partition_indexes) for t in captured['request'].topics}
        assert topics == {'topic-a': [0, 1], 'topic-b': [5]}

    def test_top_level_error_raises(self, broker, admin):
        broker.respond(
            ListPartitionReassignmentsRequest,
            ListPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=29,  # TopicAuthorizationFailedError
                error_message='not authorized',
                topics=[],
            ),
        )

        with pytest.raises(Exception) as exc_info:
            admin.list_partition_reassignments()
        assert 'not authorized' in str(exc_info.value)

    def test_not_controller_retries(self, broker, admin):
        Topic = ListPartitionReassignmentsResponse.OngoingTopicReassignment
        Partition = Topic.OngoingPartitionReassignment
        # First response: NotControllerError. After controller refresh, success.
        broker.respond(
            ListPartitionReassignmentsRequest,
            ListPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=41,  # NotControllerError
                error_message='not controller',
                topics=[],
            ),
        )
        broker.respond(
            ListPartitionReassignmentsRequest,
            ListPartitionReassignmentsResponse(
                throttle_time_ms=0,
                error_code=0,
                error_message=None,
                topics=[
                    Topic(
                        name='topic-a',
                        partitions=[
                            Partition(
                                partition_index=0,
                                replicas=[1, 2, 3],
                                adding_replicas=[4],
                                removing_replicas=[1],
                            ),
                        ],
                    ),
                ],
            ),
        )

        result = admin.list_partition_reassignments()
        assert result == {
            TopicPartition('topic-a', 0): {
                'replicas': [1, 2, 3],
                'adding_replicas': [4],
                'removing_replicas': [1],
            },
        }


# ---------------------------------------------------------------------------
# describe_topic_partitions
# ---------------------------------------------------------------------------


class TestDescribeTopicPartitionsMockBroker:
    def test_returns_topic_partition_details(self, broker, admin):
        topic_id = uuid.uuid4()
        Topic = DescribeTopicPartitionsResponse.DescribeTopicPartitionsResponseTopic
        Partition = Topic.DescribeTopicPartitionsResponsePartition
        broker.respond(
            DescribeTopicPartitionsRequest,
            DescribeTopicPartitionsResponse(
                throttle_time_ms=0,
                topics=[
                    Topic(
                        error_code=0,
                        name='topic-a',
                        topic_id=topic_id,
                        is_internal=False,
                        partitions=[
                            Partition(
                                error_code=0,
                                partition_index=0,
                                leader_id=1,
                                leader_epoch=5,
                                replica_nodes=[1, 2, 3],
                                isr_nodes=[1, 2],
                                eligible_leader_replicas=[3],
                                last_known_elr=[2],
                                offline_replicas=[],
                            ),
                        ],
                        topic_authorized_operations=-2147483648,
                    ),
                ],
                next_cursor=None,
            ),
        )

        result = admin.describe_topic_partitions(['topic-a'])

        assert result['next_cursor'] is None
        assert len(result['topics']) == 1
        t = result['topics'][0]
        assert t['name'] == 'topic-a'
        assert t['topic_id'] == topic_id
        assert t['is_internal'] is False
        assert t['partitions'][0]['partition_index'] == 0
        assert t['partitions'][0]['leader_id'] == 1
        assert t['partitions'][0]['eligible_leader_replicas'] == [3]
        assert t['partitions'][0]['last_known_elr'] == [2]

    def test_pagination_cursor_returned(self, broker, admin):
        Cursor = DescribeTopicPartitionsResponse.Cursor
        broker.respond(
            DescribeTopicPartitionsRequest,
            DescribeTopicPartitionsResponse(
                throttle_time_ms=0,
                topics=[],
                next_cursor=Cursor(topic_name='topic-next', partition_index=5),
            ),
        )
        result = admin.describe_topic_partitions(['topic-a'])
        assert result['next_cursor'] == {'topic_name': 'topic-next', 'partition_index': 5}

    def test_request_encodes_topics_and_limit(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = DescribeTopicPartitionsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return DescribeTopicPartitionsResponse(
                throttle_time_ms=0, topics=[], next_cursor=None)

        broker.respond_fn(DescribeTopicPartitionsRequest, handler)

        admin.describe_topic_partitions(
            ['topic-a', 'topic-b'], response_partition_limit=100)

        req = captured['request']
        assert [t.name for t in req.topics] == ['topic-a', 'topic-b']
        assert req.response_partition_limit == 100
        assert req.cursor is None

    def test_request_encodes_cursor(self, broker, admin):
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            decoded = DescribeTopicPartitionsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = decoded
            return DescribeTopicPartitionsResponse(
                throttle_time_ms=0, topics=[], next_cursor=None)

        broker.respond_fn(DescribeTopicPartitionsRequest, handler)

        admin.describe_topic_partitions(
            ['topic-a'],
            cursor={'topic_name': 'topic-a', 'partition_index': 3})

        cursor = captured['request'].cursor
        assert cursor is not None
        assert cursor.topic_name == 'topic-a'
        assert cursor.partition_index == 3


# ---------------------------------------------------------------------------
# list_partition_offsets
# ---------------------------------------------------------------------------


def _set_metadata_for_topic(broker, name, num_partitions, leader_id=0, brokers=None):
    Topic = MetadataResponse.MetadataResponseTopic
    Partition = Topic.MetadataResponsePartition
    if brokers is None:
        Broker = MetadataResponse.MetadataResponseBroker
        brokers = [Broker(node_id=0, host=broker.host, port=broker.port, rack=None)]
    broker.set_metadata(
        topics=[Topic(
            version=8, error_code=0, name=name, is_internal=False,
            partitions=[
                Partition(version=8, error_code=0, partition_index=i,
                          leader_id=leader_id if not isinstance(leader_id, dict) else leader_id[i],
                          leader_epoch=0,
                          replica_nodes=[0], isr_nodes=[0], offline_replicas=[])
                for i in range(num_partitions)
            ])],
        brokers=brokers,
    )


def _list_offsets_response(per_partition):
    """per_partition: list of (topic, partition, offset, timestamp, leader_epoch, error_code)."""
    Topic = ListOffsetsResponse.ListOffsetsTopicResponse
    Partition = Topic.ListOffsetsPartitionResponse
    by_topic = {}
    for topic, partition, offset, ts, le, err in per_partition:
        by_topic.setdefault(topic, []).append(Partition(
            partition_index=partition, error_code=err, timestamp=ts,
            offset=offset, leader_epoch=le))
    return ListOffsetsResponse(
        throttle_time_ms=0,
        topics=[Topic(name=t, partitions=parts) for t, parts in by_topic.items()],
    )


class TestListPartitionOffsetsMockBroker:
    def test_returns_result_info(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=2)
        broker.respond(
            ListOffsetsRequest,
            _list_offsets_response([
                ('topic-a', 0, 100, 1234, 5, 0),
                ('topic-a', 1, 200, 5678, 7, 0),
            ]),
        )

        result = admin.list_partition_offsets({
            TopicPartition('topic-a', 0): OffsetSpec.EARLIEST,
            TopicPartition('topic-a', 1): OffsetSpec.LATEST,
        })

        assert result == {
            TopicPartition('topic-a', 0): OffsetAndTimestamp(
                offset=100, timestamp=1234, leader_epoch=5),
            TopicPartition('topic-a', 1): OffsetAndTimestamp(
                offset=200, timestamp=5678, leader_epoch=7),
        }

    def test_request_uses_spec_timestamp_sentinels(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=2)
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured['version'] = api_version
            captured['request'] = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            return _list_offsets_response([
                ('topic-a', 0, 0, -1, -1, 0),
                ('topic-a', 1, 0, -1, -1, 0),
            ])

        broker.respond_fn(ListOffsetsRequest, handler)

        admin.list_partition_offsets({
            TopicPartition('topic-a', 0): OffsetSpec.EARLIEST,
            TopicPartition('topic-a', 1): OffsetSpec.LATEST,
        })

        req = captured['request']
        assert req.replica_id == -1
        assert req.isolation_level == 0
        topic = req.topics[0]
        timestamps = {p.partition_index: p.timestamp for p in topic.partitions}
        assert timestamps == {0: -2, 1: -1}

    def test_offset_timestamp_passed_through(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured['request'] = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            return _list_offsets_response([('topic-a', 0, 42, 1700000000, 0, 0)])

        broker.respond_fn(ListOffsetsRequest, handler)

        result = admin.list_partition_offsets({
            TopicPartition('topic-a', 0): 1700000000,
        })

        assert captured['request'].topics[0].partitions[0].timestamp == 1700000000
        assert result[TopicPartition('topic-a', 0)].offset == 42

    def test_groups_partitions_by_leader(self, broker, admin):
        # Two partitions, two different leaders => two requests.
        Broker = MetadataResponse.MetadataResponseBroker
        Topic = MetadataResponse.MetadataResponseTopic
        Partition = Topic.MetadataResponsePartition
        broker.set_metadata(
            topics=[Topic(
                version=8, error_code=0, name='topic-a', is_internal=False,
                partitions=[
                    Partition(version=8, error_code=0, partition_index=0,
                              leader_id=0, leader_epoch=0,
                              replica_nodes=[0], isr_nodes=[0], offline_replicas=[]),
                    Partition(version=8, error_code=0, partition_index=1,
                              leader_id=1, leader_epoch=0,
                              replica_nodes=[1], isr_nodes=[1], offline_replicas=[]),
                ])],
            brokers=[
                Broker(node_id=0, host=broker.host, port=broker.port, rack=None),
                Broker(node_id=1, host=broker.host, port=broker.port, rack=None),
            ],
        )
        admin._manager.bootstrap()

        captured = []

        def handler(api_key, api_version, correlation_id, request_bytes):
            req = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured.append(req)
            partitions = [(t.name, p.partition_index, 0, -1, -1, 0)
                          for t in req.topics for p in t.partitions]
            return _list_offsets_response(partitions)

        broker.respond_fn(ListOffsetsRequest, handler)
        broker.respond_fn(ListOffsetsRequest, handler)
        try:
            admin.list_partition_offsets({
                TopicPartition('topic-a', 0): OffsetSpec.LATEST,
                TopicPartition('topic-a', 1): OffsetSpec.LATEST,
            })
        finally:
            admin.close()

        # One request per leader, each carrying exactly one partition.
        assert len(captured) == 2
        for req in captured:
            assert sum(len(t.partitions) for t in req.topics) == 1

    def test_partition_error_raises(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        broker.respond(
            ListOffsetsRequest,
            _list_offsets_response([
                ('topic-a', 0, -1, -1, -1, UnknownTopicOrPartitionError.errno),
            ]),
        )

        with pytest.raises(UnknownTopicOrPartitionError):
            admin.list_partition_offsets({
                TopicPartition('topic-a', 0): OffsetSpec.LATEST,
            })

    def test_unknown_partition_raises(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        with pytest.raises(UnknownTopicOrPartitionError):
            admin.list_partition_offsets({
                TopicPartition('topic-a', 99): OffsetSpec.LATEST,
            })

    @pytest.mark.parametrize("broker", [(2, 7)], indirect=True)
    def test_max_timestamp_requires_v7(self, broker, admin):
        # (2, 7) broker -> ListOffsets max v6 -> MAX_TIMESTAMP unsupported
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        with pytest.raises(IncompatibleBrokerVersion):
            admin.list_partition_offsets({
                TopicPartition('topic-a', 0): OffsetSpec.MAX_TIMESTAMP,
            })

    def test_invalid_timestamp_raises(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        with pytest.raises(ValueError):
            admin.list_partition_offsets({TopicPartition('topic-a', 0): -100}, 0)

    def test_invalid_isolation_level_raises(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        with pytest.raises(ValueError):
            admin.list_partition_offsets(
                {TopicPartition('topic-a', 0): OffsetSpec.LATEST},
                isolation_level='wat',
            )

    def test_empty_input_is_noop(self, broker, admin):
        assert admin.list_partition_offsets({}) == {}

    def test_int_timestamp_accepted_directly(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured['request'] = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            return _list_offsets_response([('topic-a', 0, 0, -1, -1, 0)])

        broker.respond_fn(ListOffsetsRequest, handler)

        admin.list_partition_offsets({TopicPartition('topic-a', 0): -2})

        assert captured['request'].topics[0].partitions[0].timestamp == -2

    def test_read_committed_uses_isolation_level_1(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        captured = {}

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured['request'] = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            return _list_offsets_response([('topic-a', 0, 0, -1, -1, 0)])

        broker.respond_fn(ListOffsetsRequest, handler)

        admin.list_partition_offsets(
            {TopicPartition('topic-a', 0): OffsetSpec.LATEST},
            isolation_level='read_committed',
        )

        assert captured['request'].isolation_level == 1



class TestLegacyListPartitionOffsets:
    @pytest.mark.parametrize("broker", [(0, 10, 0)], indirect=True)
    @pytest.mark.parametrize("spec,wire_offsets,expected_offset", [
        (OffsetSpec.EARLIEST, [0], 0),
        (OffsetSpec.LATEST, [42], 42),
        (1234, [12], 12),
        (0, [], -1),
    ], ids=['earliest-zero', 'latest', 'timestamp', 'no-matching-offset'])
    def test_v0_returns_broker_offset(self, broker, admin, spec, wire_offsets,
                                      expected_offset):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        captured = {}
        topic_type = ListOffsetsResponse.ListOffsetsTopicResponse
        partition_type = topic_type.ListOffsetsPartitionResponse

        def handler(api_key, api_version, correlation_id, request_bytes):
            captured['version'] = api_version
            req = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            captured['request'] = req
            return ListOffsetsResponse(topics=[
                topic_type(name=t.name, partitions=[
                    partition_type(partition_index=p.partition_index,
                                   error_code=0,
                                   old_style_offsets=wire_offsets)
                    for p in t.partitions])
                for t in req.topics])

        broker.respond_fn(ListOffsetsRequest, handler)
        tp = TopicPartition('topic-a', 0)
        result = admin.list_partition_offsets({tp: spec})
        assert captured['version'] == 0
        part = captured['request'].topics[0].partitions[0]
        assert part.max_num_offsets == 1
        assert part.timestamp == spec
        assert result == {tp: OffsetAndTimestamp(expected_offset, -1, None)}

    @pytest.mark.parametrize("broker", [(0, 10, 0)], indirect=True)
    def test_v0_keeps_each_partition_offset(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=2)
        topic_type = ListOffsetsResponse.ListOffsetsTopicResponse
        partition_type = topic_type.ListOffsetsPartitionResponse
        offsets = {0: 10, 1: 42}

        def handler(api_key, api_version, correlation_id, request_bytes):
            assert api_version == 0
            req = ListOffsetsRequest.decode(
                request_bytes, version=api_version, header=True)
            return ListOffsetsResponse(topics=[
                topic_type(name=t.name, partitions=[
                    partition_type(partition_index=p.partition_index,
                                   error_code=0,
                                   old_style_offsets=[offsets[p.partition_index]])
                    for p in t.partitions])
                for t in req.topics])

        broker.respond_fn(ListOffsetsRequest, handler)
        tp0, tp1 = TopicPartition('topic-a', 0), TopicPartition('topic-a', 1)
        result = admin.list_partition_offsets({
            tp0: OffsetSpec.EARLIEST, tp1: OffsetSpec.LATEST})
        assert result == {tp0: OffsetAndTimestamp(10, -1, None),
                          tp1: OffsetAndTimestamp(42, -1, None)}

    @pytest.mark.parametrize("broker", [(0, 10, 0)], indirect=True)
    def test_v0_partition_error_still_raises(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        topic_type = ListOffsetsResponse.ListOffsetsTopicResponse
        partition_type = topic_type.ListOffsetsPartitionResponse
        broker.respond(ListOffsetsRequest, ListOffsetsResponse(topics=[
            topic_type(name='topic-a', partitions=[
                partition_type(partition_index=0,
                               error_code=UnknownTopicOrPartitionError.errno,
                               old_style_offsets=[])])]))
        with pytest.raises(UnknownTopicOrPartitionError):
            admin.list_partition_offsets({
                TopicPartition('topic-a', 0): OffsetSpec.LATEST})

    @pytest.mark.parametrize("version", range(
        ListOffsetsResponse.min_version, ListOffsetsResponse.max_version + 1))
    def test_wire_versions_keep_offset_and_zero_values(self, version):
        topic_type = ListOffsetsResponse.ListOffsetsTopicResponse
        partition_type = topic_type.ListOffsetsPartitionResponse
        response = ListOffsetsResponse(throttle_time_ms=0, topics=[
            topic_type(name='topic-a', partitions=[
                partition_type(partition_index=0, error_code=0,
                               old_style_offsets=[42] if version == 0 else [],
                               offset=42, timestamp=0, leader_epoch=0)])])
        decoded = ListOffsetsResponse.decode(response.encode(version=version),
                                             version=version)
        result = PartitionAdminMixin._list_partition_offsets_process_response(
            decoded)
        assert result == {TopicPartition('topic-a', 0): OffsetAndTimestamp(
            42, -1 if version == 0 else 0, 0 if version >= 4 else None)}


def _delete_records_response(per_partition):
    """per_partition: list of (topic, partition, low_watermark, error_code)."""
    Topic = DeleteRecordsResponse.DeleteRecordsTopicResult
    Partition = Topic.DeleteRecordsPartitionResult
    by_topic = {}
    for topic, partition, lwm, err in per_partition:
        by_topic.setdefault(topic, []).append(Partition(
            partition_index=partition, low_watermark=lwm, error_code=err))
    return DeleteRecordsResponse(
        throttle_time_ms=0,
        topics=[Topic(name=t, partitions=parts) for t, parts in by_topic.items()],
    )


# ---------------------------------------------------------------------------
# NotLeaderForPartitionError retry
# ---------------------------------------------------------------------------


class TestListPartitionOffsetsNotLeaderRetry:
    def test_retries_on_not_leader_then_succeeds(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        # First response: NotLeaderForPartitionError. Second: success.
        broker.respond(
            ListOffsetsRequest,
            _list_offsets_response([
                ('topic-a', 0, -1, -1, -1, NotLeaderForPartitionError.errno),
            ]),
        )
        broker.respond(
            ListOffsetsRequest,
            _list_offsets_response([('topic-a', 0, 42, -1, -1, 0)]),
        )

        result = admin.list_partition_offsets({
            TopicPartition('topic-a', 0): OffsetSpec.LATEST,
        })

        assert result[TopicPartition('topic-a', 0)].offset == 42

    def test_persistent_not_leader_raises_after_timeout(self, broker):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)

        def handler(api_key, api_version, correlation_id, request_bytes):
            return _list_offsets_response([
                ('topic-a', 0, -1, -1, -1, NotLeaderForPartitionError.errno),
            ])
        # Always respond with NotLeader.
        broker.respond_fn(ListOffsetsRequest, handler)
        # Wide enough to outlive the bounded retry below.
        for _ in range(20):
            broker.respond_fn(ListOffsetsRequest, handler)

        admin = KafkaAdminClient(
            kafka_client=broker.client_factory(),
            bootstrap_servers='%s:%d' % (broker.host, broker.port),
            request_timeout_ms=200,
            retry_backoff_ms=10,
        )
        try:
            with pytest.raises(NotLeaderForPartitionError):
                admin.list_partition_offsets({
                    TopicPartition('topic-a', 0): OffsetSpec.LATEST,
                })
        finally:
            admin.close()


class TestDeleteRecordsMockBroker:
    def test_success_returns_partition_results(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=2)
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([
                ('topic-a', 0, 100, 0),
                ('topic-a', 1, 200, 0),
            ]),
        )

        result = admin.delete_records({
            TopicPartition('topic-a', 0): 100,
            TopicPartition('topic-a', 1): 200,
        })

        assert result[TopicPartition('topic-a', 0)]['low_watermark'] == 100
        assert result[TopicPartition('topic-a', 1)]['low_watermark'] == 200

    def test_retries_not_leader_then_succeeds(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        # First request returns NotLeaderForPartitionError. Second succeeds.
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([
                ('topic-a', 0, -1, NotLeaderForPartitionError.errno),
            ]),
        )
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([('topic-a', 0, 50, 0)]),
        )

        result = admin.delete_records({TopicPartition('topic-a', 0): 50})

        assert result[TopicPartition('topic-a', 0)]['error_code'] == 0
        assert result[TopicPartition('topic-a', 0)]['low_watermark'] == 50

    def test_mixed_success_and_not_leader_retries_only_failed(self, broker, admin):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=2)
        # First call: p0 succeeds, p1 is NotLeader. Retry: p1 succeeds.
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([
                ('topic-a', 0, 10, 0),
                ('topic-a', 1, -1, NotLeaderForPartitionError.errno),
            ]),
        )
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([('topic-a', 1, 20, 0)]),
        )

        result = admin.delete_records({
            TopicPartition('topic-a', 0): 10,
            TopicPartition('topic-a', 1): 20,
        })

        assert result[TopicPartition('topic-a', 0)]['low_watermark'] == 10
        assert result[TopicPartition('topic-a', 1)]['low_watermark'] == 20

    def test_partition_leader_id_disables_retry(self, broker, admin):
        # When the caller pins the leader, NotLeader is surfaced as-is.
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)
        broker.respond(
            DeleteRecordsRequest,
            _delete_records_response([
                ('topic-a', 0, -1, NotLeaderForPartitionError.errno),
            ]),
        )

        with pytest.raises(NotLeaderForPartitionError):
            admin.delete_records(
                {TopicPartition('topic-a', 0): 100},
                partition_leader_id=0,
            )

    def test_persistent_not_leader_reports_error_after_timeout(self, broker):
        _set_metadata_for_topic(broker, 'topic-a', num_partitions=1)

        def handler(api_key, api_version, correlation_id, request_bytes):
            return _delete_records_response([
                ('topic-a', 0, -1, NotLeaderForPartitionError.errno),
            ])
        for _ in range(20):
            broker.respond_fn(DeleteRecordsRequest, handler)

        admin = KafkaAdminClient(
            kafka_client=broker.client_factory(),
            bootstrap_servers='%s:%d' % (broker.host, broker.port),
            request_timeout_ms=200,
            retry_backoff_ms=10,
        )
        try:
            with pytest.raises(NotLeaderForPartitionError):
                admin.delete_records({TopicPartition('topic-a', 0): 100})
        finally:
            admin.close()
