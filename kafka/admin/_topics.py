"""Topic management mixin for KafkaAdminClient.

Also defines NewTopic data class.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING
import uuid

import kafka.errors as Errors
from kafka.errors import IncompatibleBrokerVersion
from kafka.protocol.admin import CreateTopicsRequest, DeleteTopicsRequest
from ._configs import ConfigResourceType

if TYPE_CHECKING:
    from kafka.net.manager import KafkaConnectionManager

log = logging.getLogger(__name__)


class TopicAdminMixin:
    """Mixin providing topic management methods for KafkaAdminClient."""
    _manager: KafkaConnectionManager
    config: dict

    def list_topics(self):
        """Retrieve a list of all topic names in the cluster.

        Returns:
            A list of topic name strings.
        """
        metadata = self._net.run(self._get_cluster_metadata, None)
        return [t['name'] for t in metadata['topics']]

    def describe_topics(self, topics=None):
        """Fetch metadata for the specified topics or all topics if None.

        Keyword Arguments:
            topics (list, optional): A list of topic names or
                :class:`uuid.UUID` topic ids (KIP-516). Strings and UUIDs may
                be mixed. Describing by id requires broker >= 2.8
                (MetadataRequest v12+); name-based describe works on any
                broker. If None, metadata for all topics is retrieved.

        Returns:
            A list of dicts describing each topic (including partition info).
        """
        metadata = self._net.run(self._get_cluster_metadata, topics)
        return metadata['topics']

    @staticmethod
    def _process_create_topics_input(new_topics):
        _Topic = CreateTopicsRequest.CreatableTopic
        _Assignment = _Topic.CreatableReplicaAssignment
        _Config = _Topic.CreatableTopicConfig
        topics = []
        if isinstance(new_topics, dict):
            # {topic_name: {num_partitions:, replication_factor:, assignments: {partition: [broker_ids]}, configs: {key: value}}
            for topic, data in new_topics.items():
                configs = data.get('configs', {})
                topics.append(_Topic(
                    name=topic,
                    num_partitions=data.get('num_partitions', -1),
                    replication_factor=data.get('replication_factor', -1),
                    assignments=[_Assignment(partition_index=partition_id, broker_ids=replicas)
                                 for partition_id, replicas in data.get('assignments', {}).items()],
                    configs=[_Config(name=config_key, value=config_value)
                             for config_key, config_value in data.get('configs', {}).items()]
                ))
        elif all(isinstance(v, str) for v in new_topics):
            for new_topic in new_topics:
                topics.append(_Topic(name=new_topic, num_partitions=-1, replication_factor=-1))
        else:
            if all(isinstance(v, NewTopic) for v in new_topics):
                for new_topic in new_topics:
                    topics.append(_Topic(
                        name=new_topic.name,
                        num_partitions=new_topic.num_partitions,
                        replication_factor=new_topic.replication_factor,
                        assignments=[_Assignment(partition_index=partition_id, broker_ids=replicas)
                                     for partition_id, replicas in new_topic.replica_assignments.items()],
                        configs=[_Config(name=config_key, value=config_value)
                                 for config_key, config_value in new_topic.topic_configs.items()]
                    ))
        if not topics:
            raise ValueError(f"No valid topics found in new_topics: {new_topics}")
        return topics

    def create_topics(self, new_topics, timeout_ms=None, validate_only=False, raise_errors=True,
                      wait_for_metadata=False):
        """Create new topics in the cluster.

        Arguments:
            new_topics: A list of topic names, or a dict mapping each topic
                name to a dict of options (all keys optional)::

                    {topic_name: {num_partitions: int (default -1),
                                  replication_factor: int (default -1),
                                  assignments: {partition_id: [broker_ids]},
                                  configs: {key: value}}}

                List of NewTopic objects is deprecated.
                Note: for brokers < 2.4, num_partitions and replication_factor
                are required and must be provided via dict or [NewTopic].

        Keyword Arguments:
            timeout_ms (numeric, optional): Milliseconds to wait for new topics to be created
                before the broker returns.
            validate_only (bool, optional): If True, don't actually create new topics.
                Not supported by all versions. Default: False
            raise_errors (bool, optional): Whether to raise errors as exceptions. Default True.
            wait_for_metadata (bool, optional): If True, block until each new topic is visible
                in broker metadata with a leader assigned for every partition. Default: False

        Returns:
            dict of CreateTopicsResponse key/vals.
        """
        if validate_only and wait_for_metadata:
            raise ValueError('validate_only and wait_for_metadata are mutually exclusive')
        timeout_ms = self._validate_timeout(timeout_ms)
        if validate_only and self._manager.broker_version < (0, 10, 2):
            raise IncompatibleBrokerVersion(
                "validate_only requires CreateTopicsRequest >= v1, which is not supported by Kafka {}."
                .format(self._manager.broker_version))

        topics = self._process_create_topics_input(new_topics)
        if self._manager.broker_version < (2, 4):
            if any(topic.num_partitions == -1 or topic.replication_factor == -1 for topic in topics):
                raise IncompatibleBrokerVersion(
                    "Broker version {} requires explicit num_partitions and replication_factor"
                    .format(self._manager.broker_version))

        request = CreateTopicsRequest(
            topics=topics,
            timeout_ms=timeout_ms,
            validate_only=validate_only,
        )
        def response_errors(r):
            for topic in r.topics:
                yield Errors.for_code(topic.error_code)
        response = self._net.run(self._send_request_to_controller, request, response_errors, raise_errors)
        if wait_for_metadata:
            self.wait_for_topics([new_topic.name for new_topic in request.topics])
        result = response.to_dict()
        result.pop('throttle_time_ms', None)
        for topic in result['topics']:
            configs = topic.pop('configs', None)
            if configs:
                processed_configs = {}
                for config in configs:
                    name = self._process_config(config, ConfigResourceType.TOPIC)
                    processed_configs[name] = config
                topic['configs'] = processed_configs
        return result

    def wait_for_topics(self, topic_names, timeout_ms=10000):
        """Block until each of the given topics is ready to use.

        CreateTopicsResponse only confirms that the broker accepted the create
        request; propagating the new topics into the broker's metadata cache --
        and electing a leader for every partition -- can lag behind, especially
        on KRaft clusters. This method polls cluster metadata at intervals of up to 100 ms,
        bounding metadata waits and polling sleeps by the remaining timeout,
        until every requested topic both:

          - is returned with ``error_code == 0``, and
          - has ``error_code == 0`` and a leader assigned (``leader_id >= 0``)
            for every partition.

        Arguments:
            topic_names ([str]): Topic names to wait for.

        Keyword Arguments:
            timeout_ms (numeric, optional): Maximum milliseconds to wait.
                Default: 10000.

        Raises:
            KafkaTimeoutError: if any topic is still not ready when the
                deadline expires.
        """
        if not topic_names:
            return
        topic_names = list(topic_names)
        return self._net.run(
            self._async_wait_for_topics, topic_names, timeout_ms,
            timeout_ms=timeout_ms)

    async def _async_wait_for_topics(self, topic_names, timeout_ms):
        deadline = time.monotonic() + (timeout_ms / 1000.0)
        pending = {name: 'not yet queried' for name in topic_names}
        while True:
            remaining_ms = (deadline - time.monotonic()) * 1000
            if remaining_ms <= 0:
                break
            try:
                metadata = await self._get_cluster_metadata(
                    topic_names, timeout_ms=remaining_ms)
                topics = metadata['topics']
            except Exception as exc:
                log.debug('Metadata query failed while waiting for topic visibility: %s', exc)
                topics = []
            by_name = {t.get('name'): t for t in topics}
            pending = {}
            for name in topic_names:
                reason = self._topic_not_ready_reason(by_name.get(name))
                if reason is not None:
                    pending[name] = reason
            remaining = deadline - time.monotonic()
            if not pending:
                if remaining > 0:
                    return
                pending = {name: 'metadata arrived after deadline' for name in topic_names}
            if remaining <= 0:
                break
            await self._net.sleep(min(0.1, remaining))
        raise Errors.KafkaTimeoutError(
            'Topics not ready after %sms: %s' % (timeout_ms, pending))

    @staticmethod
    def _topic_not_ready_reason(topic_info):
        """Return a string reason if ``topic_info`` isn't ready, else None."""
        if topic_info is None:
            return 'missing from metadata response'
        error_code = topic_info.get('error_code', 0)
        if error_code != 0:
            return Errors.for_code(error_code).__name__
        partitions = topic_info.get('partitions') or []
        if not partitions:
            return 'no partitions reported'
        bad = []
        for p in partitions:
            p_err = p.get('error_code', 0)
            idx = p.get('partition_index')
            if p_err != 0:
                bad.append('p%s=%s' % (idx, Errors.for_code(p_err).__name__))
                continue
            if p.get('leader_id', -1) < 0:
                bad.append('p%s=no leader' % idx)
        if bad:
            return ','.join(bad)
        return None

    def delete_topics(self, topics, timeout_ms=None, raise_errors=True):
        """Delete topics from the cluster.

        Arguments:
            topics ([str]): A list of topic name strings or uuid.UUID ids.

        Keyword Arguments:
            timeout_ms (numeric, optional): Milliseconds to wait for topics to be deleted
                before the broker returns.
            raise_errors (bool, optional): Whether to raise errors as exceptions. Default True.

        Returns:
            dict of DeleteTopicsResponse key/vals (version-dependent)
        """
        timeout_ms = self._validate_timeout(timeout_ms)
        _Topic = DeleteTopicsRequest.DeleteTopicState
        request = DeleteTopicsRequest(
            topics=[_Topic(topic_id=topic) if isinstance(topic, uuid.UUID) else _Topic(name=topic)
                    for topic in topics],
            timeout_ms=timeout_ms)
        def response_errors(r):
            for response in r.responses:
                yield Errors.for_code(response.error_code)
        response = self._net.run(self._send_request_to_controller, request, response_errors, raise_errors)
        result = response.to_dict()
        result.pop('throttle_time_ms', None)
        result['topics'] = result.pop('responses')
        return result


class NewTopic:
    """DEPRECATED: A class for new topic creation.

    Arguments:
        name (string): name of the topic
        num_partitions (int): number of partitions, or -1 if
            replica_assignment has been specified
        replication_factor (int): replication factor, or -1 if
            replica assignment is specified
        replica_assignments (dict of int: [int]): A mapping containing
            partition id and replicas to assign to it.
        topic_configs (dict of str: str): A mapping of config key
            and value for the topic.
    """
    def __init__(self, name, num_partitions=-1, replication_factor=-1,
                 replica_assignments=None, topic_configs=None):
        self.name = name
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        self.replica_assignments = replica_assignments or {}
        self.topic_configs = topic_configs or {}
