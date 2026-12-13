import collections
import copy
import heapq
import logging
import time

from kafka import errors as Errors
from kafka.metrics.measurable import AnonMeasurable
from kafka.metrics.stats import Avg, Max, Rate
from kafka.net.wakeup_notifier import WakeupNotifier
from kafka.producer.transaction_manager import TransactionManager
from kafka.protocol.producer import ProduceRequest, ProduceResponse
from kafka.structs import TopicPartition
from kafka.util import ensure_valid_topic_name
from kafka.version import __version__

log = logging.getLogger(__name__)


# Short alias for the protocol type used throughout the sender's batch-
# completion paths. Synthetic instances (acks=0, locally-expired batches)
# are constructed with just a few fields set; unset fields fall through to
# the schema defaults via DataContainer.__getattr__.
_PartitionProduceResponse = ProduceResponse.TopicProduceResponse.PartitionProduceResponse


class Sender:
    """
    Drives the sending of produce requests to the Kafka cluster.

    Runs as an ``async def _sender_loop`` coroutine on the shared ``kafka/net/``
    IO thread (scheduled via ``manager.call_soon`` in ``start``), alongside the
    cluster metadata-refresh and coordinator-heartbeat loops. It drains the
    accumulator, dispatches produce requests, and sleeps until the next deadline
    on a thread-safe ``WakeupNotifier``.
    """
    DEFAULT_CONFIG = {
        'max_request_size': 1048576,
        'acks': 1,
        'retries': float('inf'),
        'request_timeout_ms': 30000,
        'retry_backoff_ms': 100,
        'metrics': None,
        'guarantee_message_order': False,
        'transaction_manager': None,
        'transactional_id': None,
        'transaction_timeout_ms': 60000,
        'client_id': 'kafka-python-' + __version__,
    }

    def __init__(self, client, metadata, accumulator, **configs):
        self.config = copy.copy(self.DEFAULT_CONFIG)
        for key in self.config:
            if key in configs:
                self.config[key] = configs.pop(key)

        self._client = client
        self._manager = client._manager
        self._net = client._net
        self._accumulator = accumulator
        self._metadata = client.cluster
        self._running = True
        self._force_close = False
        self._topics_to_add = set()
        self._wakeup = WakeupNotifier(self._net)
        self._pending_metadata_update = None
        # Future returned by manager.call_soon(self._sender_loop); resolves when
        # the loop coroutine returns. close() blocks on it.
        self._loop_future = None
        if self.config['metrics']:
            self._sensors = SenderMetrics(self.config['metrics'], self._client, self._metadata)
        else:
            self._sensors = None
        self._transaction_manager = self.config['transaction_manager']
        # A per-partition queue of batches ordered by creation time for tracking the in-flight batches
        self._in_flight_batches = collections.defaultdict(list)

    def _maybe_remove_from_inflight_batches(self, batch):
        try:
            queue = self._in_flight_batches[batch.topic_partition]
        except KeyError:
            return
        try:
            idx = queue.index((batch.created, batch))
        except ValueError:
            return
        # https://stackoverflow.com/questions/10162679/python-delete-element-from-heap
        queue[idx] = queue[-1]
        queue.pop()
        heapq.heapify(queue)

    def _get_expired_inflight_batches(self, now=None):
        """Get the in-flight batches that has reached delivery timeout."""
        expired_batches = []
        to_remove = []
        for tp, queue in self._in_flight_batches.items():
            while queue:
                _created_at, batch = queue[0]
                if batch.has_reached_delivery_timeout(self._accumulator.delivery_timeout_ms):
                    heapq.heappop(queue)
                    if batch.final_state is None:
                        expired_batches.append(batch)
                    else:
                        raise Errors.IllegalStateError("%s batch created at %s gets unexpected final state %s" % (batch.topic_partition, batch.created, batch.final_state))
                else:
                    self._accumulator.maybe_update_next_batch_expiry_time(batch)
                    break
            else:
                # Avoid mutating in_flight_batches during iteration
                to_remove.append(tp)
        for tp in to_remove:
            del self._in_flight_batches[tp]
        return expired_batches

    def start(self):
        """Schedule the sender coroutine on the IO thread. Idempotent.

        Returns the Future that resolves when the loop coroutine completes
        (after the graceful drain on close).
        """
        if self._loop_future is None or self._loop_future.is_done:
            self._loop_future = self._manager.call_soon(self._sender_loop)
        return self._loop_future

    def is_running(self):
        return self._loop_future is not None and not self._loop_future.is_done

    async def _sender_loop(self):
        """The main loop for the sender, run as a coroutine on the IO thread."""
        log.debug("%s: Starting Kafka producer I/O loop.", str(self))

        # main loop, runs until close is called
        while self._running:
            try:
                await self._run_once()
            except Exception:
                log.exception("%s: Uncaught error in kafka producer I/O loop", str(self))
                await self._net.sleep(self.config['retry_backoff_ms'] / 1000)

        log.debug("%s: Beginning shutdown of Kafka producer I/O loop, sending"
                  " remaining records.", str(self))

        # okay we stopped accepting requests but there may still be
        # requests in the accumulator or waiting for acknowledgment,
        # wait until these are completed.
        while (not self._force_close
               and (self._accumulator.has_undrained()
                    or self._client.in_flight_request_count() > 0)):
            try:
                await self._run_once()
            except Exception:
                log.exception("%s: Uncaught error in kafka producer I/O loop", str(self))
                await self._net.sleep(self.config['retry_backoff_ms'] / 1000)

        if self._force_close:
            # We need to fail all the incomplete batches and wake up the
            # threads waiting on the futures.
            self._accumulator.abort_incomplete_batches()

        log.debug("%s: Shutdown of Kafka producer I/O loop has completed.", str(self))

    async def _run_once(self):
        """Run a single iteration of sending."""
        while self._topics_to_add:
            self._metadata.add_topic(self._topics_to_add.pop())

        if self._transaction_manager:
            try:
                if (not self._transaction_manager.is_transactional()
                        and not self._transaction_manager.has_producer_id()):
                    # Idempotent producer: ensure an InitProducerIdHandler is
                    # enqueued. Dispatch happens below via the same handler-queue
                    # path used for transactional requests; the produce gate
                    # below blocks new sends until the response arrives.
                    self._transaction_manager.init_producer_id()

                if self._transaction_manager.has_in_flight_transactional_request():
                    # as long as there are outstanding transactional requests, we simply wait for them to return
                    await self._wakeup(self.config['retry_backoff_ms'] / 1000)
                    return

                if await self._maybe_send_pending_request():
                    # A transactional request was dispatched or is backing off
                    # (the latter already awaited its delay); gate produce until
                    # the next iteration.
                    return

                # do not continue sending if the transaction manager is in a failed state, if there
                # is no producer id (for the idempotent case), or if we're currently bumping the
                # producer epoch (KIP-360) -- the InitProducerIdRequest has to complete before we
                # can safely send any new produce requests under the new epoch.
                if (self._transaction_manager.has_fatal_error()
                        or not self._transaction_manager.has_producer_id()
                        or self._transaction_manager.is_bumping_epoch()):
                    last_error = self._transaction_manager.last_error
                    if last_error is not None:
                        self._maybe_abort_batches(last_error)
                    await self._wakeup(self.config['retry_backoff_ms'] / 1000)
                    return
                elif self._transaction_manager.has_abortable_error():
                    # Attempt to get the last error that caused this abort.
                    # If there was no error, but we are still aborting,
                    # then this is most likely a case where there was no fatal error.
                    exception = self._transaction_manager.last_error or Errors.TransactionAbortedError()
                    self._accumulator.abort_undrained_batches(exception)

            except Errors.SaslAuthenticationFailedError as e:
                # This is already logged as error, but propagated here to perform any clean ups.
                log.debug("%s: Authentication exception while processing transactional request: %s", str(self), e)
                self._transaction_manager.authentication_failed(e)

        poll_timeout_ms = self._send_producer_data()
        await self._wakeup(poll_timeout_ms / 1000)

    def _on_metadata_update(self, result):
        self._pending_metadata_update = None
        self.wakeup()

    def _send_producer_data(self, now=None):
        now = time.monotonic() if now is None else now
        # get the list of partitions with data ready to send
        result = self._accumulator.ready(self._metadata, now=now)
        ready_nodes, next_ready_check_delay, unknown_leaders_exist = result

        # if there are any partitions whose leaders are not known yet, force
        # metadata update
        if unknown_leaders_exist:
            log.debug('%s: Unknown leaders exist, requesting metadata update', str(self))
            update = self._metadata.request_update()
            # Metadata runs on a separate loop. Recheck queued batches when
            # it completes, even if no new send wakes us before expiry.
            if update is not self._pending_metadata_update and self._accumulator.has_undrained():
                self._pending_metadata_update = update
                update.add_both(self._on_metadata_update)

        # remove any nodes we aren't ready to send to
        not_ready_timeout_ms = float('inf')
        for node in list(ready_nodes):
            if not self._client.is_ready(node):
                throttle_delay_ms = self._client.throttle_delay(node)
                if throttle_delay_ms > 0:
                    # Connected but throttled by the broker (KIP-219):
                    # wait until the throttle expires instead of polling
                    # with a zero timeout.
                    node_delay_ms = throttle_delay_ms
                else:
                    # connection_delay is in seconds
                    node_delay_ms = self._manager.connection_delay(node) * 1000
                log.debug('%s: Node %s not ready; delaying produce of accumulated batch (%f ms)', str(self), node, node_delay_ms)
                self._client.maybe_connect(node, wakeup=False)
                ready_nodes.remove(node)
                not_ready_timeout_ms = min(not_ready_timeout_ms, node_delay_ms)

        # create produce requests
        batches_by_node = self._accumulator.drain(
            self._metadata, ready_nodes, self.config['max_request_size'], now=now)

        for batch_list in batches_by_node.values():
            for batch in batch_list:
                item = (batch.created, batch)
                queue = self._in_flight_batches[batch.topic_partition]
                heapq.heappush(queue, item)

        if self.config['guarantee_message_order']:
            # Mute all the partitions drained
            for batch_list in batches_by_node.values():
                for batch in batch_list:
                    self._accumulator.muted.add(batch.topic_partition)

        self._accumulator.reset_next_batch_expiry_time()
        expired_batches = self._accumulator.expired_batches(now=now)
        expired_batches.extend(self._get_expired_inflight_batches(now=now))

        if expired_batches:
            log.debug("%s: Expired %s batches in accumulator", str(self), len(expired_batches))

        # Reset the producer_id if an expired batch has previously been sent to the broker.
        # See the documentation of `TransactionState.reset_producer_id` to understand why
        # we need to reset the producer id here.
        if self._transaction_manager and any([batch.in_retry() for batch in expired_batches]):
            needs_transaction_state_reset = True
        else:
            needs_transaction_state_reset = False

        for expired_batch in expired_batches:
            error_message = "Expiring %d record(s) for %s: %s ms has passed since batch creation" % (
                expired_batch.record_count, expired_batch.topic_partition,
                int((time.monotonic() - expired_batch.created) * 1000))
            self._complete_batch_with_exception(expired_batch, Errors.KafkaTimeoutError(error_message))

        if self._sensors:
            self._sensors.update_produce_request_metrics(batches_by_node)

        if needs_transaction_state_reset:
            self._transaction_manager.reset_producer_id()
            return 0

        requests = self._create_produce_requests(batches_by_node)
        # If we have any nodes that are ready to send + have sendable data,
        # poll with 0 timeout so this can immediately loop and try sending more
        # data. Otherwise, the timeout will be the smaller value between next
        # batch expiry time, and the delay time for checking data availability.
        # Note that the nodes may have data that isn't yet sendable due to
        # lingering, backing off, etc. This specifically does not include nodes with
        # sendable data that aren't ready to send since they would cause busy
        # looping.
        poll_timeout_ms = min(next_ready_check_delay * 1000,
                              not_ready_timeout_ms,
                              self._accumulator.next_expiry_time_ms - now * 1000)
        if poll_timeout_ms < 0:
            poll_timeout_ms = 0

        if ready_nodes:
            log.debug("%s: Nodes with data ready to send: %s", str(self), ready_nodes) # trace
            log.debug("%s: Created %d produce requests: %s", str(self), len(requests), requests) # trace
            # if some partitions are already ready to be sent, the select time
            # would be 0; otherwise if some partition already has some data
            # accumulated but not ready yet, the select time will be the time
            # difference between now and its linger expiry time; otherwise the
            # select time will be the time difference between now and the
            # metadata expiry time
            poll_timeout_ms = 0

        for node_id, request in requests.items():
            batches = batches_by_node[node_id]
            log.debug('%s: Sending Produce Request: %r', str(self), request)
            (self._manager.send(request, node_id=node_id)
                 .add_callback(
                     self._handle_produce_response, node_id, time.monotonic(), batches)
                 .add_errback(
                     self._failed_produce, batches, node_id))
        return poll_timeout_ms

    async def _maybe_send_pending_request(self):
        """Dispatch the next pending transactional/idempotent coordinator request.

        Returns True if a request was dispatched or is backing off (in which case
        the produce path is gated until the next loop iteration), False if there
        is no pending request to send.
        """
        if self._transaction_manager.is_completing() and self._accumulator.has_incomplete:
            if self._transaction_manager.is_aborting():
                # KIP-654: prefer the last error that triggered the abort;
                # otherwise the user chose to abort with no underlying cause --
                # surface a non-fatal TransactionAbortedError on the
                # in-accumulator batches.
                exception = self._transaction_manager.last_error or Errors.TransactionAbortedError()
                self._accumulator.abort_undrained_batches(exception)
            # There may still be requests left which are being retried. Since we do not know whether they had
            # been successfully appended to the broker log, we must resend them until their final status is clear.
            # If they had been appended and we did not receive the error, then our sequence number would no longer
            # be correct which would lead to an OutOfSequenceNumberError.
            if not self._accumulator.flush_in_progress():
                self._accumulator.begin_flush()

        next_request_handler = self._transaction_manager.next_request_handler(self._accumulator.has_incomplete)
        if next_request_handler is None:
            return False

        log.debug("%s: Sending transactional request %s", str(self), next_request_handler.request)
        backoff = self.config['retry_backoff_ms'] / 1000
        try:
            if next_request_handler.needs_coordinator():
                target_node = self._transaction_manager.coordinator(next_request_handler.coordinator_type)
                if target_node is None or not self._client.is_ready(target_node):
                    # Coordinator unknown or its connection isn't ready: re-look
                    # up the coordinator (it may have moved) and back off.
                    if target_node is not None:
                        self._client.maybe_connect(target_node, wakeup=False)
                        backoff = max(backoff, self._manager.connection_delay(target_node))
                    self._transaction_manager.lookup_coordinator_for_request(next_request_handler)
                    self._transaction_manager.retry(next_request_handler)
                    await self._net.sleep(backoff)
                    return True
            else:
                target_node = self._manager.least_loaded_node()
                if target_node is None:
                    # No known broker -- force a metadata refresh and back off.
                    self._metadata.request_update()
                    self._transaction_manager.retry(next_request_handler)
                    await self._net.sleep(backoff)
                    return True
                if not self._client.is_ready(target_node):
                    self._client.maybe_connect(target_node, wakeup=False)
                    self._transaction_manager.retry(next_request_handler)
                    await self._net.sleep(max(backoff, self._manager.connection_delay(target_node)))
                    return True

            if next_request_handler.is_retry:
                await self._net.sleep(backoff)
            txn_correlation_id = self._transaction_manager.next_in_flight_request_correlation_id()
            future = self._manager.send(next_request_handler.request, node_id=target_node)
            future.add_both(next_request_handler.on_complete, txn_correlation_id)
            return True

        except Exception as e:
            log.warning("%s: Got an exception when trying to find a node to send a transactional request to. Going to back off and retry: %s", str(self), e)
            if next_request_handler.needs_coordinator():
                self._transaction_manager.lookup_coordinator_for_request(next_request_handler)
            self._transaction_manager.retry(next_request_handler)
            await self._net.sleep(backoff)
            return True

    def _maybe_abort_batches(self, exc):
        if self._accumulator.has_incomplete:
            log.error("%s: Aborting producer batches due to fatal error: %s", str(self), exc)
            # Fatal: fail everything including in-flight batches; their broker
            # responses won't recover us, and the user's pending futures need
            # to resolve so close() can return.
            self._accumulator.abort_batches(exc)

    def initiate_close(self):
        """Start closing the sender (won't complete until all data is sent)."""
        self._running = False
        self._accumulator.close()
        self.wakeup()

    def force_close(self):
        """Closes the sender without sending out any pending messages."""
        self._force_close = True
        self.initiate_close()

    def add_topic(self, topic):
        # This is generally called from a separate thread
        # so this needs to be a thread-safe operation
        # we assume that checking set membership across threads
        # is ok where self._metadata._topics should never
        # remove topics for a producer instance, only add them.
        if topic not in self._metadata._topics:
            ensure_valid_topic_name(topic)
            self._topics_to_add.add(topic)
            self.wakeup()

    def _failed_produce(self, batches, node_id, error):
        log.error("%s: Error sending produce request to node %d: %s", str(self), node_id, error) # trace
        for batch in batches:
            self._complete_batch_with_exception(batch, error)
        # Completing batches frees in-flight capacity, unmutes partitions, and
        # may re-enqueue retries; wake the loop to re-drain promptly.
        self.wakeup()

    def _handle_produce_response(self, node_id, send_time, batches, response):
        """Handle a produce response."""
        # if we have a response, parse it
        log.debug('%s: Parsing produce response: %r', str(self), response)
        if response:
            batches_by_partition = {batch.topic_partition: batch for batch in batches}
            for topic_response in response.responses:
                topic = topic_response.name
                for partition_response in topic_response.partition_responses:
                    tp = TopicPartition(topic, partition_response.index)
                    batch = batches_by_partition[tp]
                    self._complete_batch(batch, partition_response)
        else:
            # acks=0: no response data, synthesize a success response
            synthetic = _PartitionProduceResponse(error_code=0)
            for batch in batches:
                self._complete_batch(batch, synthetic)
        # Completing batches frees in-flight capacity, unmutes partitions, and
        # may re-enqueue retries; wake the loop to re-drain promptly.
        self.wakeup()

    def _record_exceptions_fn(self, top_level_exception, record_errors, error_message):
        """Returns a fn mapping batch_index to exception"""
        # When no record_errors, all batches resolve to top-level exception
        if not record_errors:
            return lambda _: top_level_exception

        record_errors_dict = dict(record_errors)
        def record_exceptions_fn(batch_index):
            if batch_index not in record_errors_dict:
                return Errors.KafkaError(
                    "Failed to append record because it was part of a batch which had one more more invalid records")
            record_error = record_errors_dict[batch_index]
            err_msg = record_error or error_message or top_level_exception.description
            exc = top_level_exception.__class__ if len(record_errors) == 1 else Errors.InvalidRecordError
            return exc(err_msg)
        return record_exceptions_fn

    def _complete_batch(self, batch, partition_response):
        """Complete or retry the given batch of records based on a broker response.

        Handles both the success path (including treating
        DuplicateSequenceNumberError as success, for max_in_flight > 1
        retry arrivals) and the error path, which delegates to
        _dispatch_error with a context-aware exception instance.

        Arguments:
            batch (ProducerBatch): The record batch
            partition_response (PartitionProduceResponse): Protocol-layer
                partition response from the broker (or a synthetic instance
                for the acks=0 case).
        """
        error_code = partition_response.error_code
        if error_code != 0:
            error_cls = Errors.for_code(error_code)
            if error_cls is Errors.DuplicateSequenceNumberError:
                # With max_in_flight > 1 and retries, a retried batch may
                # arrive after the broker already committed the original.
                # DUPLICATE_SEQUENCE_NUMBER means the records were already
                # written successfully; treat as success.
                log.debug("%s: Received DUPLICATE_SEQUENCE_NUMBER for %s - records already committed, treating as success",
                          str(self), batch.topic_partition)
                error_code = 0

        if error_code == 0:
            # Success path
            base_offset = partition_response.base_offset
            log_append_time = partition_response.log_append_time_ms
            if batch.complete(base_offset, log_append_time):
                self._maybe_remove_from_inflight_batches(batch)
                self._accumulator.deallocate(batch)
            # Track last ack'd offset for KAFKA-5793 retention detection.
            if self._transaction_manager and self._transaction_manager.producer_id_and_epoch.match(batch):
                self._transaction_manager.update_last_acked_offset(
                    batch.topic_partition, base_offset, batch.record_count)
            if self.config['guarantee_message_order']:
                self._accumulator.muted.discard(batch.topic_partition)
            return

        # Error path: construct the exception with context-specific wrappers
        # for auth errors that carry a topic or producer-specific message.
        if error_cls is Errors.TopicAuthorizationFailedError:
            exception = Errors.TopicAuthorizationFailedError(batch.topic_partition.topic)
        elif error_cls is Errors.ClusterAuthorizationFailedError:
            exception = Errors.ClusterAuthorizationFailedError("The producer is not authorized to do idempotent sends")
        else:
            exception = error_cls(partition_response.error_message)
        self._dispatch_error(batch, exception, partition_response)

    def _complete_batch_with_exception(self, batch, exception):
        """Complete a batch following a client-side failure.

        Called from _failed_produce for network errors and from
        _send_producer_data for locally-expired batches. The exception is
        used as-is (no reconstruction), so any dynamic message is
        preserved.

        Arguments:
            batch (ProducerBatch): The record batch
            exception (Exception or type): The client-side exception or its
                class (a bare class is instantiated with no message)
        """
        if isinstance(exception, type):
            exception = exception(None)
        self._dispatch_error(batch, exception, partition_response=None)

    def _dispatch_error(self, batch, exception, partition_response):
        """Apply the appropriate outcome for a failed batch.

        Single decision point for both broker-reported errors (with a
        partition_response) and client-side exceptions (partition_response
        is None). Handles split / retry / retention-reset / fail along with
        transaction-state transitions and post-error housekeeping
        (metadata refresh, partition unmuting).
        """
        error_cls = type(exception)
        log_start_offset = partition_response.log_start_offset if partition_response is not None else -1

        if self._can_split(batch, error_cls):
            log.warning("%s: Got %s on topic-partition %s with %d records, splitting batch and retrying",
                        str(self), error_cls.__name__, batch.topic_partition, batch.record_count)
            self._accumulator.split_and_reenqueue(batch)
            self._maybe_remove_from_inflight_batches(batch)
            self._accumulator.deallocate(batch)
            self._record_retries(batch)
        elif self._is_retention_based_unknown_producer_id(batch, error_cls, log_start_offset):
            # KAFKA-5793: the broker's producer state aged out due to
            # retention (log_start_offset > last_acked_offset), not
            # actual data loss. Reset the partition sequence and retry.
            log.warning("%s: UnknownProducerIdError for %s appears to be retention-based"
                        " (log_start_offset=%s, last_acked_offset=%s); resetting sequence and retrying",
                        str(self), batch.topic_partition, log_start_offset,
                        self._transaction_manager.last_acked_offset(batch.topic_partition))
            self._transaction_manager.reset_sequence_for_partition(batch.topic_partition)
            self._accumulator.reenqueue(batch)
            self._maybe_remove_from_inflight_batches(batch)
            self._record_retries(batch)
        elif self._can_retry(batch, error_cls):
            error_message = exception.args[0] if exception.args and exception.args[0] is not None else None
            log.warning("%s: Got error produce response on topic-partition %s, retrying (%s attempts left): %s%s",
                        str(self), batch.topic_partition,
                        self.config['retries'] - batch.attempts - 1,
                        error_cls.__name__,
                        (". Error Message: %s" % error_message) if error_message else "")
            log.debug("%s: Retrying batch to topic-partition %s. Sequence number: %s",
                      str(self), batch.topic_partition,
                      self._transaction_manager.sequence_number(batch.topic_partition) if self._transaction_manager else None)
            self._accumulator.reenqueue(batch)
            self._maybe_remove_from_inflight_batches(batch)
            self._record_retries(batch)
        else:
            # FAIL: dispatch transaction state transition via the
            # classifier (KIP-360), then finalize the batch.
            if self._transaction_manager:
                classification = self._transaction_manager.classify_batch_error(
                    exception, batch, log_start_offset=log_start_offset)

                if classification == TransactionManager.ERROR_CLASS_NEEDS_EPOCH_BUMP:
                    # KIP-360 (Kafka 2.5+): bump the producer epoch and
                    # continue. The accumulator's unsent records will be
                    # drained under the new epoch. In-flight batches at
                    # this moment are lost; their futures (including this
                    # one) fail.
                    self._transaction_manager.bump_producer_id_and_epoch()
                elif classification == TransactionManager.ERROR_CLASS_NEEDS_PRODUCER_ID_RESET:
                    # Pre-KIP-360 fallback (non-transactional idempotent
                    # producer on < 2.5 broker).
                    if isinstance(exception, Errors.OutOfOrderSequenceNumberError) and \
                            self._transaction_manager.has_producer_id(batch.producer_id):
                        base_offset = partition_response.base_offset if partition_response is not None else -1
                        log.error("%s: The broker received an out of order sequence number for topic-partition %s"
                                  " at offset %s. This indicates data loss on the broker, and should be investigated.",
                                  str(self), batch.topic_partition, base_offset)
                    self._transaction_manager.reset_producer_id()
                elif classification == TransactionManager.ERROR_CLASS_FATAL:
                    self._transaction_manager.transition_to_fatal_error(exception)
                elif classification == TransactionManager.ERROR_CLASS_ABORTABLE:
                    self._transaction_manager.transition_to_abortable_error(exception)
                # ERROR_CLASS_RETRIABLE at this point means we couldn't
                # retry (e.g. delivery-timeout hit or retries exhausted);
                # just fail the batch without any state transition.

            if self._sensors:
                self._sensors.record_errors(batch.topic_partition.topic, batch.record_count)

            if partition_response is not None:
                record_errors = partition_response.record_errors
                error_message = partition_response.error_message
            else:
                record_errors = ()
                error_message = exception.args[0] if exception.args and exception.args[0] is not None else None
            record_exceptions_fn = self._record_exceptions_fn(exception, record_errors, error_message)
            if batch.complete_exceptionally(exception, record_exceptions_fn):
                self._maybe_remove_from_inflight_batches(batch)
                self._accumulator.deallocate(batch)

        # Post-error housekeeping (runs for all branches above)
        if error_cls is Errors.UnknownTopicOrPartitionError:
            log.warning("%s: Received unknown topic or partition error in produce request on partition %s."
                        " The topic/partition may not exist or the user may not have Describe access to it",
                        str(self), batch.topic_partition)
        if issubclass(error_cls, Errors.InvalidMetadataError):
            self._metadata.request_update()
        if self.config['guarantee_message_order']:
            self._accumulator.muted.discard(batch.topic_partition)

    def _record_retries(self, batch):
        if self._sensors:
            self._sensors.record_retries(batch.topic_partition.topic, batch.record_count)

    def _can_retry(self, batch, error_cls):
        """
        We can retry a send if the error is transient, the number of
        attempts taken is fewer than the maximum allowed, and - for the
        idempotent producer - the batch's producer id/epoch still matches
        ours. A mismatched producer id/epoch (e.g. after a reset or future
        KIP-360 epoch bump) means retrying would violate idempotence.
        """
        if batch.has_reached_delivery_timeout(self._accumulator.delivery_timeout_ms):
            return False
        if batch.attempts >= self.config['retries']:
            return False
        if batch.final_state is not None:
            return False
        if not issubclass(error_cls, Errors.RetriableError):
            return False
        if self._transaction_manager and not self._transaction_manager.producer_id_and_epoch.match(batch):
            log.warning("%s: Attempted to retry sending a batch but the producer id/epoch changed from %s/%s to %s/%s."
                        " This batch will be dropped",
                        str(self), batch.producer_id, batch.producer_epoch,
                        self._transaction_manager.producer_id_and_epoch.producer_id,
                        self._transaction_manager.producer_id_and_epoch.epoch)
            return False
        return True

    def _is_retention_based_unknown_producer_id(self, batch, error_cls, log_start_offset):
        """Detect retention-based UnknownProducerIdError (KAFKA-5793).

        The broker returns UnknownProducerIdError either because the producer
        state was legitimately removed by retention, or because of actual
        data loss. If the broker's log_start_offset is strictly greater than
        the last offset we acknowledged for this partition, then the records
        we previously wrote have been aged out - the producer can safely
        reset its sequence to 0 and resume.
        """
        if error_cls is not Errors.UnknownProducerIdError:
            return False
        if not self._transaction_manager:
            return False
        if not self._transaction_manager.producer_id_and_epoch.match(batch):
            return False
        if batch.has_reached_delivery_timeout(self._accumulator.delivery_timeout_ms):
            return False
        if batch.final_state is not None:
            return False
        if log_start_offset is None or log_start_offset < 0:
            return False
        last_acked = self._transaction_manager.last_acked_offset(batch.topic_partition)
        return log_start_offset > last_acked

    def _can_split(self, batch, error):
        """
        We can split and retry a batch if the error indicates the batch is too
        large for the broker, the batch contains more than one record (so it
        can actually be split), and the delivery timeout has not been reached.
        """
        return (error in (Errors.MessageSizeTooLargeError, Errors.RecordListTooLargeError) and
                batch.record_count > 1 and
                batch.final_state is None and
                not batch.has_reached_delivery_timeout(self._accumulator.delivery_timeout_ms))

    def _create_produce_requests(self, collated):
        """
        Transfer the record batches into a list of produce requests on a
        per-node basis.

        Arguments:
            collated: {node_id: [ProducerBatch]}

        Returns:
            dict: {node_id: ProduceRequest} (version depends on client api_versions)
        """
        requests = {}
        for node_id, batches in collated.items():
            if batches:
                requests[node_id] = self._produce_request(
                    node_id, self.config['acks'],
                    self.config['request_timeout_ms'], batches)
        return requests

    def _produce_request(self, node_id, acks, timeout, batches):
        """Create a produce request from the given record batches.

        Returns:
            ProduceRequest (version depends on client api_versions)
        """
        max_version = 9
        min_version = 0
        Topic = ProduceRequest.TopicProduceData
        Partition = Topic.PartitionProduceData
        topic_data = collections.defaultdict(list)
        for batch in batches:
            topic = batch.topic_partition.topic
            partition = Partition(
                index=batch.topic_partition.partition,
                records=batch.records.buffer(),
            )
            topic_data[topic].append(partition)

        transactional_id = self._transaction_manager.transactional_id if self._transaction_manager else None
        if transactional_id is not None:
            min_version = 3

        return ProduceRequest(
            transactional_id=transactional_id,
            acks=acks,
            timeout_ms=timeout,
            topic_data=[Topic(name=topic, partition_data=partitions)
                        for topic, partitions in topic_data.items()],
            min_version=min_version,
            max_version=max_version,
        )

    def wakeup(self):
        """Wake the sender loop early (e.g. when a sendable batch is appended).

        Thread-safe: ``WakeupNotifier.notify`` routes through the thread-safe
        ``call_soon``, so user threads may call this directly.
        """
        self._wakeup.notify()

    def bootstrap_connected(self):
        return self._client.bootstrap_connected()

    def __str__(self):
        return "<Sender client_id=%s transactional_id=%s>" % (self.config['client_id'], self.config['transactional_id'])


class SenderMetrics:

    def __init__(self, metrics, client, metadata):
        self.metrics = metrics
        self._client = client
        self._metadata = metadata

        sensor_name = 'batch-size'
        self.batch_size_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('batch-size-avg', Avg(),
                        sensor_name=sensor_name,
                        description='The average number of bytes sent per partition per-request.')
        self.add_metric('batch-size-max', Max(),
                        sensor_name=sensor_name,
                        description='The max number of bytes sent per partition per-request.')

        sensor_name = 'compression-rate'
        self.compression_rate_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('compression-rate-avg', Avg(),
                        sensor_name=sensor_name,
                        description='The average compression rate of record batches.')

        sensor_name = 'queue-time'
        self.queue_time_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('record-queue-time-avg', Avg(),
                        sensor_name=sensor_name,
                        description='The average time in ms record batches spent in the record accumulator.')
        self.add_metric('record-queue-time-max', Max(),
                        sensor_name=sensor_name,
                        description='The maximum time in ms record batches spent in the record accumulator.')

        sensor_name = 'records-per-request'
        self.records_per_request_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('record-send-rate', Rate(),
                        sensor_name=sensor_name,
                        description='The average number of records sent per second.')
        self.add_metric('records-per-request-avg', Avg(),
                        sensor_name=sensor_name,
                        description='The average number of records per request.')

        sensor_name = 'bytes'
        self.byte_rate_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('byte-rate', Rate(),
                        sensor_name=sensor_name,
                        description='The average number of bytes sent per second.')

        sensor_name = 'record-retries'
        self.retry_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('record-retry-rate', Rate(),
                        sensor_name=sensor_name,
                        description='The average per-second number of retried record sends')

        sensor_name = 'errors'
        self.error_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('record-error-rate', Rate(),
                        sensor_name=sensor_name,
                        description='The average per-second number of record sends that resulted in errors')

        sensor_name = 'record-size-max'
        self.max_record_size_sensor = self.metrics.sensor(sensor_name)
        self.add_metric('record-size-max', Max(),
                        sensor_name=sensor_name,
                        description='The maximum record size across all batches')
        self.add_metric('record-size-avg', Avg(),
                        sensor_name=sensor_name,
                        description='The average maximum record size per batch')

        self.add_metric('requests-in-flight',
                        AnonMeasurable(lambda *_: self._client.in_flight_request_count()),
                        description='The current number of in-flight requests awaiting a response.')

        self.add_metric('metadata-age',
                        AnonMeasurable(lambda _, now: (now - self._metadata._last_successful_refresh_ms) / 1000),
                        description='The age in seconds of the current producer metadata being used.')

    def add_metric(self, metric_name, measurable, group_name='producer-metrics',
                   description=None, tags=None,
                   sensor_name=None):
        m = self.metrics
        metric = m.metric_name(metric_name, group_name, description, tags)
        if sensor_name:
            sensor = m.sensor(sensor_name)
            sensor.add(metric, measurable)
        else:
            m.add_metric(metric, measurable)

    def maybe_register_topic_metrics(self, topic):

        def sensor_name(name):
            return 'topic.{0}.{1}'.format(topic, name)

        # if one sensor of the metrics has been registered for the topic,
        # then all other sensors should have been registered; and vice versa
        if not self.metrics.get_sensor(sensor_name('records-per-batch')):

            self.add_metric('record-send-rate', Rate(),
                            sensor_name=sensor_name('records-per-batch'),
                            group_name='producer-topic-metrics.' + topic,
                            description= 'Records sent per second for topic ' + topic)

            self.add_metric('byte-rate', Rate(),
                            sensor_name=sensor_name('bytes'),
                            group_name='producer-topic-metrics.' + topic,
                            description='Bytes per second for topic ' + topic)

            self.add_metric('compression-rate', Avg(),
                            sensor_name=sensor_name('compression-rate'),
                            group_name='producer-topic-metrics.' + topic,
                            description='Average Compression ratio for topic ' + topic)

            self.add_metric('record-retry-rate', Rate(),
                            sensor_name=sensor_name('record-retries'),
                            group_name='producer-topic-metrics.' + topic,
                            description='Record retries per second for topic ' + topic)

            self.add_metric('record-error-rate', Rate(),
                            sensor_name=sensor_name('record-errors'),
                            group_name='producer-topic-metrics.' + topic,
                            description='Record errors per second for topic ' + topic)

    def update_produce_request_metrics(self, batches_map):
        for node_batch in batches_map.values():
            records = 0
            total_bytes = 0
            for batch in node_batch:
                # register all per-topic metrics at once
                topic = batch.topic_partition.topic
                self.maybe_register_topic_metrics(topic)

                # per-topic record send rate
                topic_records_count = self.metrics.get_sensor(
                    'topic.' + topic + '.records-per-batch')
                topic_records_count.record(batch.record_count)

                # per-topic bytes send rate
                topic_byte_rate = self.metrics.get_sensor(
                    'topic.' + topic + '.bytes')
                topic_byte_rate.record(batch.records.size_in_bytes())

                # per-topic compression rate
                topic_compression_rate = self.metrics.get_sensor(
                    'topic.' + topic + '.compression-rate')
                topic_compression_rate.record(batch.records.compression_rate())

                # global metrics
                self.batch_size_sensor.record(batch.records.size_in_bytes())
                if batch.drained:
                    self.queue_time_sensor.record(batch.drained - batch.created)
                self.compression_rate_sensor.record(batch.records.compression_rate())
                self.max_record_size_sensor.record(batch.max_record_size)
                records += batch.record_count
                total_bytes += batch.records.size_in_bytes()

            if node_batch:
                self.records_per_request_sensor.record(records)
                self.byte_rate_sensor.record(total_bytes)

    def record_retries(self, topic, count):
        self.retry_sensor.record(count)
        sensor = self.metrics.get_sensor('topic.' + topic + '.record-retries')
        if sensor:
            sensor.record(count)

    def record_errors(self, topic, count):
        self.error_sensor.record(count)
        sensor = self.metrics.get_sensor('topic.' + topic + '.record-errors')
        if sensor:
            sensor.record(count)
