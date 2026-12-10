import socket
import threading
from unittest.mock import MagicMock, patch

import pytest

from kafka.future import Future
from kafka.net.backend.selector import NetworkSelector
from kafka.net.connection import KafkaConnection
from kafka.net.manager import KafkaConnectionManager
import kafka.errors as Errors
from kafka.protocol.broker_version_data import BrokerVersionData


class TestKafkaConnectionManagerNetResolution:
    """Backend selection lives on the manager (not the compat shim)."""

    def test_default_resolves_to_selector(self):
        m = KafkaConnectionManager()
        assert isinstance(m._net, NetworkSelector)

    def test_explicit_instance_used_as_is(self, net):
        assert KafkaConnectionManager(net)._net is net

    def test_name_resolves(self):
        assert isinstance(KafkaConnectionManager('selector')._net, NetworkSelector)


class TestKafkaConnectionManagerConfig:
    def test_default_config(self, net):
        m = KafkaConnectionManager(net)
        assert m.config['reconnect_backoff_ms'] == 50
        assert m.config['reconnect_backoff_max_ms'] == 30000
        assert m.config['socket_connection_setup_timeout_ms'] == 10000
        assert m.config['socket_connection_setup_timeout_max_ms'] == 30000
        assert m.config['max_in_flight_requests_per_connection'] == 5

    def test_config_override(self, net):
        m = KafkaConnectionManager(net, reconnect_backoff_ms=100)
        assert m.config['reconnect_backoff_ms'] == 100

    def test_default_api_timeout_ms_default(self, net):
        m = KafkaConnectionManager(net)
        assert m.config['default_api_timeout_ms'] == 60000

    def test_default_api_timeout_ms_flows_to_net_backend(self):
        # net=None -> the manager constructs its own backend from config, so the
        # user-supplied default_api_timeout_ms must reach it (issue #3121).
        # Must satisfy default_api_timeout_ms >= request_timeout_ms (default 30000).
        m = KafkaConnectionManager(default_api_timeout_ms=90000)
        try:
            assert m.config['default_api_timeout_ms'] == 90000
            assert m._net.config['default_api_timeout_ms'] == 90000
        finally:
            m.close()

    def test_default_api_timeout_ms_smaller_than_request_timeout_raises(self, net):
        with pytest.raises(Errors.KafkaConfigurationError, match='default_api_timeout_ms'):
            KafkaConnectionManager(net, request_timeout_ms=70000, default_api_timeout_ms=60000)

    def test_initial_state(self, net):
        manager = KafkaConnectionManager(net)
        assert manager._conns == {}
        assert manager._backoff == {}
        assert manager.broker_version_data is None
        assert not manager.bootstrapped

    def test_api_versions(self, net):
        m = KafkaConnectionManager(net, api_version=(1, 0))
        assert m.broker_version_data == BrokerVersionData((1, 0))

    def test_client_dns_lookup_default(self, net):
        m = KafkaConnectionManager(net)
        assert m.config['client_dns_lookup'] == 'use_all_dns_ips'
        assert m.cluster.config['client_dns_lookup'] == 'use_all_dns_ips'

    def test_client_dns_lookup_canonical_passthrough(self, net):
        m = KafkaConnectionManager(net, client_dns_lookup='resolve_canonical_bootstrap_servers_only')
        assert m.cluster.config['client_dns_lookup'] == 'resolve_canonical_bootstrap_servers_only'

    def test_client_dns_lookup_invalid_rejected(self, net):
        with pytest.raises(ValueError, match='client_dns_lookup'):
            KafkaConnectionManager(net, client_dns_lookup='default')
        with pytest.raises(ValueError, match='client_dns_lookup'):
            KafkaConnectionManager(net, client_dns_lookup='garbage')


class TestKafkaConnectionManagerProxyConfig:
    def test_proxy_url_default_none(self, net):
        m = KafkaConnectionManager(net)
        assert m.config['proxy_url'] is None

    def test_proxy_url_passthrough(self, net):
        m = KafkaConnectionManager(net, proxy_url='socks5://proxy:1080')
        assert m.config['proxy_url'] == 'socks5://proxy:1080'

    def test_socks5_proxy_legacy_alias(self, net):
        m = KafkaConnectionManager(net, socks5_proxy='socks5://proxy:1080')
        assert m.config['proxy_url'] == 'socks5://proxy:1080'

    def test_proxy_url_takes_precedence_over_legacy(self, net):
        m = KafkaConnectionManager(
            net,
            socks5_proxy='socks5://legacy:1080',
            proxy_url='socks5://new:1080',
        )
        assert m.config['proxy_url'] == 'socks5://new:1080'


class TestKafkaConnectionManagerBackoff:
    def test_connection_delay_no_backoff(self, manager):
        assert manager.connection_delay('node-1') == 0

    def test_update_backoff(self, manager):
        manager.update_backoff('node-1')
        assert manager.connection_delay('node-1') > 0
        failures, _, _ = manager._backoff['node-1']
        assert failures == 1

    def test_exponential_backoff(self, manager):
        manager.update_backoff('node-1')
        _, backoff1, connect1 = manager._backoff['node-1']
        manager.update_backoff('node-1')
        _, backoff2, connect2 = manager._backoff['node-1']
        failures, _, _ = manager._backoff['node-1']
        assert failures == 2
        # Second backoff should be later (exponential)
        assert backoff2 > backoff1
        # Second connect timeout should be greater
        assert connect2 > connect1

    def test_reset_backoff(self, manager):
        manager.update_backoff('node-1')
        assert manager.connection_delay('node-1') > 0
        manager.reset_backoff('node-1')
        assert manager.connection_delay('node-1') == 0

    def test_reset_backoff_nonexistent(self, manager):
        manager.reset_backoff('node-1')
        assert manager.connection_delay('node-1') == 0


class TestKafkaConnectionManagerAuthFailure:
    def test_no_failure_by_default(self, manager):
        assert manager.auth_failure('node-1') is None
        manager.maybe_raise_auth_failure('node-1')  # no-op

    def test_set_via_direct_dict_then_raise(self, manager):
        err = Errors.SaslAuthenticationFailedError('bad creds')
        manager._auth_failures['node-1'] = err
        assert manager.auth_failure('node-1') is err
        with pytest.raises(Errors.SaslAuthenticationFailedError):
            manager.maybe_raise_auth_failure('node-1')

    def test_successful_connect_clears_failure(self, manager):
        err = Errors.SaslAuthenticationFailedError('bad creds')
        manager._auth_failures['node-1'] = err
        # Simulate the body of _connect's success path.
        manager._auth_failures.pop('node-1', None)
        assert manager.auth_failure('node-1') is None

    def test_get_connection_raises_sticky_auth_failure(self, manager):
        err = Errors.SaslAuthenticationFailedError('bad creds')
        manager._auth_failures['bootstrap-0'] = err
        with pytest.raises(Errors.SaslAuthenticationFailedError):
            manager.get_connection('bootstrap-0')

    def test_send_propagates_sticky_auth_failure(self, manager):
        err = Errors.SaslAuthenticationFailedError('bad creds')
        manager._auth_failures['bootstrap-0'] = err
        with pytest.raises(Errors.SaslAuthenticationFailedError):
            manager.send(MagicMock(), node_id='bootstrap-0')


class TestKafkaConnectionManagerGetConnection:
    def test_get_connection_none_raises(self, manager):
        with pytest.raises(Errors.NodeNotReadyError):
            manager.get_connection(None)

    def test_get_connection_during_backoff_raises(self, manager):
        manager.update_backoff('bootstrap-0')
        with pytest.raises(Errors.NodeNotReadyError):
            manager.get_connection('bootstrap-0')

    def test_get_connection_creates_connection(self, net):
        manager = KafkaConnectionManager(net)
        conn = manager.get_connection('bootstrap-0')
        assert isinstance(conn, KafkaConnection)
        assert conn.node_id == 'bootstrap-0'
        assert 'bootstrap-0' in manager._conns
        assert conn.broker_version_data is None

    def test_get_connection_returns_cached(self, manager):
        conn1 = manager.get_connection('bootstrap-0')
        conn2 = manager.get_connection('bootstrap-0')
        assert conn1 is conn2

    def test_get_connection_passes_broker_version_data(self, manager):
        manager.broker_version_data = BrokerVersionData((4, 0))
        conn = manager.get_connection('bootstrap-0')
        assert isinstance(conn, KafkaConnection)
        assert conn.broker_version_data == BrokerVersionData((4, 0))


class TestKafkaConnectionManagerSend:
    def test_send_during_backoff(self, manager):
        with patch("time.monotonic", return_value=100.0):
            manager.update_backoff('bootstrap-0')
            f = manager.send(MagicMock(), node_id='bootstrap-0')
        assert f.failed()
        assert isinstance(f.exception, Errors.NodeNotReadyError)

    def test_send_buffers_during_init(self, manager):
        request = MagicMock()
        f = manager.send(request, node_id='bootstrap-0')
        assert not f.is_done
        conn = manager._conns['bootstrap-0']
        assert len(conn._request_buffer) == 1

    def test_send_no_node_before_bootstrap(self, manager):
        # Before bootstrap, least_loaded_node returns None -- send fails
        request = MagicMock()
        f = manager.send(request)
        assert f.failed()
        assert isinstance(f.exception, Errors.NodeNotReadyError)

    def test_send_forwards_request_timeout_ms_to_connection(self, manager):
        request = MagicMock()
        request.expect_response.return_value = True
        request.API_VERSION = 1
        captured = {}
        with patch.object(KafkaConnection, 'send_request', autospec=True) as mock:
            def capture(self_, req, request_timeout_ms=None):
                captured['request_timeout_ms'] = request_timeout_ms
                return Future()
            mock.side_effect = capture
            # Ensure node exists so get_connection returns a KafkaConnection.
            manager.send(request, node_id='bootstrap-0', request_timeout_ms=305000)
        assert captured['request_timeout_ms'] == 305000


class TestKafkaConnectionManagerBootstrap:
    def test_bootstrap_async_returns_future(self, manager):
        f = manager.bootstrap_async()
        assert isinstance(f, Future)
        assert not f.is_done

    def test_bootstrap_async_idempotent(self, manager):
        f1 = manager.bootstrap_async()
        f2 = manager.bootstrap_async()
        assert f1 is f2

    def test_bootstrap_connection_failure(self, net):
        manager = KafkaConnectionManager(net,
                                         bootstrap_servers=['localhost:1'],
                                         socket_connection_setup_timeout_ms=500,
                                         socket_connection_setup_timeout_max_ms=500,
                                         reconnect_backoff_ms=10,
                                         reconnect_backoff_max_ms=100)
        with pytest.raises(Errors.KafkaTimeoutError):
            manager.bootstrap(timeout_ms=2000)
        assert not manager._conns
        failures, _, _ = manager._backoff['bootstrap-0']
        assert failures > 1

    @pytest.mark.parametrize("setup_timeout_ms, bootstrap_timeout_ms, succeeds", [
        (100, None, True),
        (100, 2000, True),
        (2000, 100, False),
    ])
    def test_bootstrap_fails_over_after_setup_timeout(self, all_net, broker,
                                                     setup_timeout_ms, bootstrap_timeout_ms, succeeds):
        """An accepted TCP connection that never answers ApiVersions must leave
        time to try a healthy broker, even with a finite bootstrap budget."""
        stop = threading.Event()
        accepted = threading.Event()
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(0.1)
        port = listener.getsockname()[1]

        def serve():
            while not stop.is_set():
                try:
                    sock, _ = listener.accept()
                except socket.timeout:
                    continue
                with sock:
                    accepted.set()
                    stop.wait(5)
                return

        server = threading.Thread(target=serve)
        server.start()
        real_connect = all_net.create_connection
        broker.attach(all_net)
        mock_connect = all_net.create_connection

        async def connect(protocol, host, target_port, **kwargs):
            if target_port == port:
                return await real_connect(protocol, host, target_port, **kwargs)
            return await mock_connect(protocol, host, target_port, **kwargs)

        all_net.create_connection = connect
        manager = KafkaConnectionManager(
            all_net,
            bootstrap_servers=['127.0.0.1:%d' % port, '%s:%d' % (broker.host, broker.port)],
            socket_connection_setup_timeout_ms=setup_timeout_ms,
            socket_connection_setup_timeout_max_ms=setup_timeout_ms,
        )
        peers = manager.cluster.bootstrap_brokers()
        stalled = next(peer for peer in peers if peer.port == port)
        healthy = next(peer for peer in peers if peer.port != port)
        choices = iter([stalled])
        try:
            with patch('kafka.net.manager.random.choice', side_effect=lambda _: next(choices, healthy)):
                if succeeds:
                    manager.bootstrap(timeout_ms=bootstrap_timeout_ms)
                else:
                    with pytest.raises(Errors.KafkaTimeoutError):
                        manager.bootstrap(timeout_ms=bootstrap_timeout_ms)
            assert accepted.is_set()
            assert manager.bootstrapped is succeeds
            if succeeds:
                assert manager._backoff[stalled.node_id][0] == 1
        finally:
            manager.close()
            all_net.create_connection = real_connect
            stop.set()
            server.join(timeout=2)
            listener.close()
            assert not server.is_alive()

    def test_bootstrap_handshake_failure_backs_off(self, net):
        """A broker that accepts the TCP connection but drops it during the
        version handshake must not cause the bootstrap loop to spin. Each such
        failure has to record backoff so retries are spaced out (otherwise the
        loop burns the entire bootstrap timeout retrying thousands of times)."""
        accepts = []
        stop = threading.Event()

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', 0))
        listener.listen(128)
        listener.settimeout(0.1)
        _, port = listener.getsockname()

        def serve():
            while not stop.is_set():
                try:
                    sock, _ = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                accepts.append(1)
                sock.close()  # drop the connection mid-handshake

        server = threading.Thread(target=serve)
        server.start()
        try:
            manager = KafkaConnectionManager(net,
                                             bootstrap_servers=['127.0.0.1:%d' % port],
                                             reconnect_backoff_ms=50,
                                             reconnect_backoff_max_ms=200)
            with pytest.raises(Errors.KafkaTimeoutError):
                manager.bootstrap(timeout_ms=1000)
        finally:
            stop.set()
            server.join()
            listener.close()

        # Backoff must have been recorded for the repeatedly-dropped bootstrap node.
        failures, _, _ = manager._backoff['bootstrap-0']
        assert failures > 1
        # With backoff applied, a 1s window allows only a handful of attempts.
        # Without it the loop spins (hundreds/thousands of connects).
        assert len(accepts) < 50, 'bootstrap spun without backoff: %d attempts' % len(accepts)

    def test_bootstrapped_property(self, manager):
        assert not manager.bootstrapped
        manager._bootstrap_future = Future()
        assert not manager.bootstrapped
        manager._bootstrap_future.success(True)
        assert manager.bootstrapped

    def test_bootstrap_retries_empty_brokers(self, manager):
        cluster = manager.cluster

        # First metadata update leaves brokers empty; second populates them.
        call_count = [0]
        def mock_update_metadata(response):
            call_count[0] += 1
            if call_count[0] >= 2:
                cluster._brokers = {1: MagicMock(node_id=1)}

        with patch.object(cluster, 'update_metadata', side_effect=mock_update_metadata):
            manager.bootstrap(timeout_ms=2000)

        assert manager.bootstrapped
        assert call_count[0] >= 2


class TestKafkaConnectionManagerLeastLoaded:
    def test_no_brokers_before_bootstrap(self, manager):
        # Before bootstrap, brokers() returns empty -- least_loaded_node returns None
        assert manager.least_loaded_node() is None

    def test_prefers_connected_idle(self, manager):
        conn1 = MagicMock()
        conn1.connected = True
        conn1.paused = set()
        conn1.in_flight_requests = []
        manager._conns['node-1'] = conn1

        conn2 = MagicMock()
        conn2.connected = True
        conn2.paused = set()
        conn2.in_flight_requests = [1]
        manager._conns['node-2'] = conn2

        # Need brokers in cluster for least_loaded_node
        broker1 = MagicMock()
        broker1.node_id = 'node-1'
        broker2 = MagicMock()
        broker2.node_id = 'node-2'
        with patch.object(manager.cluster, 'brokers', return_value=[broker1, broker2]):
            result = manager.least_loaded_node()
            assert result == 'node-1'


class TestKafkaConnectionManagerConnectionTimeout:
    def test_connect_to_timeout_fires(self, net):
        """The timeout scheduled in connect_to should close the
        connection when it does not complete in time."""
        # Listen but never accept -- connect will hang in EINPROGRESS
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', 0))
        listener.listen(0)  # backlog=0: may refuse after 1 pending
        _, port = listener.getsockname()

        # Fill the single-connection backlog so subsequent connects hang
        blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        blocker.connect(('127.0.0.1', port))

        try:
            manager = KafkaConnectionManager(net, bootstrap_servers=['127.0.0.1:%d' % port], socket_connection_setup_timeout_ms=100)
            conn = manager.get_connection('bootstrap-0')
            net.poll(timeout_ms=1000, future=conn.init_future)
            assert conn.init_future.is_done
        finally:
            blocker.close()
            listener.close()


class TestKafkaConnectionManagerClose:
    def test_close_single_connection(self, manager, net):
        conn = manager.get_connection('bootstrap-0')
        assert 'bootstrap-0' in manager._conns
        manager.close('bootstrap-0')
        assert conn.init_future.is_done

    def test_close_all_connections(self, manager, net):
        manager.get_connection('bootstrap-0')
        assert len(manager._conns) > 0
        manager.close()
        # close_future callbacks should remove from _conns
        net.poll(timeout_ms=100)
        assert len(manager._conns) == 0

    def test_close_nonexistent_node(self, manager):
        # Should not raise
        manager.close('nonexistent')

    def test_close_no_connections(self, manager):
        # Should not raise
        manager.close()


class TestKafkaConnectionManagerConnectRace:
    """A connection can be closed (by manager.close() / bootstrap teardown)
    while its _connect() coroutine is still awaiting net.create_connection.
    When the transport finally arrives, _connect must not resurrect the dead
    connection via connection_made() -- doing so flips it back to
    `initializing`."""

    def test_connect_discards_transport_when_closed_during_build(self, net):
        manager = KafkaConnectionManager(net)
        node = MagicMock(host='broker', port=9092, node_id='bootstrap-0')
        conn = KafkaConnection(net, node_id='bootstrap-0', **manager.config)
        transport = MagicMock()

        async def fake_create_connection(protocol, host, port, **kwargs):
            # Simulate a concurrent close landing mid-connect, then the new
            # create_connection contract: the backend wires the protocol (which
            # refuses, since the conn closed) and cleans up the transport.
            conn.close()
            try:
                protocol.connection_made(transport)
            except Exception:
                transport.close()
                raise

        with patch.object(net, 'create_connection',
                          side_effect=fake_create_connection):
            net.run(manager._connect(node, conn))

        # Dead connection stays dead -- not resurrected to `initializing`.
        assert conn.closed
        assert conn.initializing is False
        assert conn.transport is None
        # And the orphaned transport is cleaned up rather than leaked.
        transport.close.assert_called_once()

    def test_connection_made_refuses_closed_connection(self, net):
        conn = KafkaConnection(net, node_id='bootstrap-0')
        conn.close()
        assert conn.closed
        with pytest.raises(Errors.KafkaConnectionError):
            conn.connection_made(MagicMock())
