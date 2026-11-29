from unittest.mock import MagicMock
from types import SimpleNamespace

import pytest

from test.integration.fixtures import Fixture, ZookeeperFixture


@pytest.fixture
def zookeeper(tmpdir, monkeypatch):
    monkeypatch.setattr(Fixture, 'kafka_root', str(tmpdir))
    fixture = ZookeeperFixture('127.0.0.1', 2181, tmp_dir=tmpdir)
    fixture.child = MagicMock()
    fixture.child.is_alive.return_value = True
    yield fixture
    fixture.child = None


def test_startup_rejects_a_pre_bind_log(zookeeper, monkeypatch):
    service = MagicMock()
    service.wait_for.return_value = True
    monkeypatch.setattr('test.integration.fixtures.SpawnedService', lambda *args: service)
    monkeypatch.setattr(zookeeper, 'render_template', lambda *args: None)
    ready = MagicMock(return_value=False)
    monkeypatch.setattr(zookeeper, '_wait_for_ready', ready, raising=False)
    times = iter([0, 0, 0, 121])
    monkeypatch.setattr('test.integration.fixtures.time', SimpleNamespace(
        time=lambda: next(times), sleep=lambda delay: None))

    with pytest.raises(RuntimeError, match='Failed to start Zookeeper'):
        zookeeper.open()

    ready.assert_called_once_with(timeout=5)
    service.stop.assert_called_once_with()


@pytest.mark.parametrize('identity', ['ours', 'another-directory', 'another-port'])
def test_readiness_checks_the_server_identity(zookeeper, monkeypatch, identity):
    directory = zookeeper.tmp_dir.join('version-2').strpath
    port = zookeeper.port
    if identity == 'another-directory':
        directory += '-unrelated'
    if identity == 'another-port':
        port += 1
    response = ('clientPort=%d\ndataDir=%s\n' % (port, directory)).encode()
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.recv.side_effect = [response[:9], response[9:], b'']
    monkeypatch.setattr('test.integration.fixtures.socket.create_connection',
                        lambda *args, **kwargs: connection)

    assert zookeeper._wait_for_ready(timeout=1) is (identity == 'ours')

    connection.sendall.assert_called_once_with(b'conf')


def test_readiness_retries_a_refused_connection(zookeeper, monkeypatch):
    response = ('clientPort=%d\ndataDir=%s\n' % (
        zookeeper.port, zookeeper.tmp_dir.join('version-2').strpath)).encode()
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.recv.side_effect = [response, b'']
    connect = MagicMock(side_effect=[ConnectionRefusedError(), connection])
    monkeypatch.setattr('test.integration.fixtures.socket.create_connection', connect)
    monkeypatch.setattr('test.integration.fixtures.time.sleep', lambda delay: None)

    assert zookeeper._wait_for_ready(timeout=1)

    assert connect.call_count == 2


def test_readiness_stops_when_the_child_exits(zookeeper, monkeypatch):
    zookeeper.child.is_alive.return_value = False
    connect = MagicMock()
    monkeypatch.setattr('test.integration.fixtures.socket.create_connection', connect)

    assert not zookeeper._wait_for_ready(timeout=1)

    connect.assert_not_called()


def test_auto_port_retries_after_a_failed_identity_check(zookeeper, monkeypatch):
    zookeeper.port = None
    services = [MagicMock(), MagicMock()]
    spawn = MagicMock(side_effect=services)
    monkeypatch.setattr('test.integration.fixtures.SpawnedService', spawn)
    monkeypatch.setattr(zookeeper, 'render_template', lambda *args: None)
    monkeypatch.setattr('test.integration.fixtures.get_open_port',
                        MagicMock(side_effect=[2181, 2182]))
    ready = MagicMock(side_effect=[False, True])
    monkeypatch.setattr(zookeeper, '_wait_for_ready', ready)
    monkeypatch.setattr('test.integration.fixtures.time', SimpleNamespace(
        time=lambda: 0, sleep=lambda delay: None))

    zookeeper.open()

    assert zookeeper.port == 2182
    assert ready.call_count == 2
    services[0].stop.assert_called_once_with()
    services[1].stop.assert_not_called()


def test_readiness_bounds_the_configuration_response(zookeeper, monkeypatch):
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.recv.side_effect = [b'x' * 4096] * 4 + [b'x']
    monkeypatch.setattr('test.integration.fixtures.socket.create_connection',
                        lambda *args, **kwargs: connection)

    assert not zookeeper._wait_for_ready(timeout=1)

    assert connection.recv.call_count == 5
