from types import SimpleNamespace

import pytest

from kafka.cli import consumer


@pytest.fixture
def messages(mocker):
    mocker.patch.object(consumer, 'configure_logging')
    client = mocker.patch.object(consumer, 'KafkaConsumer').return_value

    def run(values, *options):
        client.__iter__.return_value = iter(SimpleNamespace(value=v) for v in values)
        return consumer.run_cli(['-b', 'localhost:9092', '-t', 'orders', *options])

    yield run
    client.close.assert_called_once_with()


def test_tombstone_does_not_stop_consumer(messages, capsys):
    assert messages([b'before', None, b'', b'after']) in (None, 0)
    assert capsys.readouterr().out == 'before\nNone\n\nafter\n'


def test_tombstone_with_custom_encoding(messages, capsys):
    assert messages([None, b'caf\xe9'], '--encoding', 'latin-1') in (None, 0)
    assert capsys.readouterr().out == 'None\ncaf\xe9\n'


def test_raw_values(messages, capsys):
    assert messages([None, b'after'], '--format', 'raw') in (None, 0)
    assert capsys.readouterr().out == "None\nb'after'\n"


def test_invalid_bytes_still_fail(messages):
    assert messages([b'\xff']) == 1
