from unittest.mock import Mock

import pytest

from kafka.admin import AlterConfigOp
from kafka.cli.admin import main_parser
from kafka.cli.common import build_connect_kwargs


@pytest.mark.parametrize('value, expected', [
    ('client_id=orders', 'client_id=orders'),
    ('set(client_id=orders,client_software_name=worker)',
     (AlterConfigOp.SET, 'client_id=orders,client_software_name=worker')),
])
def test_alter_preserves_client_metrics_match(value, expected):
    args = main_parser().parse_args([
        'configs', 'alter', '-r', 'client_metrics', '-n', 'orders',
        '-c', 'match=' + value, '-c', 'interval.ms=30000',
    ])
    client = Mock()
    args.command(client, args)
    resource, = client.alter_configs.call_args.args[0]
    assert resource.configs == {'match': expected, 'interval.ms': '30000'}


def test_alter_rejects_missing_separator():
    args = main_parser().parse_args([
        'configs', 'alter', '-r', 'client_metrics', '-n', 'orders', '-c', 'match',
    ])
    client = Mock()
    with pytest.raises(ValueError, match='Unable to parse configs'):
        args.command(client, args)
    client.alter_configs.assert_not_called()


def test_extra_config_preserves_equals_and_converts_numbers():
    args = main_parser().parse_args([
        '-b', 'localhost:9092', '-C', 'client_id=service=orders',
        '-C', 'request_timeout_ms=30000', 'topics', 'list',
    ])
    kwargs = build_connect_kwargs(args)
    assert kwargs['client_id'] == 'service=orders'
    assert kwargs['request_timeout_ms'] == 30000
