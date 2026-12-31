import pytest

from kafka.admin import KafkaAdminClient
from kafka.errors import KafkaConfigurationError


def test_default_api_timeout_smaller_than_request_timeout_raises():
    # Validation runs before bootstrap/network, so no broker is needed.
    with pytest.raises(KafkaConfigurationError):
        KafkaAdminClient(bootstrap_servers='localhost:9092',
                         request_timeout_ms=70000, default_api_timeout_ms=60000)


def test_debug_log_hides_passwords(caplog):
    with caplog.at_level('DEBUG', logger='kafka.admin.client'):
        # The invalid timeouts stop the client after logging, before any network use.
        with pytest.raises(KafkaConfigurationError):
            KafkaAdminClient(bootstrap_servers='localhost:9092',
                             sasl_plain_username='alice',
                             sasl_plain_password='hunter2',
                             ssl_password='hunter3',
                             proxy_url='socks5://proxyuser:hunter4@localhost:1080',
                             request_timeout_ms=70000, default_api_timeout_ms=60000)
    assert "'sasl_plain_username': 'alice'" in caplog.text
    assert "'sasl_plain_password': '<redacted>'" in caplog.text
    assert 'hunter' not in caplog.text
