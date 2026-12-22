from __future__ import annotations

from datetime import timedelta

import pytest
from pydantic import ValidationError

from sapient_sdk.transmission.dispatcher_config import NodeDispatcherConfig


def test_defaults_factory_fills_in_standard_intervals() -> None:
    config = NodeDispatcherConfig.defaults(
        connection_loss_detection_delay=timedelta(seconds=12),
    )
    assert config.online_check_interval == timedelta(seconds=5)
    assert config.publish_timeout == timedelta(seconds=5)
    assert config.registration_ack_timeout == timedelta(seconds=5)
    assert config.reconnect_grace_period == timedelta(minutes=2)
    assert config.registration_jitter_window == timedelta(seconds=2)
    assert config.connection_loss_detection_delay == timedelta(seconds=12)


def test_connection_loss_detection_delay_has_no_default() -> None:
    with pytest.raises(ValidationError):
        NodeDispatcherConfig()  # type: ignore[call-arg]
