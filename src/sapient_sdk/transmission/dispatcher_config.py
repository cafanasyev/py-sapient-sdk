from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Self

from pydantic import BaseModel, field_validator


class NodeDispatcherConfig(BaseModel):
    online_check_interval: timedelta = timedelta(seconds=5)
    publish_timeout: timedelta = timedelta(seconds=5)
    registration_ack_timeout: timedelta = timedelta(seconds=5)
    reconnect_grace_period: timedelta = timedelta(minutes=2)
    connection_loss_detection_delay: timedelta
    registration_jitter_window: timedelta = timedelta(seconds=2)

    @classmethod
    def defaults(
        cls, connection_loss_detection_delay: timedelta
    ) -> Self:
        return cls(
            connection_loss_detection_delay=connection_loss_detection_delay,
        )
