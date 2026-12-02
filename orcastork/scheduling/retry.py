"""``RetryDue`` — what an operator's relaunch timer delivers to wake its session when the backoff ends.

Owned by orcastork and registered on import. The orchestrator consumes it off the inbox without merging
it, and relaunches only when the stored retry state still owes exactly ``attempt``: a timer that fires
after the live session already relaunched from memory is stale and ignored.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

from ..datapoints import BaseDataPoint, DataPointTypeConfig
from ..ids import OperatorId


class RetryDueValue(BaseModel):
    model_config = ConfigDict(frozen=True)

    operator_id: OperatorId
    attempt: int  # the failed-attempt count whose relaunch this timer owes


class RetryDue(BaseDataPoint[RetryDueValue]):
    type: Literal['orcastork_retry_due'] = 'orcastork_retry_due'
    config = DataPointTypeConfig(pii=False, ephemeral=True, audit_every_emission=False)
