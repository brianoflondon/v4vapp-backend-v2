"""A Hive deposit kept for debt closes Overwatch instead of leaving payment flows open."""

from datetime import UTC, datetime

import pytest

from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.process.overwatch_flows import (
    FLOW_DEFINITIONS,
    HIVE_DEBT_RECOVERY_FLOW,
    HIVE_TO_KEEPSATS_EXTERNAL_FLOW,
    HIVE_TO_KEEPSATS_FLOW,
    HIVE_TRANSFER_FAILURE_FLOW,
    HIVE_TRANSFER_PAYWITHSATS_FLOW,
)
from v4vapp_backend_v2.process.process_overwatch import FlowEvent, FlowStatus, Overwatch

_TS = datetime(2026, 12, 30, 18, 31, 34, tzinfo=UTC)


def _op_event(
    op_type: str = "transfer",
    group_id: str = "gid_trigger",
    short_id: str = "3391_d3d338_1",
) -> FlowEvent:
    return FlowEvent(
        event_type="op",
        timestamp=_TS,
        group_id=group_id,
        short_id=short_id,
        op_type=op_type,
        group="primary",
    )


def _ledger_event(
    ledger_type: LedgerType = LedgerType.CUSTOMER_HIVE_IN,
    group_id: str = "gid_trigger",
    short_id: str = "3391_d3d338_1",
) -> FlowEvent:
    return FlowEvent(
        event_type="ledger",
        timestamp=_TS,
        group_id=group_id,
        short_id=short_id,
        ledger_type=ledger_type,
        group="primary",
    )


def _fake_op(group_id: str = "gid_trigger", short_id: str = "3391_d3d338_1") -> object:
    return type(
        "FakeOp",
        (),
        {
            "group_id": group_id,
            "short_id": short_id,
            "op_type": "transfer",
            "from_account": "v4vapp-test",
        },
    )()


def _register() -> Overwatch:
    Overwatch.reset()
    ow = Overwatch()
    Overwatch.register_flow(HIVE_TO_KEEPSATS_FLOW)
    Overwatch.register_flow(HIVE_TO_KEEPSATS_EXTERNAL_FLOW)
    Overwatch.register_flow(HIVE_TRANSFER_PAYWITHSATS_FLOW)
    Overwatch.register_flow(HIVE_TRANSFER_FAILURE_FLOW)
    Overwatch.register_flow(HIVE_DEBT_RECOVERY_FLOW)
    Overwatch._loaded_from_redis = True
    return ow


def test_debt_recovery_is_registered_but_does_not_auto_start():
    assert FLOW_DEFINITIONS["hive_debt_recovery"] is HIVE_DEBT_RECOVERY_FLOW
    assert HIVE_DEBT_RECOVERY_FLOW.auto_start is False
    assert HIVE_DEBT_RECOVERY_FLOW.stage_names == ["trigger_transfer", "customer_hive_in"]


@pytest.mark.asyncio
async def test_transfer_still_opens_only_the_payment_candidates():
    ow = _register()
    await ow._try_create_flow(_op_event(), _fake_op())
    assert {flow.flow_definition.name for flow in ow.active_flows} == {
        "hive_to_keepsats",
        "hive_to_keepsats_external",
        "hive_transfer_paywithsats",
        "hive_transfer_failure",
    }


@pytest.mark.asyncio
async def test_debt_recovery_completes_and_drops_the_payment_candidates():
    ow = _register()
    await ow._try_create_flow(_op_event(), _fake_op())
    await ow._dispatch(_ledger_event())
    assert len(ow.active_flows) == 4

    await ow.complete_debt_recovery("gid_trigger", "3391_d3d338_1")

    assert ow.active_flows == []
    assert len(ow.completed_flows) == 1
    done = ow.completed_flows[0]
    assert done.flow_definition.name == "hive_debt_recovery"
    assert done.status is FlowStatus.COMPLETED
    assert done.progress == "2/2 required stages complete"
    assert done.cust_id == "v4vapp-test"
    assert {flow.flow_definition.name for flow in ow.flow_instances} == {"hive_debt_recovery"}

    await ow.complete_debt_recovery("gid_trigger", "3391_d3d338_1")
    assert len(ow.completed_flows) == 1


@pytest.mark.asyncio
async def test_debt_recovery_completes_before_the_deposit_ledger_arrives():
    ow = _register()
    await ow._try_create_flow(_op_event(), _fake_op())

    await ow.complete_debt_recovery("gid_trigger", "3391_d3d338_1")

    assert ow.active_flows == []
    assert len(ow.completed_flows) == 1
    assert ow.completed_flows[0].status is FlowStatus.COMPLETED


@pytest.mark.asyncio
async def test_debt_recovery_does_nothing_when_no_flow_is_open():
    ow = _register()
    await ow.complete_debt_recovery("gid_missing", "3391_d3d338_1")
    assert ow.flow_instances == []
