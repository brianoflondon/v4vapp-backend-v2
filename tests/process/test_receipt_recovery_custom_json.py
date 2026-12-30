"""A receipt-recovery keepsats custom_json must not pay the Hive leftover again."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from tests.utils import fake_trx_id, latest_block_num
from v4vapp_backend_v2.actions.tracked_models import ReplyModel, ReplyType
from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.return_details_class import ReturnAction
from v4vapp_backend_v2.process.process_custom_json import custom_json_internal_transfer


@pytest.fixture(autouse=True)
def set_base_config_path(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        Path(test_config_path, "logging"),
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)


class _Ledger:
    def __init__(self, **kwargs):
        self.kwargs = kwargs

    async def save(self):
        return None


def _custom_json():
    return SimpleNamespace(
        short_id="7563_e42106_1",
        group_id="gid_cj",
        timestamp=datetime.now(tz=UTC),
        op_type="custom_json",
        conv=None,
        link="",
        log_extra={},
        fee_memo=Decimal(0),
    )


def _parent(replies=None):
    parent = Transfer(
        from_account="for91days",
        to_account=InternalConfig().server_id or "someaccount",
        amount=Amount("97.474 HBD"),
        memo="lightning invoice",
        timestamp=datetime.now(tz=UTC),
        trx_id=fake_trx_id(),
        op_type="transfer",
        block_num=latest_block_num(),
    )
    parent.change_amount = AmountPyd(amount=Amount("97.446 HBD"))
    parent.replies = replies or []
    return parent


def _transfer(*, hive_change_sent_by_caller: bool = False) -> KeepsatsTransfer:
    fields = {
        "from_account": InternalConfig().server_id or "devser.v4vapp",
        "to_account": "for91days",
        "msats": 50_000,
        "memo": "Paid lightning invoice",
        "parent_id": "gid_deposit",
    }
    if hive_change_sent_by_caller:
        fields["hive_change_sent_by_caller"] = True
    return KeepsatsTransfer(**fields)


@pytest.fixture
def patched_transfer(monkeypatch):
    reply = AsyncMock(return_value={"trx_id": "hive"})
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.LedgerEntry",
        _Ledger,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.keepsats_balance",
        AsyncMock(return_value=(Decimal(50_000), SimpleNamespace(msats=Decimal(50_000)))),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.reply_with_hive",
        reply,
    )
    return reply


@pytest.mark.asyncio
async def test_marked_recovery_custom_json_does_not_send_hive_change(
    monkeypatch, patched_transfer
):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.load_tracked_object",
        AsyncMock(return_value=_parent()),
    )
    await custom_json_internal_transfer(
        custom_json=_custom_json(),
        keepsats_transfer=_transfer(hive_change_sent_by_caller=True),
    )
    patched_transfer.assert_not_called()


@pytest.mark.asyncio
async def test_parent_transfer_reply_does_not_send_hive_change_again(
    monkeypatch, patched_transfer
):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.load_tracked_object",
        AsyncMock(
            return_value=_parent(
                replies=[ReplyModel(reply_id="193e3e", reply_type=ReplyType.TRANSFER)]
            )
        ),
    )
    await custom_json_internal_transfer(
        custom_json=_custom_json(),
        keepsats_transfer=_transfer(),
    )
    patched_transfer.assert_not_called()


@pytest.mark.asyncio
async def test_ordinary_keepsats_custom_json_still_sends_the_hive_change(
    monkeypatch, patched_transfer
):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_custom_json.load_tracked_object",
        AsyncMock(return_value=_parent()),
    )
    await custom_json_internal_transfer(
        custom_json=_custom_json(),
        keepsats_transfer=_transfer(),
    )
    patched_transfer.assert_awaited_once()
    details = patched_transfer.await_args.kwargs["details"]
    assert details.action == ReturnAction.CHANGE
    assert "97.446" in str(details.amount)
