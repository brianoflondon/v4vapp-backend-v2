# Exchange → Node Transfers (Recording BTC Moved from Binance to the Lightning Node)

How to record sats that were moved off the exchange (Binance) and onto the
Lightning node, so the ledger reflects the new physical location of the funds.

## Important: This System Does Not Move the Funds

There is **no automated withdrawal path** in this codebase. The Binance
adapters and helpers only support trading operations:

| File | Capability |
|---|---|
| `src/v4vapp_backend_v2/helpers/binance_extras.py` | market orders, balances, prices, order metadata |
| `src/v4vapp_backend_v2/conversion/binance_adapter.py` | spot trading (market buy/sell) |
| `src/v4vapp_backend_v2/conversion/binance_swap_adapter.py` | Binance Convert swaps (HIVE/HBD/DASH ↔ BTC) |
| `src/v4vapp_backend_v2/conversion/exchange_rebalance.py` | rebalancing trades (see `docs/exchange_rebalance.md`) |

None of them call any withdrawal API. Moving sats from Binance to the node
(withdrawal to the LSP, on-chain transfer, or a swap service) must happen
**outside** this codebase — e.g. through the Binance UI or an external tool.

What this system *does* provide is the **bookkeeping**: once the sats have
actually moved, you record the transfer with a Ledger Editor preset so the
accounts show the balance shift from Exchange Holdings to the node.

> Note: the ledger type is `EXCHANGE_TO_NODE` ("Exchange to Node transfer"),
> deliberately exchange-generic — it is not labelled "binance" because any
> exchange could be the source.

## The Ledger Types

Defined in `src/v4vapp_backend_v2/accounting/ledger_type_class.py`:

- **`EXCHANGE_TO_NODE`** (`exc_to_n`) — Exchange to Node transfer. The main
  entry for this workflow.
- **`EXCHANGE_FEES`** (`exc_fee`) — used for the withdrawal fee charged by
  the exchange.

## The Workflow

### Step 1 — Move the sats (manual, outside this codebase)

Withdraw from Binance to your Lightning node (or via whatever route you use).
Confirm the sats have arrived on the node before recording anything.

### Step 2 — Record the transfer in the Ledger Editor

Open the admin UI:

```
/admin/ledger-editor
```

Click the **⚡ Exchange → Lightning** preset button. It pre-fills two ledger
panels:

**Entry 1 — the transfer (`EXCHANGE_TO_NODE`):**

| Field | Value |
|---|---|
| Ledger type | `EXCHANGE_TO_NODE` (`exc_to_n`) |
| Debit account | Asset: `External Lightning Payments` / `{node_name}` |
| Credit account | Asset: `Exchange Holdings` / `{exchange_sub}` |
| Currency | `sats` |
| Cust id | `{node_name}` |

**Entry 2 — the withdrawal fee (`EXCHANGE_FEES`):**

| Field | Value |
|---|---|
| Ledger type | `EXCHANGE_FEES` |
| Debit account | Expense: `Withdrawal Fees Paid` / `{exchange_sub}` |
| Credit account | Asset: `Exchange Holdings` / `{exchange_sub}` |
| Currency | `sats` |
| Cust id | `{exchange_sub}` |

Enter the amounts (transfer amount and fee), review, and create the entries.
The UI posts to `/admin/ledger-editor/api/create` (single) or
`/admin/ledger-editor/api/create-batch` (both panels together).

If the transfer was already recorded and only the fee still needs booking,
use the separate **💸 Exchange Withdrawal Fee** preset instead — it contains
just the fee entry.

### Step 3 — Verify

Check the balances moved:

- `Exchange Holdings / {exchange_sub}` should be lower by (transfer + fee)
- `External Lightning Payments / {node_name}` should be higher by the transfer
- `Withdrawal Fees Paid / {exchange_sub}` should show the fee as an expense

The Account Balances page (`/admin/accounts`) or the balance-sheet reports are
the places to confirm.

## Account Names Are Config-Driven, Not Hard-Coded

The presets are built at runtime in
`src/v4vapp_backend_v2/admin/routers/ledger_edit_presets.py`
(`_build_editor_presets()`):

- **`{exchange_sub}`** — resolved from `get_exchange_adapter().exchange_name`
  (falls back to `binance_convert` if config can't be read).
- **`{node_name}`** — resolved from `InternalConfig().node_name`, falling back
  to `lnd_config.default` in config. This means node cutovers (e.g.
  voltage → umbrel) do not invent the wrong sub-account — but if the new node
  has never been set as `lnd_config.default` (or `node_name`), the preset will
  show `unknown` and you should enter the correct sub-account manually.

Config loading errors are caught broadly (`_PRESET_CONFIG_ERRORS`) so the
preset UI never crashes the admin app.

## Where to Find It in the Code

| File | Role |
|---|---|
| `src/v4vapp_backend_v2/admin/routers/ledger_edit_presets.py` | Preset definitions, including `exchange_to_lightning` and `exchange_fee` |
| `src/v4vapp_backend_v2/admin/routers/ledger_editor.py` | Ledger Editor routes: page (`/`), `api/presets`, `api/create`, `api/create-batch` |
| `src/v4vapp_backend_v2/admin/templates/ledger_editor/editor.html.jinja` | Editor UI; renders preset buttons and `applyPreset()` fills the panels |
| `src/v4vapp_backend_v2/admin/admin_app.py` | Mounts the editor at prefix `/admin/ledger-editor` |
| `src/v4vapp_backend_v2/accounting/ledger_type_class.py` | `EXCHANGE_TO_NODE`, `EXCHANGE_FEES` ledger type definitions |

## Related Docs

- `docs/exchange_rebalance.md` — the rebalance system (trades *on* the
  exchange; unrelated to withdrawals, but uses the same accounts)
- `docs/magisats.md` — Lightning ↔ Magi (VSC) bridge (a different path for
  moving sats)
- `docs/balance_sheet_and_ledgers.*` — ledger and balance-sheet concepts

## Checklist Summary

1. Withdraw sats from Binance to the node manually (outside this app).
2. Verify arrival on the node.
3. Admin UI → Ledger Editor → **⚡ Exchange → Lightning** preset.
4. Enter transfer amount + withdrawal fee amounts; create the entries.
5. Confirm balances moved on `/admin/accounts`.
