# LND v0.22.0 Upgrade Plan (v4vapp-backend-v2)

Prepared against the [LND v0.22.0-beta release](https://github.com/lightningnetwork/lnd/releases/tag/v0.22.0-beta)
(full notes: `docs/release-notes/release-notes-0.22.0.md` in the lnd repo).

> **Progress (branch `lnd-v0.22-upgrade`):** vendored protos have been synced to
> **v0.21.8-beta** (matching the running nodes) and all stubs regenerated + verified
> (symbol check, smoke tests, full pytest suite). The swap to **v0.22.0-beta protos**
> (plan §4 Phase 1) waits until the Umbrel test node is upgraded, per decision.
> The 0.21.8 protos already remove the deprecated lnrpc payment RPCs, so the Phase 1
> delta to 0.22.0 is smaller than originally estimated. The regenerated stubs embed a
> grpcio ≥ 1.86.1 runtime floor, so the `grpcio`/`grpcio-tools` lower bounds in
> `pyproject.toml` were raised to match. §1/§2.1/A1/§3.1 were rewritten against the
> post-sync tree per PR #467 review.

## 1. Current state

| Item | Value |
|---|---|
| Production node (Legion, Tailscale) | `lightninglabs/lnd:v0.21.8-beta` |
| Dev node (Umbrel) | `lightninglabs/lnd:v0.21.8-beta` |
| Target node version | `lightninglabs/lnd:v0.22.0-beta` |
| Vendored protos (`lightning` / `router` / `invoices`) | **v0.21.8-beta — synced on this branch** (official upstream copies, stubs regenerated; includes `XFindBaseLocalChanAlias`, `DeleteForwardingHistory`) |
| gRPC stubs | Generated in-repo (`src/v4vapp_backend_v2/lnd_grpc/*_pb2*.py`), no `pyln-client` dependency |

The backend talks to LND **only via the vendored protobuf stubs** in
`src/v4vapp_backend_v2/lnd_grpc/` (regenerated with `grpc_tools.protoc` +
`modify_imports.py`, see `src/v4vapp_backend_v2/lnd_grpc/readme.md`).

**Key good news:** the payment path already uses `routerrpc.SendPaymentV2`
(not the deprecated `lnrpc.SendPayment`), so the biggest 0.22 change — removal
of the legacy lnrpc payment RPCs — does not touch production code paths.

## 2. Touch-point inventory

### 2.1 Files

| File | Role |
|---|---|
| `src/v4vapp_backend_v2/lnd_grpc/lightning.proto` + `lightning_pb2*.py` | lnrpc messages/stubs (v0.21.8-beta) |
| `src/v4vapp_backend_v2/lnd_grpc/router.proto` + `router_pb2*.py` | routerrpc |
| `src/v4vapp_backend_v2/lnd_grpc/invoices.proto` + `invoices_pb2*.py` | invoicesrpc |
| `src/v4vapp_backend_v2/lnd_grpc/lnd_client.py` | channel, 3 stubs, `GetInfo`, `WalletBalance` health probe, error classification (`_INVALID_INVOICE_MARKERS`) |
| `src/v4vapp_backend_v2/lnd_grpc/lnd_functions.py` | `SendPaymentV2`, `DecodePayReq`, `ListPayments`, `GetChanInfo`, `GetNodeInfo` |
| `src/lnd_monitor_v2.py` | `SubscribeInvoices`, `TrackPayments`, `SubscribeHtlcEvents`, `SubscribeChannelEvents`, `ListInvoices`, `ListPayments`, `ListChannels` |
| `src/v4vapp_backend_v2/grpc_models/lnd_events_group.py` | `HtlcEvent`/`Invoice`/`Payment` event grouping |
| `src/v4vapp_backend_v2/models/payment_models.py` | `Payment`, `Route`, `HTLCAttempt` (already has 0.22 `total_amt` fallback — commit `e97920bb`) |
| `src/v4vapp_backend_v2/models/invoice_models.py` | `Invoice`, `InvoiceState`, `InvoiceHTLCState` |
| `src/v4vapp_backend_v2/lnd_grpc/custom_decoders.py` | int64/uint64-preserving `MessageToDict` |
| `src/v4vapp_backend_v2/lnd_grpc/modify_imports.py` | post-`protoc` import fixer |
| `src/invoice_experiments.py`, `src/jupyter/*.py` | only `AddInvoice`/`AddHoldInvoice`/`SettleInvoice` callers (not production hot path) |
| `src/v4vapp_backend_v2/config/setup.py` | `lnd_config`, per-connection `outgoing_chan_ids`, fee limits |

### 2.2 RPCs actually called (all exist unchanged in 0.21.8 **and** 0.22.0)

- **lnrpc:** `GetInfo`, `WalletBalance`, `ChannelBalance`, `GetNodeInfo`, `GetChanInfo`, `ListPayments`, `ListInvoices`, `DecodePayReq`, `ListChannels`, `SubscribeInvoices`, `SubscribeChannelEvents`
- **routerrpc:** `SendPaymentV2`, `TrackPayments`, `SubscribeHtlcEvents`
- **invoicesrpc:** `AddHoldInvoice`, `SettleInvoice` (experiment scripts only)

`SendPaymentRequest` (incl. field 19 `outgoing_chan_ids` used for self-payments)
and `TrackPaymentsRequest` are byte-identical between 0.21.8 and 0.22.0.
`HTLCAttempt` is identical. No production code calls `NewAddress`,
`SendCoins`, `OpenChannel`, `CloseChannel`, `StopDaemon`, `UpdateChannelPolicy`,
`EstimateRouteFee`, or `SubscribeTransactions`.

## 3. Compatibility analysis — v0.22.0 changes vs. this codebase

### 3.1 No action needed (verified)

| 0.22 change | Why it's safe here |
|---|---|
| Removal of deprecated `lnrpc.SendPayment/SendPaymentSync/SendToRoute/SendToRouteSync` + `PaymentStatus`/`SendToRouteResponse` messages | Code uses `routerrpc.SendPaymentV2`; grep confirms zero references to the removed symbols outside generated `_pb2` files |
| `sat_per_byte` → `sat_per_vbyte` (CloseChannel/OpenChannel/SendCoins/SendMany/BumpFee) | None of these RPCs are called |
| `Route.total_amt`/`total_fees` deprecated — still declared in the 0.21.8/0.22.0 protos, but LND stopped populating them | `payment_models.Route.fill_total_amt_from_msat` validator already derives sats from `total_amt_msat` (commit `e97920bb`) |
| `Payment.value/creation_date/fee` deprecated — still declared in the 0.21.8/0.22.0 protos (fields 2/3/5, `[deprecated = true]`); LND may stop populating them | `Payment` model defaults (`0`, `datetime.now()`) cover absent values — defense for a future removal, not handling of deleted fields |
| `Payment.PaymentStatus.UNKNOWN = 0` deprecated — still declared; `Name(0)` still returns `"UNKNOWN"` | App uses its own `PaymentStatus` StrEnum (keeps `UNKNOWN`); `lnrpc_payment_status_name()` wraps `Name()` in try/except — defense for a future removal |
| `GetTransactions` `reverse` flag | Additive; not used |
| `UpdateChannelPolicy` `partial_update`, `EstimateRouteFee` `outgoing_chan_ids`, `Peer.onion_message_stats`, `signrpc` tweak | Additive; not used |
| `StopDaemon` → `FailedPrecondition` during wallet recovery | `StopDaemon` not called |
| grpc-gateway v2.29 / Swagger renames | REST only; backend is pure gRPC |
| Wallet upgrade (native SQL opt-in, KVDB default), CF-filter catch-up, reputation subsystem | Server-side; no RPC client impact. KVDB stays default — do **not** enable `--db.use-native-sql-wallet` in this upgrade |
| New `PaymentFailureReason` values 23–28 (`INVOICE_ALREADY_SETTLED`, …) | Additive enum values; `failure_reason` is stored as a string via `MessageToDict` |

### 3.2 Action required before/with the node upgrade

| # | 0.22 change | Impact | Action |
|---|---|---|---|
| A1 | Swap vendored protos to **v0.22.0-beta** (the 0.21.8 sync is already done on this branch) | The 0.21.8 fields (`Payment.first_hop_custom_records` (17), `Route.first_hop_amount_msat`/`custom_channel_data`, `Invoice.is_blinded`/`blinded_path_config`) are now decoded at the protobuf layer — but the pydantic models still do not store them (extra=ignore). 0.22-only additions still to pick up: `Invoice.PENDING_SETTLE`/`preimage_released`/`bolt12_detail`, `GetTransactionsRequest.reverse`, `Peer.onion_message_stats` | Regenerate stubs from v0.22.0-beta protos (§4 Phase 1) once Umbrel is upgraded. Wire-compatible against 0.21.8 servers: every RPC called exists in both, and 0.22 protos are a superset of 0.21.8 for all messages used |
| A2 | New invoice state `PENDING_SETTLE = 4` (only emitted when `invoices.usestatuspendingsettle=true`; default off → reported as `ACCEPTED`) | `invoice_models.InvoiceState` lacks the value → pydantic `ValidationError` if the flag is ever enabled on a node | Add `PENDING_SETTLE = "PENDING_SETTLE"` to `InvoiceState` and `InvoiceHTLCState` (plus HTLC `FAILED` — see A3) **before** enabling the flag anywhere. Treat any non-`SETTLED` state as not-yet-credited (existing `state == SETTLED` checks already do this) |
| A3 | Released collection failures exposed as HTLC `FAILED`; ordinary invoice can become `CANCELED` **after** its preimage was released; new output-only `Invoice.preimage_released` (0.22-only field) | Cancellation-based logic could mis-classify a released-but-failed invoice as "payment failed → refund/prune". Affected paths: `_lnd_invoice_is_prunable()`, `expired_unsettled_invoice_query`, cancel/refund handling in `process_invoice.py` / dash refund flow | Audit all `CANCELED` handling; when on 0.22, never refund/prune an invoice with `preimage_released=true`; on 0.21.8 the field is absent (defaults false) so keep current behavior there |
| A4 | BOLT text validation: disallowed Unicode rejected in BOLT 11 descriptions, memos, aliases (incl. newlines `U+000A`, ZWJ `U+200D` in emoji). lnd error text: `disallowed Unicode character U+XXXX` | `DecodePayReq`/`SendPaymentV2` can now fail on invoices whose description contains e.g. newlines or ZWJ emoji; `AddInvoice` in experiment scripts can fail on such memos | Add `"disallowed unicode character"` to `_INVALID_INVOICE_MARKERS` in `lnd_client.py` so it classifies as `LNDInvoiceError` (not a connection error / page). Sanitize memos before `AddInvoice` in `invoice_experiments.py`/jupyter scripts. Node alias must be checked pre-upgrade (invalid alias ⇒ lnd refuses to start) |
| A5 | `first_hop_custom_records` model gap (pre-existing) | `Payment.first_hop_custom_record: list[FirstHopCustomRecords]` never populates: LND sends a `map<uint64, bytes>` named `first_hop_custom_records` — now decoded at the protobuf layer (0.21.8 sync), but the model field name/shape mismatch means pydantic still ignores it | Convert map → `[{key, value}]` (or change the model to `dict[str, str] | None`) |
| A6 | ~~`lightning_pb2.pyi` (mypy stub) will be stale after regen~~ **Done on this branch** | mypy noise | Stubs regenerated with `--mypy_out` (mypy-protobuf in dev deps); ruff now also excludes `**/*_pb2.pyi` (added to `pyproject.toml`) |

### 3.3 Explicitly out of scope (future work)

- **BOLT 12 receiving** (`protocol.bolt12-offers` + native SQL + blinding + `bitcoin.timelockdelta ≤ 65532`; offer RPCs `CreateOffer/DecodeOffer/ListOffers/EnableOffer/DisableOffer`, `Invoice.bolt12_detail`). Receive-side only in 0.22; no payer support yet. Not required for compatibility.
- `DeleteCanceledInvoice` garbage-collection job.
- Hold invoices for offers (not in 0.22).

## 4. Work items (when approved)

### Phase 1 — stub refresh (safe against 0.21.8 nodes today)

1. Fetch v0.22.0-beta protos:
   - `lnrpc/lightning.proto` → `src/v4vapp_backend_v2/lnd_grpc/lightning.proto`
   - `lnrpc/routerrpc/router.proto` → `.../router.proto`
   - `lnrpc/invoicesrpc/invoices.proto` → `.../invoices.proto`
2. Regenerate (from `src/v4vapp_backend_v2/lnd_grpc/`, per its `readme.md`):
   ```sh
   python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. --mypy_out=. \
       lightning.proto router.proto invoices.proto
   python modify_imports.py   # rewrites `import x_pb2 as y__pb2` → `from . import ...`
   ```
   (If `--mypy_out` misbehaves, regenerate without it and delete `lightning_pb2.pyi`.)
3. Grep-verify no references to removed symbols (`lnrpc.SendRequest`, `lnrpc.SendResponse`, lnrpc `SendToRouteRequest`, lnrpc `PaymentStatus`, `SendToRouteResponse`). Current grep says: clean.
4. Implement A2 (enum values), A4 (error marker), A5 (custom-records mapping).
5. Run `uv sync && uv run pytest -x -q` (note: `pyproject.toml` has `asyncio_mode=auto`; `TESTING=True` skips live LND calls).
6. Integration check on the **Umbrel dev node (still 0.21.8)**: run `lnd_monitor_v2` with the dev config; confirm all four subscriptions connect, invoices/payments land in Mongo, and the reconnect logic survives an `lnd` container restart.

### Phase 2 — semantic hardening (still 0.21.8-compatible)

- A3 audit: enumerate every `InvoiceState.CANCELED` / `settled=false` branch
  (`_lnd_invoice_is_prunable`, `expired_unsettled_invoice_query`, dash refund,
  `process_invoice` bad-actor/cancel paths) and gate on `preimage_released`
  when present (0.22) — no behavior change on 0.21.8 where the field is absent.
- Memo sanitizer for experiment/jupyter `AddInvoice` callers (A4).
- Optional: passthrough fields for new LND data the models currently ignore
  (pydantic extra=ignore): `Invoice.is_blinded`/`bolt12_detail`,
  `Route.first_hop_amount_msat`/`custom_channel_data`, and
  `Payment.first_hop_custom_records` (see A5).

### Phase 3 — node upgrade runbook

Per-node **pre-checks** (both Legion and Umbrel):

1. `alias=` contains no disallowed Unicode (no newlines, no ZWJ emoji) — 0.22 refuses to start otherwise.
2. `invoices.usestatuspendingsettle` stays **off** (default) until Phase 1/2 code is deployed and verified; keeping it off also keeps downgrade safe.
3. No experimental feature combos that 0.22 now rejects at startup
   (`protocol.simple-taproot-chans`/`protocol.rbf-coop-close` with `protocol.no-any-segwit`; `protocol.no-any-segwit` itself).
4. `protocol.no-anchors` — deprecated, warning-only; remove at leisure.
5. If using Loop static-addr channels: Loop must be ≥ v0.36.0-beta (anchors default).
6. bitcoind: set `blockfilterindex=1` (recommended; 0.22 defaults to CF-filter catch-up).
7. **Do not** enable `--db.use-native-sql-wallet` / `db.use-native-sql` yet — KVDB→native-SQL wallet migration is unsupported/automatic-migration-free. Stay on KVDB for this upgrade.
8. Backups: fresh channel backup + confirm seed accessible. Existing `OPEN`/`ACCEPTED` invoices do **not** need settling first; hold invoices continue normally.

Upgrade order: **Umbrel dev first → observe 24–48 h → Legion prod.**

Post-upgrade verification (each node):

- `lncli getinfo` version = 0.22.0-beta; monitor logs show all subscriptions re-established.
- One small real payment + one `probe_only` payment through `send_lightning_to_pay_req` (probe path exercises `SendPaymentV2` failure classification).
- Invoice round-trip: create → pay → `SubscribeInvoices` SETTLED event → Mongo doc updated (settle fields pushed).
- `ListPayments`/`ListInvoices` backfill path still paginates (custom_decoders int64 handling).
- Kill/restart the lnd container once: confirm `check_connection` rebuilds the channel and subscriptions resume.

**Rollback:** downgrading 0.22 → 0.21.x is supported **only if** `usestatuspendingsettle` was never enabled and no `PENDING_SETTLE`/`FAILED` HTLC states were stored. If the flag was ever on: paginate `ListInvoices` (all parent states, via `last_index_offset`, including HTLC children) and confirm nothing is pending-settle/failed before downgrading. `listinvoices --pending_only` is insufficient.

### Phase 4 — optional follow-ups

- BOLT 12 receive support (needs native SQL migration plan of its own).
- `DeleteCanceledInvoice` maintenance job.
- Revisit `Payment.first_hop_custom_records` consumers once A5 lands.

## 5. Risk register

| Risk | Likelihood | Mitigation |
|---|---|---|
| `PENDING_SETTLE`/`FAILED` string breaks pydantic validation | Low (flag off by default) | A2 enum additions deployed before flag can be enabled |
| Released-then-canceled invoice refunded/pruned wrongly | Low (rare collection failure) | A3 audit + `preimage_released` gate |
| Payment to invoice with newline/ZWJ description fails on 0.22 | Medium (external invoices) | A4 marker → clean `LNDInvoiceError`, no pages; ask payee to reissue |
| Stale stubs keep dropping new fields | Certain today | Phase 1 regen |
| Node fails to start post-upgrade (alias/features) | Low | Phase 3 pre-checks |
| Downgrade blocked by stored pending states | Low | Keep flag off; rollback procedure above |

## 6. References

- Release: https://github.com/lightningnetwork/lnd/releases/tag/v0.22.0-beta
- Full notes: `docs/release-notes/release-notes-0.22.0.md` @ v0.22.0-beta (Breaking Changes: PR #10889 sat_per_byte, #11396 WalletKit leases, #11422 static-remote-key, #11555 pending-settle, #11586 feature deps, #11632 BOLT text validation, #11718/#11719 wallets, #11741 ListAccounts)
- Stub regeneration: `src/v4vapp_backend_v2/lnd_grpc/readme.md`
- Existing 0.22 prep in code: commit `e97920bb` ("derive Route.total_amt from millisatoshis when LND omits it")