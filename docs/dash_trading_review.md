# Dash trading and the pending rebalance system

| Field | Value |
|---|---|
| **Date** | 2026-12-09 |
| **Checkout** | `fix/external-to-hive-receipt-notice` at `5a799f69` |
| **Question** | Is Dash/BTC traded on Binance the same back-to-back way as Hive/BTC, and does Dash need its own pending page? |

Back-to-back here means the Hive pattern: customer buys and customer sells land on one pair, offset each other, and Binance sees only the net once that net clears the minimum.

## Short answer

Dash/BTC is a real Binance Convert pair, and a settled Dash invoice does queue a sell of that Dash for BTC. It does not offset a buy. There is no customer flow that buys Dash with BTC. The pending page already shows a Dash card beside Hive when a Dash row exists. A second pending page would split one book and one hold switch. Keep one page.

## What the Dash product does today

`/v2/dash` is mounted on the API with no API-key gate. Without a resolving `dash_config.default`, invoice, payout, and wallet routes return 503 and `GET /v2/dash/health` stays up with status disabled. `dash_monitor` waits on shutdown and does not poll dashd.

The live customer path, once a connection resolves, is inbound only:

1. `POST /v2/dash/invoices` locks a Dash address against a Lightning invoice.
2. `dash_monitor` watches the chain. A SETTLED or OVERPAID `dash_invoices` document is in the `db_monitor` change stream (`dash_invoices_pipeline` in `simple_pipelines.py`).
3. `process_dash_invoice` books `CONV_DASH_TO_SATS` (Treasury Dash vs VSC Liability) and an optional fee.
4. That same settlement calls `_queue_dash_sell`, which waits 10 seconds and then calls `rebalance_queue_task` with `base_asset="DASH"`, `quote_asset="BTC"`, direction sell.
5. Lightning is then paid or probed. A failed payment tries an on-chain refund (`DASH_REFUND`) when payouts can sign. If the refund cannot be sent, net sats are parked on Dash Payment Tests.

`POST /v2/dash/payouts` spends the on-chain wallet. It does not call `rebalance_queue_task` and does not buy Dash on Binance.

Production Lightning follows `lightning_probe_only`: when `development.enabled` is false the payment is a real send. Probing is a development behaviour, used when `lightning_payments_enabled` is false or the invoice destination is another node. The comment at the top of `process_dash.py`, and the Dash stage notes in `overwatch_flows.py`, still say probing follows `payouts_enabled`. The function is the rule. `payouts_enabled` plus a matching mnemonic is what allows an on-chain payout or refund.

`production.fromhome.config.yaml` has no `dash_config` block. Binance there is mainnet, with `min_base_qty` HIVE 50 and DASH 0.5. That host does not settle Dash invoices, so it does not write Dash pending rows.

`devhive` and `devdocker` do configure Dash testnet, with `payouts_enabled` and `lightning_payments_enabled` true. Their Binance mode is testnet. `no_trade` is unset, so it stays false. `devhive` testnet `hold_trades` is false, and its testnet floor is HIVE 500 / DASH 0.5. `devdocker` testnet `hold_trades` is true, floor HIVE 50 / DASH 0.5. On devhive a settled invoice can send a real testnet Dash sell. On devdocker the same sell is saved and held.

## Binance can trade Dash for BTC

Checked against public Binance on 2026-12-09.

| Market | Status |
|---|---|
| Convert DASH → BTC | Listed. `fromAssetMinAmount` 0.00035 DASH, `toAssetMinAmount` 0.00000021 BTC (21 sats). |
| Convert BTC → DASH | Listed. Same 21-sat and 0.00035 DASH floors. `fromAssetMaxAmount` 1 BTC, `toAssetMaxAmount` 1700 DASH. |
| Spot DASHBTC | `BREAK`. Book ticker bid and ask are zero. |
| Spot DASHUSDT | `TRADING`. Mid about 28.935 USDT. BTCUSDT mid about 48,681. |

`BinanceSwapAdapter` treats Dash as a normal base asset.

- Mainnet `market_sell` / `market_buy` use Convert (`_execute_swap`), one quote, not the halted DASHBTC book. A buy spends BTC to receive a set amount of Dash. A sell spends Dash to receive BTC. `_build_trade_quote` writes the fill into `dash_usd`.
- Mainnet `get_current_price` uses a two-sided DASHBTC mid when the book has both a bid and an ask. With the book empty it uses DASHUSDT / BTCUSDT. Pending quote values follow that cross. They do not use the halted last print.
- Testnet has no DASHBTC book. `_needs_usdt_cross` sends the order as two spot legs (DASHUSDT and BTCUSDT), the same cross Hive uses when HIVEBTC is missing. A failed second leg names the filled first order and leaves pending unreduced.
- `min_base_qty` replaces the built-in floor for assets it names. The built-in floor is HIVE 50 and DASH 0.5. A higher exchange minimum still wins. Convert’s 0.00035 DASH is below 0.5, so 0.5 Dash is the quantity that must clear. At the prices above, 0.5 Dash is about 29,700 sats, far above the 21-sat Convert notional.

So the exchange adapter can sell or buy Dash for BTC. The application only asks it to sell, and only the whole sell pile.

## Hive nets. Dash sells its own side.

`rebalance_queue_task` sets `net=True` only when `customer_hive_btc` is true and the provider is `binance`. `customer_hive_btc` is HIVE and BTC. Dash always passes `net=False`.

| | Hive/BTC | Dash/BTC |
|---|---|---|
| Sell queued from | Hive or HBD deposit → Lightning (`hive_to_keepsats`). HBD is stored as HIVE. | Settled Dash invoice (`_queue_dash_sell`). |
| Buy queued from | Lightning → Hive or HBD (`keepsats_to_hive`). | Nothing. Payouts do not buy. |
| What Binance receives | `abs(sell − buy)` once that net clears quantity and notional. The smaller side is an internal offset. | The whole sell row, once that row alone clears 0.5 Dash and the sats minimum. A Dash buy row, if one were written by hand, is ignored. `test_dash_still_trades_its_own_side` locks this in. |
| Pair lock | `rebalance_trade_locks` around the net order. | The single-side path does not claim the lock. Two overlapping Dash sells can both read the same row and both send. |
| Save before the order | The new quantity is saved, then the net is traded. A Binance reject keeps the add. | The add is in memory until a successful fill or a local below-minimum return. `ExchangeBelowMinimumError` and connection errors return without saving that add. |
| Manual button | `POST /admin/api/dashboard/pending-rebalances/net-trade`. Chunks and, in development, any-size Hive buy or sell. | `execute_manual_net_trade` refuses with `UNNETTED_PAIR_NOTE`. |
| Hold release | Sidebar release writes the Redis flag off and sends one HIVE/BTC net. | The same release leaves Dash pending. The sidebar says Dash is not sent by this switch. |
| Testnet treasury top-up | `binance_monitor.testnet_rebalance` buys HIVE toward a target and must not pass `net=True`. | No Dash target buy. |

`hold_trades` is one flag for the default exchange, not per pair. `rebalance_queue_task` reads it after the 10 second wait and passes it into `add_pending_rebalance` for Hive and Dash. While the hold is on, a Dash sell is saved and the result is HELD. Customer settlement still completes. The next Dash invoice, after the hold is off, is what trades the accumulated sell. Releasing the hold does not.

`no_trade` returns before any pending write, for every pair.

A refund does not unwind the sell. `_queue_dash_sell` is scheduled inside `post_invoice_settlement`, before Lightning succeeds, fails, or is probed. The task has no cancel. Ten seconds later it still adds the full received Dash. If Lightning failed and the Dash was sent back on-chain, Binance can still sell Dash the treasury no longer needs to hedge. The same queue runs for a development probe.

Ledger booking of a fill is ready for either direction. `exchange_accounting` uses duffs and msats when the base asset is DASH, and Hive and msats otherwise. `cust_id` on an automatic fill is the invoice’s server id. A manual Hive net is booked as `treasury`.

## How Dash shows up on the pending page

One Mongo collection, `pending_rebalances`. One row per base, quote, direction, and exchange. `GET /admin/api/dashboard/pending-rebalances` groups those rows into pairs. Hive/BTC and Dash/BTC are separate groups. HBD does not get its own group.

`/admin/pending-rebalances` renders every pair the API returns. For Dash, `net.wired` is false, so the card shows the note that Dash still trades each side on its own, and it hides the net button and the Hive/sats chunk boxes. The dashboard card “Pending Buys and Sells” draws the same split chart for every pair and links to that page. It does not repeat the note. Side progress on a Dash row is the number that decides the automatic trade. The net bar on that chart is a picture of sell minus buy. Nothing trades that net.

Order lines are Hive-shaped. `describe_ledger_order` reads `sats_hive` and the Hive equivalent on the conversion. A Dash conversion also stores `sats_dash` and the Dash amount. A Dash line can therefore show a sats-per-Hive rate, and the side average can weight sats by Hive and then label the result `sats/DASH`. Amount formatting of the duff debit itself is correct (`0.000 DASH` style via duffs / 1e8). Recent fills already mix symbols. Hive/BTC rates print to one decimal sat. Other BTC pairs stay whole sats.

The in-flight lock, the chunk boxes, development any-size trades, and the hold-release preview are all Hive/BTC. Widening them is a pair allow-list change in `customer_hive_btc`, `execute_manual_net_trade`, and `_drain_hive_btc_net`. It is not a second collection or a second route.

## Separate pending page

Do not add `/admin/pending-rebalances/dash` or a second sidebar entry.

- Both pairs already share the collection, the API, the chart, and the recent-fills list. A Dash card appears on the current page as soon as a row exists.
- The controls that differ are already hidden for Dash. A second page would duplicate the chart and the fills, and it would hide that the hold switch covers both.
- There is no Dash buy side yet. A dedicated page would be a single sell pile plus the unnetted note.
- When a Lightning-to-Dash flow exists, it should call `rebalance_queue_task` with direction buy, base Dash, quote BTC, and then Dash should join the same net rule as Hive: one order for `abs(sell − buy)`, same pair lock, same save-before-trade. That still belongs on this page, as a second pair section.
- If the Hive controls make a busy page hard to scan, add an All / HIVE/BTC / DASH/BTC filter on the same route. The dashboard summary can keep both charts.

Before Dash is turned on for live hedging, three behaviours should change in the existing path. Cancel or reverse the queued sell when Lightning is only probed or the Dash is refunded. Save the Dash add before the order, and take the pair lock, the way the Hive net already does. Read `sats_dash` and the Dash quantity for Dash order lines and the side average.

## Where this lives

| Piece | Path |
|---|---|
| Sell queue | `src/v4vapp_backend_v2/process/process_dash.py` `_queue_dash_sell` |
| Net gate | `exchange_process.rebalance_queue_task`, `exchange_rebalance.customer_hive_btc` |
| Single-side vs net | `add_pending_rebalance` |
| Convert and the USDT cross | `conversion/binance_swap_adapter.py` |
| Pending API and the unnetted note | `admin/routers/dashboard_api.py` `_net_preview` |
| Pending page | `admin/templates/pending_rebalances/index.html.jinja` |
| Hive net plan | `docs/plans/net_rebalance_plan.md` |
| Older rebalance write-up | `docs/exchange_rebalance.md` (Hive directions only; it still describes the pre-net single-side check) |
