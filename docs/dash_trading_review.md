# Dash trading and the pending rebalance system

| Field | Value |
|---|---|
| **Date** | 2026-12-09 |
| **Checkout** | `feat/dash-net-rebalance`, branched from `develop` at `a829679f` |
| **Question** | Is Dash/BTC traded on Binance the same back-to-back way as Hive/BTC, and does Dash need its own pending page? |

Back-to-back here means the Hive pattern: customer buys and customer sells land on one pair, offset each other, and Binance sees only the net once that net clears the minimum.

## Status

On `feat/dash-net-rebalance`, DASH/BTC uses the same Binance net as HIVE/BTC. `rebalance_queue_task` passes `net=True` when the base is HIVE or DASH, the quote is BTC, and the provider is `binance`. The pending page shows the net button and the chunk boxes for both pairs. Releasing the hold tries the HIVE/BTC net and then the DASH/BTC net. Testnet has no DASHBTC book, so a Dash order is the DASHUSDT and BTCUSDT spot legs, rounded down to 0.001 DASH. Mainnet still uses Convert. Magi stays comparison-only. A refund or a development probe does not cancel a sell that was already queued. There is still no Lightning-to-Dash buy.

## Short answer

Dash/BTC is a real Binance Convert pair, and a settled Dash invoice queues a sell of that Dash for BTC. That sell now offsets a Dash buy on the same pair, and Binance sees only the net. There is no customer flow that buys Dash with BTC, so with only sells the net equals the sell side. The pending page already shows a Dash card beside Hive. A second pending page would split one book and one hold switch. Keep one page.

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

So the exchange adapter can sell or buy Dash for BTC. The application queues sells from settled invoices. A buy row, when one exists, offsets that sell before the order.

## Hive and Dash both net

`rebalance_queue_task` sets `net=True` when `customer_net_pair` is true and the provider is `binance`. That pair is HIVE/BTC or DASH/BTC. `customer_hive_btc` is the older name and calls the same check. Magi and any other pair stay on one side.

| | Hive/BTC | Dash/BTC |
|---|---|---|
| Sell queued from | Hive or HBD deposit → Lightning (`hive_to_keepsats`). HBD is stored as HIVE. | Settled Dash invoice (`_queue_dash_sell`). |
| Buy queued from | Lightning → Hive or HBD (`keepsats_to_hive`). | Nothing. Payouts do not buy. |
| What Binance receives | `abs(sell − buy)` once that net clears quantity and notional. The smaller side is an internal offset. | The same net. With only sells, the net is the sell side. A buy row offsets it. `test_dash_nets_the_difference` locks this in. |
| Pair lock | `rebalance_trade_locks` around the net order. | The same lock, keyed by DASH, BTC, and the exchange. |
| Save before the order | The new quantity is saved, then the net is traded. A Binance reject keeps the add. | The same save-first path. |
| Manual button | `POST /admin/api/dashboard/pending-rebalances/net-trade`. Chunks and, in development, any-size buy or sell. | The same endpoint. The chunk label says Dash. The API field stays `chunk_hive`. |
| Hold release | Sidebar release writes the Redis flag off and sends the HIVE/BTC net, then the DASH/BTC net. | A pair under its minimum does not stop the other. |
| Testnet treasury top-up | `binance_monitor.testnet_rebalance` buys HIVE toward a target and must not pass `net=True`. | No Dash target buy. |
| Testnet order | HIVEUSDT then BTCUSDT, whole HIVE. | DASHUSDT then BTCUSDT, quantity rounded down to 0.001 DASH. |

`hold_trades` is one flag for the default exchange, not per pair. `rebalance_queue_task` reads it after the 10 second wait and passes it into `add_pending_rebalance` for Hive and Dash. While the hold is on, a Dash sell is saved and the result is HELD. Customer settlement still completes. Releasing the hold sends a ready Dash net without waiting for the next invoice.

`no_trade` returns before any pending write, for every pair.

A refund does not unwind the sell. `_queue_dash_sell` is scheduled inside `post_invoice_settlement`, before Lightning succeeds, fails, or is probed. The task has no cancel. Ten seconds later it still adds the full received Dash. If Lightning failed and the Dash was sent back on-chain, Binance can still sell Dash the treasury no longer needs to hedge. The same queue runs for a development probe.

Ledger booking of a fill is ready for either direction. `exchange_accounting` uses duffs and msats when the base asset is DASH, and Hive and msats otherwise. `cust_id` on an automatic fill is the invoice’s server id. A manual Hive net is booked as `treasury`.

## How Dash shows up on the pending page

One Mongo collection, `pending_rebalances`. One row per base, quote, direction, and exchange. `GET /admin/api/dashboard/pending-rebalances` groups those rows into pairs. Hive/BTC and Dash/BTC are separate groups. HBD does not get its own group.

`/admin/pending-rebalances` renders every pair the API returns. For Dash, `net.wired` is true, so the card shows the net button and the Dash/sats chunk boxes. The dashboard card “Pending Buys and Sells” draws the same split chart for every pair and links to that page. The net bar is the quantity the button and the automatic path both trade.

A Dash order line reads `sats_dash` and the Dash quantity. The rate is labelled `sats/DASH`. Recent HIVE/BTC and DASH/BTC fills print the rate to one decimal sat. Other BTC pairs stay whole sats.

The in-flight lock, the chunk boxes, development any-size trades, and the hold-release preview cover HIVE/BTC and DASH/BTC. The allow-list is `customer_net_pair`. It is not a second collection or a second route. In development, with no pending row, the page offers a HIVE/BTC card and a DASH/BTC card so a testnet operator can send either pair.

## Separate pending page

Do not add `/admin/pending-rebalances/dash` or a second sidebar entry.

- Both pairs already share the collection, the API, the chart, and the recent-fills list. A Dash card appears on the current page as soon as a row exists.
- The controls that differ are already hidden for Dash. A second page would duplicate the chart and the fills, and it would hide that the hold switch covers both.
- There is no customer Dash buy yet. With only sells, the Dash card is a sell pile whose net equals that sell.
- When a Lightning-to-Dash flow exists, it should call `rebalance_queue_task` with direction buy, base Dash, quote BTC. That buy joins the net already wired for the pair. It belongs on this page.
- If the two pair cards make a busy page hard to scan, add an All / HIVE/BTC / DASH/BTC filter on the same route. The dashboard summary can keep both charts.

One gap remains before Dash is used for live hedging. A refund or a development probe does not cancel the queued sell. The sell is saved before the order and takes the pair lock, and Dash order lines read `sats_dash`.

## Where this lives

| Piece | Path |
|---|---|
| Sell queue | `src/v4vapp_backend_v2/process/process_dash.py` `_queue_dash_sell` |
| Net gate | `exchange_process.rebalance_queue_task`, `exchange_rebalance.customer_net_pair` |
| Single-side vs net | `add_pending_rebalance` |
| Convert and the USDT cross | `conversion/binance_swap_adapter.py` |
| Pending API and the net preview | `admin/routers/dashboard_api.py` `_net_preview` |
| Pending page | `admin/templates/pending_rebalances/index.html.jinja` |
| Hive net plan | `docs/plans/net_rebalance_plan.md` |
| Older rebalance write-up | `docs/exchange_rebalance.md` (Hive directions only; it still describes the pre-net single-side check) |
