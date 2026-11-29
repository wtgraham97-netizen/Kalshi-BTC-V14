# Kalshi V14 — BTC live trading repository

**Experimental real-money strategy. Disarmed by default. No proven edge, no guarantee of fills, stop execution, recovery or maximum loss. Do not arm until the V13 services are drained and stopped, both V14 services are configured, and the exchange and database integration checks are complete.**

## Strategy

KXBTC15M: favorite best bid >= 80c; buy same side at maximum 80c. Native stop 70c, target 95c, 10c native slippage / 60c backup floor (assumption inherited from V13). Quantity 2, 4, 8, 16, 32, 64, 128.

Both bots have their own loss streak and quantity ladder. A completed trade is classified using actual exchange entry/exit fills, actual fees, and verified settlement revenue. Loss increments only that strategy's streak; win resets only that strategy's streak. Zero net P&L and verified unfilled orders leave streak unchanged. The seventh consecutive realized net loss by either strategy atomically latches a shared halt in PostgreSQL; no eighth trade, no automatic rearm. The peer may finish an already open position. Resting entry remainders are canceled when the shared halt is observed, with fill reconciliation. An exchange order already in flight or a loss not yet reconciled can race the halt; no claim of instantaneous cross-exchange cancellation. Native exchange exits are not guaranteed.

Implementation decisions where not specified: both support YES and NO, no underlying strike-distance filter, one entry attempt per market, one position per strategy, first market opening through >35 seconds remaining, 30-second resting entry window (or close minus 20 seconds, whichever comes first). Full target quantity must fit cash plus a conservative $0.07 per-contract fee reserve; peer outstanding commitment is subtracted conservatively, potentially double-counting a filled peer order. Insufficient cash skips rather than shrinking ladder size. Exchange partial fills may be smaller than target; progression uses the actual completed net result. No shared bankroll claim, stop-risk cap, or assurance seven losses cannot exhaust funds. Do not reuse V13 volumes.

## Setup — both repositories

1. Preserve V13 source, data and settings. On V13 live Railway shell `touch /data/STOP_NEW_ENTRIES`; wait for `FINISHED` and manually verify Kalshi Pro shows zero positions, zero outstanding entry orders and no residual conditional exits. Export volume/history before removing active deployments. Do not delete V13 services, volumes or repos. Verify old bots cannot submit orders before arming V14.
2. Create two **private** GitHub repositories: `Kalshi-BTC-V14` and `Kalshi-ETH-V14`. Upload the matching ZIP contents at each repo root. Do not upload credentials. Commit to `main`. Do not upload the outer ZIP file itself.
3. In Railway project `motivated-integrity`, create two new services from the matching repos, and one PostgreSQL database (name `Postgres` or adjust references below). Both workers MUST point to the same database and same Kalshi account. Attach separate persistent volumes at `/data`, one replica each; do not attach archived V13 volumes. Set each service's private variables:

```
V14_DATABASE_URL=${{Postgres.DATABASE_URL}}
KALSHI_API_KEY_ID=<your key ID>
KALSHI_PRIVATE_KEY_PEM=<your private key; Railway variable only>
```

Do not set `V14_ARM` yet. Startup should log `V14 DISARMED ... no exchange requests or orders`. The database URL must be the same on both workers, not two different databases. Do not print secrets. A missing DB, missing schema, or unavailable connection blocks new orders. A missing local volume blocks live startup.

4. Verify integration against a disposable PostgreSQL database, not production. From source: `python -m pip install -r requirements.txt`, `python -m unittest discover -s tests -v`. For the optional real DB test set `V14_TEST_DATABASE_URL` to the disposable DB URL. Tests never contact Kalshi. Do not use production database for test. The DB integration test was not run in the build environment (no PostgreSQL available). Confirm endpoint compatibility and native bracket behavior in a non-live environment before arming. ETH is particularly unverified at fractional-cent stops and 0-cent native slippage. No live orders were sent during build.
5. SSH into either new service via Railway CLI/dashboard. `python shared.py init` initializes shared tables and a disarmed state. This is idempotent and does not reset prior state. `python shared.py status` should report both streaks 0, active empty, armed false. From each new service run `python preflight.py` (read-only check of entire account, including ordinary resting orders). Manually check conditional exits too. If output is not flat, do not arm.
6. Set `V14_ARM=AUTHORIZE_V14_BTC_REAL_MONEY` on this service; the other service requires its own `AUTHORIZE_V14_BTC_REAL_MONEY` or `AUTHORIZE_V14_ETH_REAL_MONEY` value. This permits authenticated reads, but shared database remains disarmed. Verify both logs show `V14 START` and regular `V14 HEARTBEAT` with shared_armed False. Only after checking both workers and confirming V13 is stopped, account flat, and non-live integration/exit checks are satisfactory, enable shared permission from either service:

```
python shared.py arm --confirm V13_FLAT_AND_STOPPED
```

The command independently checks account-wide ordinary orders and positions (read only); conditional orders and V13 service status still require manual verification. This is an explicit real-money action; both bots can trade after it. Do not run it to test a deployment. No automatic rearm after a halt; manual reconciliation and a reviewed new session are required. Do not delete DB state or files to bypass the latch.

## Monitoring and drain

- `python shared.py status` prints streaks, next authorization, shared halt and outstanding reserved intents. `python shared.py results` prints the actual net ledger (deduplicated by entry client ID).
- `V14 ENTRY REQUEST`, `REAL ENTRY FILL VERIFIED`, `KALSHI NATIVE TP/SL VERIFIED`, `V14 RESULT`, and `V14 HEARTBEAT` logs show order and state lifecycle.
- To halt both immediately for new entries: `python shared.py halt` from either service. Pending entries are canceled/reconciled, existing positions continue exit/settlement management when APIs are healthy. Verify actual account positions/orders independently. `/data/STOP_NEW_ENTRIES` is an additional local operator stop. Do not remove an active deployment or credentials while exposure remains. If DB or exchange is down, native exits may still act but manual monitoring is required. If a shared write is uncertain, do not retry orders manually without reconciling client IDs.
- Persistent DB advisory lock serializes shared entry submission and result recording. An entry intent is committed before sending an order; missing acknowledgement blocks both strategies. Local atomic state stores order IDs/position; DB records fee-net results and both counters in one transaction. If state/DB is lost or corrupted, do not reinitialize while armed; halt and reconcile. No guarantee of distributed atomicity with an external exchange. A peer may have already entered before the seventh loss is observed; those positions retain existing exit logic.
- The inherited V13 exchange-native entry-with-exit-trigger API and portfolio/fill reconciliation routines are reused; V14 pricing and new ETH usage have not been confirmed on exchange. If native entry bracket rejected, no fallback to an unprotected entry. Unknown writes or inconsistent fills fail closed and require manual verification. Exit orderbook gaps can produce no fill; full premium may be lost. A safety halt is not a forced liquidation.
