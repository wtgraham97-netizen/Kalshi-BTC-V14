# Kalshi V14.1 — BTC, independent shutdown

Experimental real-money strategy. Disarmed by default. No proven edge; stops and fills are not guaranteed. This update removes PostgreSQL and all peer shutdown/permission dependencies. It is intended for fresh, not-yet-armed V14 services, not migration of active positions.

## Trading rules

KXBTC15M: favorite best bid >= 80c; buy same side at maximum 80c. Native stop 70c, target 95c, 10c native slippage / 60c backup floor (assumption inherited from V13). Quantity 2, 4, 8, 16, 32, 64, 128.

One attempt per market, one position per strategy, YES/NO supported. No strike-distance filter. Entries from opening until more than 35 seconds remain; resting entry expires after at most 30 seconds (or close minus 20 seconds). Existing native exit and recovery code retained. Fee-adjusted realized loss doubles only this bot's next quantity; a net win resets this bot to base; break-even or verified unfilled order leaves streak unchanged. Seven consecutive net losses persistently latch THIS bot's halt and block an eighth trade. Other bot is unaffected. No automatic rearm. Existing positions continue exit management; pending entries are canceled and reconciled on halt when APIs are healthy. Unknown state requires manual reconciliation.

Both may use the same Kalshi account, but there is **no shared cash reservation**. Each reads available cash at entry and skips if full quantity plus $0.07 per-contract entry fee reserve does not fit. Concurrent entries can race for cash; one may be rejected. Do not assume separate balances, guaranteed execution or capped dollar loss. Seven losses can consume substantial capital, and stops may slip or fail. Use separate accounts/subaccounts if appropriate and supported; otherwise monitor combined exposure.

## Transition from V13

1. Preserve V13 repos and volumes. In V13 live Railway shell run `touch /data/STOP_NEW_ENTRIES`. Keep V13 running until it confirms `FINISHED`. Independently inspect Kalshi Pro: zero open positions, zero resting entry orders, and no unresolved conditional exits. Export final trading/state data. Remove only the old active deployment; do not delete the old service or volume. Disable auto-deploy for archived services to avoid inadvertent restart. Stop paper bot separately after its simulated position closes if you want to archive it. Do not arm V14 before old live service is stopped and exchange is independently verified flat.
2. Replace the contents of the already-created private `Kalshi-BTC-V14` repo with this ZIP's contents (including tests). Commit to main. The file `shared.py` retains its name for compatibility but is entirely local; `tests/test_postgres_integration.py` now runs local SQLite tests. No external database is needed. Never commit API credentials.
3. Create the matching Railway service from this GitHub repository. One replica. Attach a **new dedicated persistent volume at `/data`**. Do not reuse V13 data or the other V14 bot's volume. In Railway variables set `KALSHI_API_KEY_ID` and `KALSHI_PRIVATE_KEY_PEM` from your secure existing credentials. Do not print secrets. Remove unused `V14_DATABASE_URL` if set. Do NOT set `V14_ARM` yet. Container should log `V14 DISARMED BTC no exchange requests or orders`.
4. In the new service shell (Railway SSH), run `python shared.py init` then `python shared.py status`. This creates an initially disarmed SQLite control only on a fresh volume, and is idempotent. Expect armed false, halt null, streak 0 and active empty. Run `python preflight.py` for a read-only account-wide flat/ordinary orders check. Check conditional exits in Kalshi Pro separately. Run these checks for BOTH services while both are disarmed. Do not arm until native order/exit integration is verified in a safe non-live environment.
5. When explicitly ready, set `V14_ARM=AUTHORIZE_V14_BTC_REAL_MONEY` for this service. This allows authenticated reads and exit management but the local control remains disarmed. Confirm startup `V14 START` and heartbeat `local_armed False`; check there is no exposure and no error. Only after the V13 transition and all preflight checks are complete, from this service shell execute:

```
python shared.py arm --confirm V13_FLAT_AND_STOPPED
```

This authorizes THIS strategy only; it checks this market series is flat. Repeat the separate process in the other service only if you wish to arm it. Do not run the arm command just to test a deployment. If either service is already trading, do not reuse account-wide preflight to pretend the account is flat. The initial account-wide check must precede the first arming.

## Monitoring and local shutdown

- `python shared.py status`: local armed state, loss count, halt latch and active intent.
- `python shared.py results`: local actual fee-net trade ledger (exactly once by client ID).
- `python shared.py halt`: latches only this bot, no new entries; keeps managing active position. `touch /data/STOP_NEW_ENTRIES` also stops this strategy and lets it drain before FINISHED. Verify exchange exposure and orders independently. Never remove ARM credentials, deployment or volume while a position is open.
- Loss count and results persist in `/data/v14_btc_control.sqlite3`; order state in `/data/v14_btc_state.json`. Local file lock serializes this strategy's entry intents and halt; SQLite transaction commits result and loss transition together. Missing or corrupt control fails closed. Do not delete or reset the database to bypass the halt. Archive files only after verified flat; if copying during activity use SQLite backup API instead of copying a live database file.
- If the engine reports HALTED/unknown exchange write, inspect the exchange directly. Do not restart blindly. Native protection may still be active but is not guaranteed. Separate bot is not automatically stopped by this local halt.

## Verification

32 offline tests passed for this repository, including actual local SQLite persistence/reopen, exact-once results, seven consecutive losses, local halt independence, win reset, unfilled entry behavior and fee-net result logic. No live exchange testing or Railway deployment was performed. Inherited native bracket compatibility, especially ETH fractional-cent stop, remains unverified. Do not assume offline tests establish execution safety or profitability.
