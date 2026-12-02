from __future__ import annotations
import fcntl
import json
import os
import sys
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from pathlib import Path

from kalshi_bot import Configuration, KalshiPublic, number, favorable
from kalshi_api_helpers import (API, PilotError, TRIGGER, MAX_ENTRY, STOP, TP,
                           ONE, window, tick_ok, get_btc_feed,
                           assert_no_btc_orders_or_positions)

from strategy import (NAME,SERIES,ARM,STOP,SLIPPAGE_CENTS,EXIT_FLOOR,
                      MIN_SECONDS_LEFT,ENTRY_SECONDS,FEE_RESERVE,signal_side)
from shared import Control
from v19_control import target_qty
from strategy import validate_fee_metadata
from liquidity import emit, near_exit, report_fills, start_observer
ARM_VALUE=ARM
CHECK_INTERVAL=2.0
NATIVE_STOP=STOP
EXIT_SLIPPAGE_CENTS=SLIPPAGE_CENTS
NATIVE_GRACE_SECONDS=2.0
MAX_MARKET_HISTORY=2048
STATE_DIR=Path('/data')
STATE_FILE=STATE_DIR / ('v14_'+NAME.lower()+'_state.json')
STOP_FILE=STATE_DIR / 'STOP_NEW_ENTRIES'
LOCK_FILE=STATE_DIR / ('v14_'+NAME.lower()+'.lock')
ENGINE_REVISION='v14.1-'+NAME.lower()+'-independent-seven-loss-local-halt'
CONTROL=None
ACTIVE = {'ENTRY_SENDING', 'ENTRY_RESTING', 'ENTRY_FILLED', 'NATIVE_PROTECTED',
          'SETTLEMENT_PENDING', 'EXIT_RECONCILING'}


def log(*values):
    print(time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime()), *values, flush=True)


def persist(s: dict):
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix('.tmp')
    with tmp.open('w', encoding='utf-8') as out:
        json.dump(s, out, indent=2, sort_keys=True)
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, STATE_FILE)


def read_state() -> dict | None:
    if not STATE_FILE.exists():
        return None
    x = json.loads(STATE_FILE.read_text())
    if x.get('schema') != 14 or x.get('engine_revision') != ENGINE_REVISION:
        raise PilotError('Unrecognized state schema: refusing live trading')
    return x


def check_preflight():
    if os.environ.get('V14_ARM') != ARM_VALUE:
        raise PilotError('DISARMED: explicit V19 live authorization missing')
    if not STATE_DIR.is_mount():
        raise PilotError('No persistent volume at /data')


def available_cents(api):
    return int(number(api.balance()['balance']))


class V14Markets(KalshiPublic):
    def active_market(self, now, duration=900):
        from kalshi_bot import parse_time
        resp=self._get('/markets',{'series_ticker':SERIES,'status':'open','limit':100})
        if resp.get('cursor'): raise PilotError('Market list paginated')
        eligible=[m for m in resp.get('markets',[]) if m.get('ticker','').startswith(SERIES+'-')
                  and 0 < parse_time(m['close_time'])-now <= duration]
        return min(eligible,key=lambda m:parse_time(m['close_time'])) if eligible else None
    def snapshot(self,ticker):
        from kalshi_bot import MarketSnapshot, parse_time, orderbook_to_quotes
        if not ticker.startswith(SERIES+'-'): raise PilotError('Wrong series')
        m=self._get('/markets/'+ticker)['market']
        if m.get('ticker')!=ticker: raise PilotError('Wrong market response')
        yes,no=orderbook_to_quotes(self._get('/markets/'+ticker+'/orderbook',{'depth':1}))
        return MarketSnapshot(ticker,Decimal(0),parse_time(m['close_time']),m.get('status',''),yes,no,
                              str(m.get('result') or '').lower(),m.get('price_ranges') or [])


def realized_net_pnl(api, p):
    """Use exchange-reported order fills and actual fees, never account cash changes.

    Only entry fills for this order and closing fills since this attempt count.
    Settlement revenue is taken from the portfolio settlement record for residual
    contracts; fee_cost on each fill is counted once, not the aggregate settlement
    fee field. Uncertain records prevent any new entries.
    """
    if not p or not p.get('entry_oid') or p.get('outcome') not in ('yes','no'):
        raise PilotError('Cannot determine realized P&L: missing entry identity')
    ticker, side = p['ticker'], p['outcome']
    result = api.request('GET', '/portfolio/fills', params={'ticker':ticker,'limit':1000})
    if result.get('cursor') or not isinstance(result.get('fills'),list):
        raise PilotError('Cannot determine realized P&L: incomplete fill history')
    rows = [f for f in result['fills'] if f.get('ticker',f.get('market_ticker')) == ticker]
    ids = [f.get('fill_id') for f in rows]
    if any(not i for i in ids) or len(set(ids)) != len(ids):
        raise PilotError('Cannot determine realized P&L: invalid fill IDs')
    entry_side = 'bid' if side == 'yes' else 'ask'
    exit_side = 'ask' if side == 'yes' else 'bid'
    prior = set(p.get('closing_fill_ids_before_entry', []))
    entries = [f for f in rows if f.get('order_id') == p['entry_oid']]
    exits = [f for f in rows if f.get('book_side') == exit_side and f['fill_id'] not in prior]
    def totals(fills, expected_side):
        qty = cost = fees = Decimal(0)
        for f in fills:
            if f.get('book_side') != expected_side:
                raise PilotError('Unexpected fill direction for realized P&L')
            try:
                q = number(f['count_fp'])
                price = number(f[side+'_price_dollars'])
                fee = number(f['fee_cost'])
            except (KeyError, ValueError, ArithmeticError) as exc:
                raise PilotError('Cannot determine realized P&L: missing/invalid fill price or fee') from exc
            if q <= 0 or not 0 <= price <= 1 or fee < 0:
                raise PilotError('Cannot determine realized P&L: invalid fill values')
            qty += q; cost += q*price; fees += fee
        return qty, cost, fees
    bought, cost, buy_fee = totals(entries,entry_side)
    sold, proceeds, sell_fee = totals(exits,exit_side)
    if bought <= 0 or bought > number(p['target_qty']) or sold > bought:
        raise PilotError('Cannot determine realized P&L: unmatched fill quantity')
    # The original position count can understate entry fills if a native exit
    # occurred between polls; reconcile actual entry and exit quantities instead.
    confirmed = number(p.get('initial_filled_qty') or p.get('filled_qty') or 0)
    if bought < confirmed:
        raise PilotError('Cannot determine realized P&L: entry fills not yet complete')
    residual = bought-sold
    if residual:
        if p.get('completion_type') != 'settlement' or p.get('settlement_result') not in ('yes','no'):
            raise PilotError('Cannot determine realized P&L: residual contracts not settled')
        data = api.request('GET','/portfolio/settlements',params={'ticker':ticker,'limit':100})
        settlements = data.get('settlements')
        if data.get('cursor') or not isinstance(settlements,list):
            raise PilotError('Cannot determine realized P&L: incomplete settlement history')
        matches = [x for x in settlements if x.get('ticker') == ticker]
        if len(matches) != 1:
            raise PilotError('Cannot determine realized P&L: settlement record unavailable or ambiguous')
        record = matches[0]
        revenue = number(record['revenue']) / 100
        expected = residual if p['settlement_result'] == side else Decimal(0)
        if record.get('market_result') != p['settlement_result'] or revenue != expected:
            raise PilotError('Cannot determine realized P&L: settlement revenue mismatch')
        # Settlement fee_cost is an aggregate of fill fees, not an extra fee.
        proceeds += revenue
    net=proceeds-cost-buy_fee-sell_fee
    report_fills(p,entries,exits,net)
    p['verified_total_entry_qty']=str(bought)
    return net


def current_position_qty(api, ticker, outcome):
    """Read a nonnegative, whole-contract position without the V10 one-share cap."""
    if outcome not in ('yes', 'no'):
        raise PilotError('Unexpected outcome')
    resp = api.request('GET', '/portfolio/positions',
                       params={'ticker':ticker, 'count_filter':'position', 'limit':100})
    if resp.get('cursor') or not isinstance(resp.get('market_positions'),list):
        raise PilotError('Position query incomplete; cannot verify position')
    positions = [p for p in resp.get('market_positions', []) if p.get('ticker') == ticker]
    if len(positions) > 1:
        raise PilotError('Ambiguous position records for ticker')
    if not positions:
        return Decimal(0)
    signed = number(positions[0]['position_fp'])
    qty = signed if outcome == 'yes' else -signed
    if qty < 0:
        raise PilotError('Unexpected net position; manual review')
    return qty


def update(s, phase, **extras):
    s['phase'] = phase
    s.update(extras)
    s['updated_at'] = time.time()
    persist(s)
    log('STATE', phase, extras.get('ticker', ''), extras.get('last_error', ''))


def fail(s, msg):
    try: CONTROL.halt(NAME+' uncertain state: '+msg[:200])
    except Exception: log('LOCAL HALT WRITE FAILED; manually stop this strategy immediately')
    update(s, 'HALTED', last_error=msg)
    log('HALTED; NO FURTHER ENTRIES:', msg)
    log('CHECK KALSHI PRO for open orders/positions NOW. Do not restart blindly.')


def flat_btc(api):
    try:
        assert_no_btc_orders_or_positions(api)
        return True
    except PilotError as e:
        if any(k in str(e) for k in ('resting orders already exist', 'positions already exist')):
            return False
        raise


def new_state(api):
    if not flat_btc(api):
        raise PilotError('Existing same-series position/order; cannot initialize session')
    now = time.time()
    bal = available_cents(api)
    out = {
        'schema': 14,
        'engine_revision': ENGINE_REVISION,
        'phase': 'IDLE',
        'started_at': now,
        'deadline_at': None,  # Explicitly no session deadline; preserved for schema compatibility.
        'starting_balance_cents': bal,
        'last_known_balance_cents': bal,
        'entry_attempts': 0,
        'completed_markets': 0,
        'last_realized_net_pnl_usd': None,
        'seen_markets': [],
        'reentry_eligible': None,
        'reentry_used_markets': [],
        'position': None,
        'last_error': None,
    }
    persist(out)
    return out


def native_exit_prices(outcome, stop=NATIVE_STOP):
    """Native exchange protection in purchased outcome side."""
    from kalshi_api_helpers import yes_price, price_str
    return (price_str(yes_price(outcome, number(stop))),
            price_str(yes_price(outcome, TP)))


def submit_native_entry(api, *, ticker, outcome, expiry, client_id, quantity=1):
    from kalshi_api_helpers import book_side, yes_price, price_str
    stop_price, tp_price = native_exit_prices(outcome)
    if type(quantity) is not int or quantity < 1:
        raise PilotError('Invalid whole-contract entry quantity')
    req = {
        'ticker': ticker, 'client_order_id': client_id,
        'side': book_side(outcome, True), 'count': f'{quantity}.00',
        'price': price_str(yes_price(outcome, MAX_ENTRY)),
        'time_in_force': 'good_till_canceled',
        'self_trade_prevention_type': 'taker_at_cross',
        'post_only': False, 'cancel_order_on_pause': True,
        'reduce_only': False, 'expiration_time': expiry,
        'exit_trigger': {'stop_loss_price': stop_price,
                         'take_profit_price': tp_price,
                         'slippage': {'unit':'cents','value': EXIT_SLIPPAGE_CENTS}},
    }
    # This is a separate API operation to place an entry + Kalshi-side triggers
    # atomically. An HTTP error MUST NEVER fall back to legacy order creation.
    return api.request('POST', '/portfolio/events/orders/with_exit_trigger', payload=req)


def get_native_trigger(api, ticker, outcome, *, exclude_id=None, native_stop=None):
    from urllib.parse import quote
    res = api.request('GET', '/portfolio/positions/'+quote(ticker,safe='')+'/exit_trigger')
    possibilities = res.get('exit_triggers') or ([res['exit_trigger']] if res.get('exit_trigger') else [])
    if not isinstance(possibilities, list):
        raise PilotError('Native exit response has unexpected shape; STOP NEW ENTRIES')
    desired_sl, desired_tp = native_exit_prices(outcome, native_stop or NATIVE_STOP)
    matching = [t for t in possibilities if isinstance(t,dict) and t.get('ticker') == ticker
                and t.get('side') == outcome and t.get('id') != exclude_id]
    if len(matching) != 1:
        raise PilotError('Expected exactly one native exit trigger for '+ticker+'; got '+str(len(matching)))
    trigger = matching[0]
    status = str(trigger.get('status') or '').lower()
    # FILLED is a terminal trigger status, not evidence that ALL contracts
    # sold. Kalshi may omit order-configuration fields from terminal records.
    # We therefore verify native settings only for ACTIVE protection; FILLED
    # is routed to independent portfolio and fill-history reconciliation.
    if status not in ('active', 'filled'):
        raise PilotError('Native exit not protected; status='+repr(status))
    if not trigger.get('id'):
        raise PilotError('Native exit has no persistent ID')
    if status == 'active':
        actual_sl = number(trigger.get('stop_loss_price','-1'))
        actual_tp = number(trigger.get('take_profit_price','-1'))
        if actual_sl != number(desired_sl) or actual_tp != number(desired_tp):
            raise PilotError('Native SL/TP differ from V14 settings; STOP NEW ENTRIES')
        slip = trigger.get('slippage')
        if (not isinstance(slip, dict) or slip.get('unit') != 'cents'
                or int(slip.get('value', -1)) != EXIT_SLIPPAGE_CENTS):
            raise PilotError('Native exit slippage not confirmed: '+repr(slip))
    return trigger



def closing_fills(api, ticker, outcome):
    """Fetch exchange fills for this market/side; preserve IDs to isolate attempts."""
    result = api.request('GET', '/portfolio/fills', params={'ticker':ticker,'limit':1000})
    if result.get('cursor'):
        raise PilotError('Fill history paginated; reentry cannot be reconciled safely')
    data = result.get('fills')
    if not isinstance(data, list):
        raise PilotError('Missing exchange fills')
    side = 'ask' if outcome == 'yes' else 'bid'
    filtered = [f for f in data if (f.get('ticker', f.get('market_ticker')) == ticker and
                                  f.get('book_side') == side)]
    if any(not f.get('fill_id') for f in filtered):
        raise PilotError('Closing fills missing immutable fill IDs')
    if len({f['fill_id'] for f in filtered}) != len(filtered):
        raise PilotError('Duplicate exchange fill IDs in response')
    return filtered


def new_closing_fills(api, p):
    prior = set(p.get('closing_fill_ids_before_entry', []))
    return [f for f in closing_fills(api, p['ticker'], p['outcome']) if f['fill_id'] not in prior]


def closing_fill_summary(fills, outcome):
    """Quote-weighted outcome-side exit price, not the complementary YES price."""
    price_key = 'yes_price_dollars' if outcome == 'yes' else 'no_price_dollars'
    qty = Decimal(0)
    total = Decimal(0)
    worst = Decimal('1')
    for f in fills:
        q = number(f['count_fp'])
        price = number(f[price_key])
        if q <= 0 or not 0 <= price <= 1:
            raise PilotError('Invalid closing fill quantity/price from Kalshi')
        qty += q
        total += price * q
        worst = min(worst,price)
    return qty, (total / qty if qty else None), (worst if qty else None)


def trim_market_history(s):
    # Keep active/recent tickers for same-market duplicate prevention while
    # bounding JSON state growth in an indefinite session.
    for field in ('seen_markets', 'reentry_used_markets'):
        items = s.get(field)
        if isinstance(items, list) and len(items) > MAX_MARKET_HISTORY:
            s[field] = items[-MAX_MARKET_HISTORY:]


def entry_expiry(close_ts,now):
    # Retain the original 30-second entry lifetime, but never beyond T-180.
    return int(min(now+ENTRY_SECONDS,close_ts-MIN_SECONDS_LEFT))


def make_entry(s, api, ticker, outcome, close_ts, markets):
    if s['phase']!='IDLE' or STOP_FILE.exists(): return
    if ticker in s.get('seen_markets',[]): return
    with CONTROL.lock() as l:
        # Fresh signal while serialized with this strategy's completed loss or entry.
        from shared import permission
        if not permission(l.read(),NAME) or STOP_FILE.exists(): return
        if not flat_btc(api): raise PilotError('Unexpected same-series exposure')
        snap=markets.snapshot(ticker)
        if not eligible(snap,time.time()) or signal_side(snap)!=outcome: return
        close_ts=snap.close_ts
        prior=[f['fill_id'] for f in closing_fills(api,ticker,outcome)]
        cash=Decimal(available_cents(api))/100
        # Recheck after potentially slow balance/fill reads, before reserving.
        if close_ts-time.time()<=MIN_SECONDS_LEFT: return
        cid=str(uuid.uuid4())
        qty=l.reserve(NAME,cid,ticker,cash,MAX_ENTRY,FEE_RESERVE)
        if not qty:
            log('ENTRY SKIPPED:',ticker,'local_halt',l.read().get('halt'))
            return
        expiry=entry_expiry(close_ts,time.time())
        if expiry<=time.time()+1 or STOP_FILE.exists():
            state=l.read(); del state['active'][NAME]; l.write(state); return
        p={'ticker':ticker,'outcome':outcome,'close_ts':close_ts,'entry_cid':cid,'entry_oid':None,
           'target_qty':qty,'filled_qty':None,'initial_filled_qty':None,'native_trigger_id':None,
           'stop_breach_at':None,'last_emergency_order_id':None,'native_stop_price':str(NATIVE_STOP),
           'closing_fill_ids_before_entry':prior,'prior_trigger_id':None,'wait_until':expiry,'entry_submitted_at':time.time()}
        s['entry_attempts']+=1; s['seen_markets'].append(ticker); trim_market_history(s)
        update(s,'ENTRY_SENDING',position=p)
        log('V19 ENTRY INTENT',NAME,ticker,outcome,'qty',qty,'limit',MAX_ENTRY,'stop',STOP,'TP',TP,'expiry',expiry)
        # Intent committed before exchange write. A failure leaves the intent blocking this bot.
        l.read()
        emit('entry_depth',p,observed_bid=str(getattr(snap,outcome).bid),observed_ask=str(getattr(snap,outcome).ask))
        # Last possible local guard before the exchange write. The exchange-side
        # expiration independently limits resting entry lifetime to the cutoff.
        if time.time()+1>=expiry or close_ts-time.time()<=MIN_SECONDS_LEFT or STOP_FILE.exists():
            cs=l.read(); cs['active'].pop(NAME); l.write(cs)
            update(s,'IDLE',position=None)
            log('V19 ENTRY ABANDONED BEFORE SUBMISSION',ticker); return
        log('V19 ENTRY REQUEST',NAME,ticker,outcome,'qty',qty,'limit',MAX_ENTRY,'stop',STOP,'TP',TP)
        result=submit_native_entry(api,ticker=ticker,outcome=outcome,expiry=expiry,client_id=cid,quantity=qty)
        oid=result.get('order_id') or (result.get('order') or {}).get('order_id')
        if not oid: raise PilotError('Entry order ID missing; inspect account')
        p['entry_oid']=oid; update(s,'ENTRY_RESTING'); l.accept(NAME,cid)


def order_read_retry(api, oid, *, attempts=6):
    """Order reads can briefly return 404 after a matching-engine write."""
    for i in range(attempts):
        try:
            order=api.order(oid)
            if order.get('order_id') != oid or not order.get('status'):
                raise PilotError('Order identity/status not confirmed '+oid)
            return order
        except PilotError as e:
            if 'HTTP 404' not in str(e) or i==attempts-1: raise
            log('ORDER READ 404; retrying reconciliation',oid,i+1)
            time.sleep(.5)


def cancel_known(api, oid, ticker):
    # Do not cancel an already terminal order. A 404 is not proof of cancellation.
    last_error=None
    for i in range(8):
        order=order_read_retry(api,oid)
        if order.get('ticker')!=ticker: raise PilotError('Order ticker mismatch '+oid)
        if order['status'] in ('canceled','executed'):
            log('ENTRY ORDER TERMINAL VERIFIED',oid,order['status']); return order
        if order['status']!='resting': raise PilotError('Unknown entry status '+str(order['status']))
        try:
            api.cancel(oid,ticker)
        except PilotError as e:
            last_error=e
            if 'HTTP 404' not in str(e): raise
            log('CANCEL 404; reconciling exact entry order',oid)
        time.sleep(.5)
    order=order_read_retry(api,oid)
    if order.get('ticker')==ticker and order['status'] in ('canceled','executed'): return order
    raise PilotError('Could not confirm cancellation of '+oid+'; '+str(last_error or 'still resting'))


def verified_entry_fills(api,p,order):
    oid,ticker=p['entry_oid'],p['ticker']
    if order.get('order_id')!=oid or order.get('ticker')!=ticker or order.get('client_order_id')!=p['entry_cid']:
        raise PilotError('Entry order identity mismatch')
    if order.get('status') not in ('canceled','executed'): raise PilotError('Entry not terminal')
    reported=number(order['fill_count_fp'])
    target=number(p['target_qty'])
    if not reported.is_finite() or not 0<=reported<=target: raise PilotError('Invalid entry fill count')
    if order['status']=='executed' and reported!=target: raise PilotError('Executed entry quantity mismatch')
    for i in range(6):
        data=api.request('GET','/portfolio/fills',params={'ticker':ticker,'order_id':oid,'limit':1000})
        if data.get('cursor') or not isinstance(data.get('fills'),list): raise PilotError('Incomplete entry fills')
        rows=[f for f in data['fills'] if f.get('order_id')==oid]
        ids=[f.get('fill_id') for f in rows]
        if any(not k for k in ids) or len(set(ids))!=len(ids): raise PilotError('Invalid entry fill identities')
        quantities=[number(f['count_fp']) for f in rows]
        if any(not q.is_finite() or q<=0 for q in quantities): raise PilotError('Invalid entry fills')
        actual=sum(quantities,Decimal(0))
        if actual==reported:
            report_fills(p,rows,[])
            return actual
        if i<5: time.sleep(.5)
    raise PilotError('Order and fill history disagree; manual reconciliation required')


def after_entry(s, api):
    p=s['position']; ticker,outcome=p['ticker'],p['outcome']; target=Decimal(p['target_qty'])
    qty=current_position_qty(api,ticker,outcome)
    if qty>target: raise PilotError('Position exceeds submitted quantity')
    oid=p.get('entry_oid')
    if not oid: raise PilotError('Unknown entry order ID. Manual reconciliation needed')
    cutoff=time.time()>=p['close_ts']-MIN_SECONDS_LEFT
    if cutoff or STOP_FILE.exists() or CONTROL.drain():
        if cutoff: log('V19 ENTRY CUTOFF; RECONCILING REMAINDER',ticker)
        p['wait_until']=0; persist(s)
        cancel_known(api,oid,ticker)
        qty=current_position_qty(api,ticker,outcome)
    if qty==0:
        order=order_read_retry(api,oid)
        if order['status'] not in ('executed','canceled'):
            if time.time()<min(p['close_ts']-MIN_SECONDS_LEFT,p.get('wait_until',0)): return
            order=cancel_known(api,oid,ticker)
        actual=verified_entry_fills(api,p,order)
        qty=current_position_qty(api,ticker,outcome)
        if qty==0:
            if actual>0:
                p['initial_filled_qty']=str(actual)
                if certify_flat_or_halt(s,api): finish_trade(s,api)
                else: update(s,'SETTLEMENT_PENDING' if time.time()>=p['close_ts'] else 'EXIT_RECONCILING')
                return
            if not flat_btc(api): raise PilotError('Zero entry fills but series not flat')
            log('ENTRY UNFILLED VERIFIED. No real position opened.')
            emit('entry_unfilled',p,filled_qty='0',terminal_observed_at=time.time(),elapsed_seconds=time.time()-p['entry_submitted_at'] if p.get('entry_submitted_at') else None)
            CONTROL.release(NAME,p['entry_cid']); update(s,'IDLE',position=None); return
    if qty>target: raise PilotError('Position exceeds submitted quantity after cancellation')
    if qty < target:
        # Critical when orders can fill in pieces: do not leave the unfilled
        # remainder buying more shares after some native exits have occurred.
        log('PARTIAL ENTRY FILL', qty, 'of', target, '— canceling unfilled remainder')
        emit('partial_entry_observed',p,position_qty=str(qty))
        cancel_known(api, oid, ticker)
        # A cancel acknowledgment is not proof that position state is current.
        # Allow portfolio reporting to settle before setting the final quantity.
        for _ in range(3):
            time.sleep(.4)
            latest = current_position_qty(api, ticker, outcome)
            if latest >= qty:
                qty = latest
        if qty > target:
            raise PilotError('Quantity above intended entry after cancellation')
    if qty == 0:
        if certify_flat_or_halt(s,api): finish_trade(s,api)
        return
    # A native trigger must be confirmed for the filled position. Fail closed
    # rather than silently placing an unprotected software exit.
    trigger = get_native_trigger(api, ticker, outcome, exclude_id=p.get('prior_trigger_id'), native_stop=p.get('native_stop_price'))
    p['filled_qty'] = str(qty)
    p['initial_filled_qty'] = str(qty)
    p['native_trigger_id'] = trigger['id']
    log('REAL ENTRY FILL VERIFIED', ticker, outcome, 'contracts', qty,
        'original target', target)
    if str(trigger['status']).lower() == 'filled':
        p['native_terminal_at'] = time.time()
        update(s, 'EXIT_RECONCILING')
        log('NATIVE EXIT FILLED WHILE POSITION STILL REPORTED', ticker,
            'remaining', qty, 'reconciling before any new entry')
    else:
        update(s, 'NATIVE_PROTECTED')
        log('KALSHI NATIVE TP/SL VERIFIED', ticker, 'contracts', qty,
            'native_stop', p.get('native_stop_price',NATIVE_STOP), 'target', TP, 'id', trigger['id'])


def verify_native_protection(s, api):
    """Check a server-held TP/SL trigger; never synthesize a software exit."""
    p = s['position']
    trigger = get_native_trigger(api, p['ticker'], p['outcome'], exclude_id=p.get('prior_trigger_id'), native_stop=p.get('native_stop_price'))
    p['native_trigger_id'] = trigger['id']
    if str(trigger['status']).lower() == 'filled':
        p.setdefault('native_terminal_at', time.time())
        update(s, 'EXIT_RECONCILING')
        log('NATIVE EXIT TRIGGER REPORTED FILLED', p['ticker'],
            'checking remaining contracts and exchange fill records')
        return
    if s['phase'] != 'NATIVE_PROTECTED':
        update(s, 'NATIVE_PROTECTED')
        log('KALSHI NATIVE TP/SL VERIFIED', p['ticker'],
            'native_stop', p.get('native_stop_price',NATIVE_STOP), 'target', TP, 'id',trigger['id'])




def finish_trade(s, api):
    p=s.get('position')
    if not flat_btc(api):
        update(s,'SETTLEMENT_PENDING'); return
    net=realized_net_pnl(api,p)
    # Record verified net and strategy equity before allowing local IDLE. Retry is idempotent.
    try:
        cash=Decimal(available_cents(api))/100 if net>0 else None
        CONTROL.finish(NAME,p['entry_cid'],p['ticker'],net,cash=cash,filled_qty=p['verified_total_entry_qty'])
    except Exception:
        log('LOCAL RESULT STORE UNAVAILABLE; holding completed position in reconciliation; no new entries')
        update(s,'SETTLEMENT_PENDING'); return
    updated=dict(s,phase='IDLE',position=None,completed_markets=s['completed_markets']+1,
                 last_realized_net_pnl_usd=str(net),last_completed_ticker=p['ticker'],updated_at=time.time())
    persist(updated); s.update(updated)
    cs=CONTROL.status()
    log('V19 RESULT',NAME,p['ticker'],'net',net,'loss_streak',cs['loss_streak'],'cycle_base',cs['cycle_base'],'next_qty',target_qty(cs),'v19_count',cs['v19_count'],'v19_net',cs['v19_net'],'local_halt',cs['halt'])


def exit_fill_count(api, p):
    """Count *this attempt's* closing fills, never older same-market exits."""
    qty, avg, worst = closing_fill_summary(new_closing_fills(api, p),p['outcome'])
    p['last_known_exit_avg'] = str(avg) if avg is not None else None
    p['last_known_exit_worst'] = str(worst) if worst is not None else None
    return qty


def certify_flat_or_halt(s, api):
    """Do not count a market as a successful exit just because it settled flat."""
    p = s.get('position')
    if not p:
        raise PilotError('Cannot certify missing position metadata')
    # Exchange read-after-write data can lag slightly; do not invent an exit.
    for attempt in range(3):
        exits = exit_fill_count(api,p)
        if exits >= Decimal(p.get('initial_filled_qty') or p.get('filled_qty') or p['target_qty']):
            p['completion_type'] = 'verified_sell_fills'
            log('EXCHANGE EXIT FILLS VERIFIED',p['ticker'],'closed_contracts',exits,
                'avg_outcome_exit_price',p.get('last_known_exit_avg'),
                'worst_outcome_exit_price',p.get('last_known_exit_worst'))
            return True
        if attempt < 2: time.sleep(.6)
    if time.time() >= p['close_ts']:
        # An expired BTC15M position can disappear through settlement without
        # any opposing-side sell fill. This is a legitimate, distinct outcome.
        # Only accept it when the exchange reports a final YES/NO result.
        # finish_trade() will independently require the portfolio flat.
        from urllib.parse import quote
        result = api.request('GET', '/markets/' + quote(p['ticker'], safe='')).get('market', {})
        status = str(result.get('status') or '').lower()
        outcome = str(result.get('result') or '').lower()
        if outcome in ('yes', 'no'):
            p['completion_type'] = 'settlement'
            p['settlement_result'] = outcome
            log('EXCHANGE SETTLEMENT VERIFIED', p['ticker'], 'result', outcome,
                'sold_contracts', exits, 'NOTE: settlement is not a sell fill')
            return True
        log('WAITING FOR FINAL SETTLEMENT', p['ticker'],
            'market_status', status, 'result', outcome, 'sold_contracts', exits)
    else:
        log('EXIT FILL RECORDS PENDING',p['ticker'],'verified_exit_contracts',exits)
    return False


def bounded_reduce_only_exit(s, api, qty, *, floor, reason):
    """Submit at most the current position, with durable intent and hard limit."""
    from kalshi_api_helpers import book_side, yes_price, price_str
    p=s['position']
    floor = number(floor)
    if not Decimal('0.001') <= floor <= Decimal('0.99'):
        raise PilotError('Invalid bounded exit floor')
    if reason not in ('confirmed_soft_stop','emergency_stop'):
        raise PilotError('Invalid exit reason')
    cid = str(uuid.uuid4())
    p['last_emergency_client_id']=cid
    p['exit_write_pending']=True
    # Make order intent durable *before* network write; unknown write outcome
    # must fail closed rather than risk duplicate sell orders.
    p['exit_reason']=reason
    persist(s)
    req={'ticker':p['ticker'],'client_order_id':cid,
         'side':book_side(p['outcome'], False), 'count':f'{qty:.2f}',
         'price':price_str(yes_price(p['outcome'], floor)),
         'time_in_force':'immediate_or_cancel',
         'self_trade_prevention_type':'taker_at_cross',
         'post_only':False,'cancel_order_on_pause':True,'reduce_only':True}
    log('BOUNDED EXIT IOC SUBMIT',p['ticker'],'reason',reason,'qty',qty,
        'minimum_outcome_price',floor,'client_id',cid)
    answer=api.request('POST','/portfolio/events/orders',payload=req)
    oid=answer.get('order_id') or (answer.get('order') or {}).get('order_id')
    if not oid:
        raise PilotError('Exit write lacked order ID; manual reconciliation required')
    p['last_emergency_order_id']=oid
    p['exit_write_pending']=False
    persist(s)
    log('BOUNDED EXIT IOC ACCEPTED',p['ticker'],'order_id',oid,'not a confirmed fill')


def btc_emergency_floor(snap, outcome):
    """Lowest advertised valid outcome price supported by our IOC API path.

    A marketable limit is not a fill guarantee. The native bracket stays intact.
    Do not guess a tick when the exchange has not supplied its grid.
    """
    from kalshi_bot import valid_price_tick
    from kalshi_api_helpers import yes_price
    for n in range(1, 991):
        floor = Decimal(n) / Decimal(1000)
        if valid_price_tick(yes_price(outcome, floor), snap.price_ranges):
            return floor
    return None


def emergency_reduce_only_exit(s, api, qty, *, floor=None):
    floor = EXIT_FLOOR if floor is None else floor
    return bounded_reduce_only_exit(s,api,qty,floor=floor,reason='emergency_stop')


def _prior_exit_order_is_terminal(p, api):
    oid = p.get('last_emergency_order_id')
    if not oid:
        return True
    status = api.order(oid).get('status')
    if status not in ('executed','canceled'):
        log('WAITING EXIT ORDER TERMINAL STATE',p['ticker'],oid,status)
        return False
    return True


def guard_native_stop(s, api, markets, qty, *, force=False, snap=None):
    """Emergency-only fallback after the active trade's native stop is breached."""
    p=s['position']
    now=time.time()
    if now >= p['close_ts']: return
    snap=snap if snap is not None else markets.snapshot(p['ticker'])
    bid=getattr(snap,p['outcome']).bid
    native=number(p.get('native_stop_price',NATIVE_STOP))
    floor=EXIT_FLOOR
    if NAME=='BTC':
        # Latch on the first observed breach (or a terminal native trigger
        # with residual exposure). Allow native execution its grace period,
        # but never clear this persisted latch on a subsequent price recovery.
        if (force or (bid is not None and bid <= native)) and not p.get('stop_breach_at'):
            p['stop_breach_at']=now
            persist(s)
            log('BTC EMERGENCY STOP LATCHED',p['ticker'],'bid',bid,
                'remaining',qty,'native_stop',native,'grace_seconds',NATIVE_GRACE_SECONDS)
        if not p.get('stop_breach_at') or now-p['stop_breach_at'] < NATIVE_GRACE_SECONDS:
            return
        if bid is None:
            log('BTC EMERGENCY NO EXECUTABLE BID',p['ticker'],'remaining',qty)
            return
        floor = btc_emergency_floor(snap,p['outcome'])
        if floor is None or bid < floor:
            log('BTC EMERGENCY NO SUPPORTED EXECUTABLE TICK',p['ticker'],'bid',bid,'floor',floor,'remaining',qty)
            return
        if not _prior_exit_order_is_terminal(p,api):
            return
        # Refresh the position after the quote and prior-order checks. A native
        # order may have filled meanwhile. Never submit more than the residual.
        remaining=current_position_qty(api,p['ticker'],p['outcome'])
        if remaining > qty:
            raise PilotError('Emergency residual position increased; inspect exchange')
        if remaining <= 0 or time.time() >= p['close_ts']:
            return
        emergency_reduce_only_exit(s,api,remaining,floor=floor)
        return
    if NAME=='ETH':
        opposite='no' if p['outcome']=='yes' else 'yes'
        favorite_bid=getattr(snap,opposite).bid
        if favorite_bid is not None and favorite_bid>=Decimal('.995'):
            p['eth_stop_latched']=True; persist(s)
        force=force or p.get('eth_stop_latched',False)
    if bid is None:
        log('BACKUP STOP BID UNAVAILABLE',p['ticker'],'position_remains',qty)
        return
    breached = force or (NAME=='BTC' and bid <= native)
    if breached and not p.get('stop_breach_at'):
        p['stop_breach_at']=now
        persist(s)
        log('NATIVE TRIGGER TERMINAL WITH REMAINDER' if force else 'EMERGENCY STOP BREACH',
            p['ticker'],'bid',bid,'held_contracts',qty,
            'native_stop',native,'grace_seconds',NATIVE_GRACE_SECONDS)
    # Quote-only emergency crossings can be one-tick wicks. If the native
    # bracket is still active and the bid recovers, do not fire a stale IOC.
    if not breached and p.get('stop_breach_at'):
        p['stop_breach_at']=None
        persist(s)
        log('EMERGENCY QUOTE BREACH CLEARED',p['ticker'],'bid',bid)
        return
    if not p.get('stop_breach_at') or now-p['stop_breach_at'] < NATIVE_GRACE_SECONDS:
        return
    if bid < floor:
        if now-p.get('last_gap_warning_at',0)>10:
            log('EMERGENCY FILL BLOCKED BY PRICE FLOOR',p['ticker'],'best_bid',bid,
                'lowest_allowed',floor,'remaining',qty)
            p['last_gap_warning_at']=now
            persist(s)
        return
    if not _prior_exit_order_is_terminal(p,api):
        return
    emergency_reduce_only_exit(s,api,qty)


def monitor_native_exit(s, api, markets=None, feed=None, cfg=None):
    p=s['position']
    qty=current_position_qty(api,p['ticker'],p['outcome'])
    if qty == 0:
        if certify_flat_or_halt(s,api):
            log('NATIVE EXIT/SETTLEMENT VERIFIED FLAT',p['ticker'])
            finish_trade(s,api)
        return
    max_filled=Decimal(p.get('filled_qty') or p['target_qty'])
    if qty > max_filled:
        raise PilotError('Position larger than confirmed fill; verify Kalshi native orders')
    if time.time() >= p['close_ts']:
        update(s,'SETTLEMENT_PENDING')
        return
    if qty < max_filled:
        log('PARTIAL EXIT',p['ticker'],'remaining',qty,'previous observed',max_filled)
        emit('partial_exit_observed',p,remaining=str(qty),previous=str(max_filled))
        p['filled_qty']=str(qty)
        persist(s)
    # First check whether native exit already fired, to avoid racing it with IOC.
    verify_native_protection(s,api)
    if s['phase'] != 'NATIVE_PROTECTED':
        return
    if markets is not None:
        snap=markets.snapshot(p['ticker'])
        guard_native_stop(s,api,markets,qty,snap=snap)
        near_exit(p,getattr(snap,p['outcome']).bid)

def reconcile_terminal_exit(s, api, markets):
    """A FILLED exit trigger is not proof that ALL contracts were sold.

    Give the exchange a short reporting grace, then use a bounded reduce-only
    IOC for any residual open position if there is an acceptable bid. Never
    open new trades until flat and exit fills or settlement are verified.
    """
    p = s['position']
    qty = current_position_qty(api, p['ticker'], p['outcome'])
    if qty == 0:
        if certify_flat_or_halt(s, api):
            log('NATIVE EXIT RECONCILED', p['ticker'], p.get('completion_type'))
            finish_trade(s, api)
        return
    if qty > Decimal(p.get('initial_filled_qty') or p['target_qty']):
        raise PilotError('Residual position exceeds confirmed entry: review manually')
    now = time.time()
    if now >= p['close_ts']:
        update(s, 'SETTLEMENT_PENDING')
        return
    # If the exchange has reactivated protection, do not force a liquidation.
    native = get_native_trigger(api, p['ticker'], p['outcome'], exclude_id=p.get('prior_trigger_id'), native_stop=p.get('native_stop_price'))
    if str(native['status']).lower() == 'active':
        log('NATIVE PROTECTION REACTIVATED', p['ticker'], 'qty', qty)
        update(s, 'NATIVE_PROTECTED')
        return
    p.setdefault('native_terminal_at', now)
    if now - p['native_terminal_at'] < NATIVE_GRACE_SECONDS:
        log('NATIVE FILL RECONCILIATION GRACE', p['ticker'], 'remaining', qty)
        persist(s)
        return
    # A FILLED trigger with live residual contracts no longer supplies active
    # protection; try a bounded exit, never an unlimited sell.
    guard_native_stop(s, api, markets, qty, force=True)


def recover(s, api, markets):
    phase = s['phase']
    p = s.get('position')
    if phase in ('HALTED', 'FINISHED'):
        log('PREVIOUS SESSION', phase, '— no auto-rearm')
        return
    if s.get('engine_revision') != ENGINE_REVISION:
        raise PilotError('Foreign state version; manual review required')
    if phase == 'IDLE':
        if p is not None or not flat_btc(api):
            raise PilotError('Account not flat while state IDLE; manual review required')
        return
    if not p or not p.get('ticker') or not p.get('outcome'):
        raise PilotError('Missing position metadata on restart; manual review required')
    if p.get('exit_write_pending'):
        raise PilotError('Uncertain prior reduce-only write; inspect exchange, no automatic repeat')
    if phase in ('ENTRY_RESTING', 'ENTRY_FILLED', 'NATIVE_PROTECTED', 'EXIT_RECONCILING'):
        q = current_position_qty(api, p['ticker'], p['outcome'])
        if q > Decimal(p['target_qty']):
            raise PilotError('Unexpected position quantity on restart')
        if q > 0:
            trigger = get_native_trigger(api, p['ticker'], p['outcome'], exclude_id=p.get('prior_trigger_id'), native_stop=p.get('native_stop_price'))
            if phase != 'ENTRY_RESTING':
                p['filled_qty'] = str(q)
                if str(trigger['status']).lower() == 'filled':
                    p.setdefault('native_terminal_at', time.time())
                    update(s, 'EXIT_RECONCILING')
                else:
                    update(s, 'NATIVE_PROTECTED')
                return
            # A resting entry may have a partially filled position and still
            # have a remaining entry order. Let after_entry cancel remainder.
            return
        if phase == 'ENTRY_RESTING':
            after_entry(s, api)
        else:
            if certify_flat_or_halt(s, api):
                finish_trade(s, api)
        return
    if phase == 'SETTLEMENT_PENDING':
        if flat_btc(api) and certify_flat_or_halt(s,api):
            finish_trade(s, api)
        return
    raise PilotError('RESTART IN UNCERTAIN PHASE '+phase+'; check Kalshi Pro')


def eligible(snap,now):
    from kalshi_bot import valid_price_tick
    from kalshi_api_helpers import yes_price
    side=signal_side(snap)
    return bool(side and snap.status in ('open','active') and MIN_SECONDS_LEFT<snap.close_ts-now<=900
                and all(valid_price_tick(yes_price(side,x),snap.price_ranges) for x in (MAX_ENTRY,STOP,TP))
                and (btc_emergency_floor(snap,side) is not None if NAME=='BTC'
                     else valid_price_tick(yes_price(side,EXIT_FLOOR),snap.price_ranges)))


def recover_cancel_404(s,api):
    """Recover only a verified zero-fill, expired cancellation halt; stay disarmed."""
    from urllib.parse import quote
    import shutil,sqlite3
    p=s.get('position') or {}; oid=p.get('entry_oid'); ticker=p.get('ticker','')
    if not oid or not ticker.startswith(SERIES+'-'): return False
    expected='DELETE /portfolio/events/orders/'+oid+' HTTP 404'
    if s.get('phase')!='HALTED' or not str(s.get('last_error','')).startswith(expected): return False
    if p.get('exit_write_pending') or p.get('native_trigger_id') or p.get('filled_qty') or p.get('initial_filled_qty'): return False
    if time.time()<p['close_ts']: return False
    market=api.request('GET','/markets/'+quote(ticker,safe='')).get('market',{})
    if market.get('ticker')!=ticker or market.get('status') not in ('finalized','settled') or market.get('result') not in ('yes','no'): return False
    order=order_read_retry(api,oid)
    if order['status']!='canceled' or verified_entry_fills(api,p,order)!=0: return False
    if not flat_btc(api): return False
    with CONTROL.lock() as l:
        cs=l.read(); a=cs['active'].get(NAME)
        if cs['armed'] or not str(cs.get('halt','')).startswith(NAME+' uncertain state: '+expected): return False
        if not a or a.get('cid')!=p.get('entry_cid') or a.get('ticker')!=ticker: return False
        if l.c.execute('SELECT COUNT(*) FROM results WHERE cid=?',(p['entry_cid'],)).fetchone()[0]: return False
        if l.c.execute('SELECT COUNT(*) FROM results').fetchone()[0]!=cs['completed'][NAME] or cs['completed'][NAME]!=s['completed_markets']: return False
        if not flat_btc(api): return False
        suffix='.pre_cancel_recovery_'+str(time.time_ns())
        shutil.copy2(STATE_FILE,str(STATE_FILE)+suffix)
        with sqlite3.connect(str(CONTROL.path)+suffix) as dest: l.c.backup(dest)
        # Clear only the verified unfilled reservation; never reset sizing or history.
        cs['active'].pop(NAME); cs['halt']=None; cs['armed']=False
        update(s,'IDLE',position=None,last_error=None)
        l.write(cs)
        log('V15.1 CANCEL HALT RECOVERED ZERO FILLS; REMAINS DISARMED',ticker,'target_qty',target_qty(cs))
        return True


def service():
    global CONTROL
    check_preflight(); CONTROL=Control()
    with LOCK_FILE.open('a+') as lockfile:
        fcntl.flock(lockfile,fcntl.LOCK_EX|fcntl.LOCK_NB)
        api=API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
        s=read_state()
        from preflight import verify_series_flat
        def verify_migration():
            verify_series_flat(api)
            validate_fee_metadata(api.request('GET','/series/'+SERIES).get('series',{}))
            return True
        CONTROL.migrate(s,lambda: Decimal(available_cents(api))/100,verify_migration)
        CONTROL.status()  # Missing or corrupt persistent control fails closed.
        if s is None: raise PilotError('Existing engine state required for V15 transition')
        if s['phase'] in ('HALTED','FINISHED'):
            try: recovered=recover_cancel_404(s,api)
            except Exception as e:
                log('V15.1 RECOVERY BLOCKED',str(e)); recovered=False
            if not recovered:
                while True:
                    log('V15.1 HALTED; manual reconciliation required; no new entries',s.get('last_error')); time.sleep(30)
        log('V15.1 ORDER CANCELLATION RECONCILIATION ENABLED')
        markets=V14Markets()
        start_observer()
        try:
            # Never silently adopt or erase a local reservation on restart.
            try:
                cs=CONTROL.status(); reservation=cs['active'].get(NAME)
                if s['phase']=='IDLE' and reservation: raise PilotError('Local reservation without local position; inspect exchange')
                if s['phase'] in ACTIVE and s.get('position') and reservation:
                    p=s['position']
                    if reservation['cid']!=p['entry_cid']: raise PilotError('Control/engine intent mismatch')
                    if reservation['status']=='intent' and p.get('entry_oid'):
                        with CONTROL.lock() as l: l.accept(NAME,p['entry_cid'])
            except PilotError: raise
            except Exception: log('LOCAL CONTROL UNAVAILABLE at startup; existing exits only')
            recover(s,api,markets)
            cs=CONTROL.status(); log('V19 START',NAME,'series',SERIES,'trigger',TRIGGER,'limit',MAX_ENTRY,'stop',STOP,'native_TP',TP,'entry_cutoff_seconds',MIN_SECONDS_LEFT,'divisor',62,'loss_limit',6,'cycle_base',cs['cycle_base'],'loss_streak',cs['loss_streak'],'next_qty',target_qty(cs),'v19_count',cs['v19_count'],'historical_results',cs['historical_count'])
            if NAME=='BTC': log('BTC EMERGENCY V14.2','persistent breach latch','native grace',NATIVE_GRACE_SECONDS,'marketable reduce-only IOC at minimum supported valid tick')
            heartbeat=0; failures=0; skip_scan_until=0
            while s['phase'] not in ('HALTED','FINISHED'):
                now=time.time()
                try:
                    phase=s['phase']
                    if phase=='ENTRY_RESTING': after_entry(s,api)
                    elif phase=='ENTRY_FILLED': verify_native_protection(s,api)
                    elif phase=='NATIVE_PROTECTED': monitor_native_exit(s,api,markets)
                    elif phase=='EXIT_RECONCILING': reconcile_terminal_exit(s,api,markets)
                    elif phase=='SETTLEMENT_PENDING':
                        if flat_btc(api) and certify_flat_or_halt(s,api): finish_trade(s,api)
                    elif phase=='IDLE':
                        if STOP_FILE.exists():
                            CONTROL.halt(NAME+' operator stop file'); update(s,'FINISHED'); break
                        if CONTROL.allowed(NAME) and now>=skip_scan_until:
                            m=markets.active_market(now)
                            if m:
                                from kalshi_bot import parse_time
                                closes=parse_time(m['close_time'])
                                if closes-time.time()<=MIN_SECONDS_LEFT:
                                    skip_scan_until=closes
                                    log('V19 ENTRY SCAN PAUSED UNTIL NEXT MARKET',m['ticker'])
                                elif m['ticker'] not in s.get('seen_markets',[]):
                                    snap=markets.snapshot(m['ticker'])
                                    if eligible(snap,time.time()): make_entry(s,api,m['ticker'],signal_side(snap),snap.close_ts,markets)
                    else: raise PilotError('Uncertain phase '+phase)
                    failures=0
                except Exception as e:
                    native_read_error = s['phase'] in ('NATIVE_PROTECTED','EXIT_RECONCILING','SETTLEMENT_PENDING') and ('GET ' in str(e) or isinstance(e, __import__('requests').RequestException))
                    if native_read_error and failures < 3:
                        failures+=1; log('EXIT READ ERROR; native protection retained, retrying',type(e).__name__); time.sleep(2*failures); continue
                    if s['phase']=='IDLE' and not isinstance(e,PilotError):
                        failures+=1; log('ENTRY SCAN ERROR; no new order',type(e).__name__); time.sleep(min(10,failures*2)); continue
                    # Unknown exchange write or inconsistent state: local halt; native protection remains.
                    raise
                if time.monotonic()-heartbeat>=30:
                    try:
                        cs=CONTROL.status(); log('V19 HEARTBEAT',NAME,'phase',s['phase'],'next_qty',target_qty(cs),'local_armed',cs['armed'],'local_halt',cs['halt'],'cycle_base',cs['cycle_base'],'loss_streak',cs['loss_streak'],'v19_count',cs['v19_count'],'v19_net',cs['v19_net'])
                    except Exception: log('V14 HEARTBEAT',NAME,'phase',s['phase'],'LOCAL CONTROL UNAVAILABLE — NO NEW ENTRIES')
                    heartbeat=time.monotonic()
                time.sleep(CHECK_INTERVAL)
        except Exception as e: fail(s,str(e))


def main():
    if os.environ.get('V14_ARM')!=ARM_VALUE:
        while True:
            log('V19 DISARMED',NAME,'no exchange requests or orders'); time.sleep(30)
    try: service()
    except Exception as e:
        log('V19 NOT STARTED',str(e)); sys.exit(1)

if __name__=='__main__': main()
