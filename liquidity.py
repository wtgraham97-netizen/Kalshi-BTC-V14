"""Best-effort, read-only BTC liquidity observation. No order methods or credentials.
Depth events and fill events are queued, never awaited by the execution loop.
A delayed snapshot is explicitly timestamped, not represented as the decision book.
"""
from decimal import Decimal as D
from queue import Queue, Empty, Full
from threading import Thread
from logging.handlers import RotatingFileHandler
import logging, json, time
from pathlib import Path
from urllib.parse import quote
from datetime import datetime
import requests

SIZES=(100,500,1000,5000)
URL='https://external-api.kalshi.com/trade-api/v2'

def ladder(book, side, buying):
    if side not in ('yes','no'): raise ValueError('Invalid side')
    raw=book['orderbook_fp']
    key=('no' if side=='yes' else 'yes') if buying else side
    levels=[]
    for p,q in raw[key+'_dollars'] or []:
        p,q=D(str(p)),D(str(q))
        if not p.is_finite() or not q.is_finite() or not 0<p<1 or q<=0: raise ValueError('Invalid level')
        levels.append((1-p if buying else p,q))
    return sorted(levels,key=lambda pair:pair[0],reverse=not buying)

def sweep(levels,size,limit,buying):
    target=D(size); filled=cost=D(0); worst=None
    for p,q in levels:
        if limit is not None and ((buying and p>limit) or (not buying and p<limit)): break
        take=min(q,target-filled)
        if take<=0: break
        cost+=p*take; filled+=take; worst=p
    return {'requested':size,'filled':str(filled),'fill_pct':str(filled/target*100),
            'vwap':str(cost/filled) if filled else None,'worst_price':str(worst) if worst is not None else None}

def analyze(book,side):
    asks=ladder(book,side,True); bids=ladder(book,side,False)
    def scenario(levels,limit,buy):
        good=[(p,q) for p,q in levels if limit is None or (p<=limit if buy else p>=limit)]
        return {'available':str(sum((q for p,q in good),D(0))),
                'simulated':[sweep(levels,n,limit,buy) for n in SIZES]}
    return {'best_ask':str(asks[0][0]) if asks else None,'best_bid':str(bids[0][0]) if bids else None,
            'entry_at_most_82c':scenario(asks,D('.82'),True),
            'stop_at_least_70c':scenario(bids,D('.70'),False),
            'tp_at_least_99_9c':scenario(bids,D('.999'),False),
            'marketable_exit_all_visible_bids':scenario(bids,None,False)}

def epoch(value):
    if value is None: return None
    try:
        v=float(value)
        return v/1000 if v>1e12 else v
    except (ValueError,TypeError):
        try: return datetime.fromisoformat(str(value).replace('Z','+00:00')).timestamp()
        except (ValueError,TypeError): return None

def fill_time(f):
    for k in ('created_time','created_ts','ts','timestamp'):
        t=epoch(f.get(k))
        if t is not None: return t
    return None

class Observer:
    def __init__(self,path='/data/btc_liquidity.jsonl',start=True):
        self.path=path; self.depth=Queue(maxsize=16); self.events=Queue(maxsize=512)
        self.last={}; self.dropped=0
        if start: Thread(target=self.run,daemon=True,name='btc-liquidity').start()
    def offer(self,kind,p,**fields):
        # Never propagate a telemetry failure into live trading.
        try:
            ticker,side=p['ticker'],p['outcome']
            if not ticker.startswith('KXBTC15M-') or side not in ('yes','no'): return
            now=time.time(); row={'kind':kind,'observed_at':now,'ticker':ticker,'side':side,
                'entry_cid':p.get('entry_cid'),'entry_oid':p.get('entry_oid'),'target_qty':p.get('target_qty'),**fields}
            if kind in ('entry_depth','stop_depth','tp_depth'):
                key=(ticker,side,kind)
                if kind!='entry_depth' and now-self.last.get(key,0)<5: return
                self.last[key]=now
                if len(self.last)>128: self.last={k:v for k,v in self.last.items() if now-v<1800}
                self.depth.put_nowait(row)
            else: self.events.put_nowait(row)
        except Full: self.dropped+=1
        except Exception: self.dropped+=1
    def run(self):
        try:
            path=Path(self.path); path.parent.mkdir(parents=True,exist_ok=True)
            logger=logging.getLogger('BTC_LIQUIDITY_V16'); logger.setLevel(logging.INFO); logger.propagate=False
            handler=RotatingFileHandler(path,maxBytes=10*1024*1024,backupCount=9,encoding='utf-8')
            logger.addHandler(handler)
            session=requests.Session(); session.headers.update({'User-Agent':'BTC-liquidity-observer/16','Accept':'application/json'})
            last_depth=0; last_report=0; count=0
            def write(row): logger.info(json.dumps(row,default=str,separators=(',',':')))
            write({'kind':'observer_started','at':time.time(),'read_only':True})
            while True:
                try:
                    row=self.events.get_nowait(); write(row); count+=1
                except Empty:
                    try: row=self.depth.get(timeout=.5)
                    except Empty: row=None
                    if row:
                        if time.time()-row['observed_at']>5:
                            self.dropped+=1
                        elif time.monotonic()-last_depth<1:
                            self.dropped+=1
                        else:
                            last_depth=time.monotonic()
                            try:
                                start=time.time()
                                # No depth parameter: complete book; public GET only.
                                r=session.get(URL+'/markets/'+quote(row['ticker'],safe='')+'/orderbook',timeout=2)
                                r.raise_for_status(); book=r.json(); end=time.time()
                                write({**row,'request_at':start,'snapshot_received_at':end,'snapshot_lag_seconds':end-row['observed_at'],**analyze(book,row['side'])}); count+=1
                            except Exception as e:
                                write({**row,'kind':'depth_error','error_type':type(e).__name__,'at':time.time()})
                                self.dropped+=1
                if time.monotonic()-last_report>=60:
                    print('V16 LIQUIDITY OBSERVER records',count,'dropped',self.dropped,'file',self.path,flush=True)
                    last_report=time.monotonic()
        except Exception as e:
            print('V16 LIQUIDITY OBSERVER UNAVAILABLE',type(e).__name__,flush=True)

OBSERVER=None

def start_observer():
    global OBSERVER
    try: OBSERVER=Observer()
    except Exception: OBSERVER=None

def emit(kind,p,**fields):
    try:
        if OBSERVER is not None: OBSERVER.offer(kind,p,**fields)
    except Exception: pass

def near_exit(p,bid):
    try:
        if bid is None: return
        if bid<=D('.75'): emit('stop_depth',p,observed_bid=str(bid))
        if bid>=D('.91'): emit('tp_depth',p,observed_bid=str(bid))
    except Exception: pass

def report_fills(p,entries,exits,net=None):
    """Only already-retrieved exchange records; no additional authenticated calls."""
    try:
        side=p['outcome']; submitted=p.get('entry_submitted_at')
        out=[]
        for kind,rows in [('entry',entries),('exit',exits)]:
            for f in rows:
                price=D(str(f[side+'_price_dollars'])); ts=fill_time(f)
                out.append({'type':kind,'fill_id':f.get('fill_id'),'order_id':f.get('order_id'),
                    'qty':str(f['count_fp']),'price':str(price),'fee':f.get('fee_cost'),
                    'exchange_fill_at':ts,'fill_time_raw':f.get('created_time') or f.get('ts'),
                    'seconds_from_entry_submission':ts-submitted if ts is not None and submitted is not None and ts>=submitted else None,
                    'entry_vs_limit':str(price-D('.82')) if kind=='entry' else None,
                    'exit_vs_stop':str(price-D('.70')) if kind=='exit' else None,
                    'exit_vs_tp':str(price-D('.999')) if kind=='exit' else None})
        bought=sum((D(f['qty']) for f in out if f['type']=='entry'),D(0))
        sold=sum((D(f['qty']) for f in out if f['type']=='exit'),D(0))
        order_timing=[]
        for oid in sorted({str(f['order_id']) for f in out if f['order_id']}):
            group=[f for f in out if str(f['order_id'])==oid]
            times=[f['exchange_fill_at'] for f in group if f['exchange_fill_at'] is not None]
            is_entry=group[0]['type']=='entry'
            first=min(times) if times else None; last=max(times) if times else None
            order_timing.append({'order_id':oid,'type':group[0]['type'],'first_fill_at':first,'last_fill_at':last,
                'first_to_last_fill_seconds':last-first if times else None,
                'submission_to_first_fill_seconds':first-submitted if is_entry and first is not None and submitted is not None and first>=submitted else None,
                'submission_to_last_fill_seconds':last-submitted if is_entry and last is not None and submitted is not None and last>=submitted else None})
        emit('fill_records',p,fills=out,order_timing=order_timing,entry_filled_qty=str(bought),exit_filled_qty=str(sold),
             partial_entry=bought<D(str(p['target_qty'])),realized_net=str(net) if net is not None else None,
             completion_type=p.get('completion_type'),entry_submitted_at=submitted,
             stop_breach_at=p.get('stop_breach_at'),exit_terminal_observed_at=p.get('native_terminal_at'))
    except Exception: pass
