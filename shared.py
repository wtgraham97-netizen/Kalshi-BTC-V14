"""Per-service durable V14 control, backed by SQLite on its own /data volume.
File lock serializes this strategy's entry intent, exchange write, and operator halt.
Never shares state or cash reservations with another service.
"""
from contextlib import contextmanager
from decimal import Decimal as D
from pathlib import Path
import fcntl, json, sqlite3, time
from strategy import NAME, UNIT_DEBIT
from v19_control import Control as V19Control, target_qty, can_fund, FUNDS_HALT
BASE={'BTC':0}


def permission(s,name):
    return bool(s['strategy']==name and s['armed'] and not s['halt'] and not s['active'])


def reserve(s,name,cid,ticker,cash,price,fee):
    if not permission(s,name) or ticker in s['seen'][name]: return 0
    if D(str(price))+D(str(fee))!=UNIT_DEBIT: raise RuntimeError('Unexpected entry funding assumptions')
    q=target_qty(s)
    if not can_fund(q,cash):
        s['armed']=False; s['halt']=FUNDS_HALT; return 0
    s['active'][name]={'cid':cid,'ticker':ticker,'qty':q,'reserved':str(D(q)*UNIT_DEBIT),'status':'intent'}
    s['seen'][name]=(s['seen'][name]+[ticker])[-4096:]
    return q


class Control:
    def __init__(self,path=None,name=NAME):
        if name not in BASE: raise ValueError('Invalid strategy')
        self.name=name; self.path=Path(path) if path is not None else Path('/data')/f'v14_{name.lower()}_control.sqlite3'
        self.lock_path=self.path.with_suffix('.lock')
    @contextmanager
    def lock(self,create=False):
        with self.lock_path.open('a+') as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            if create and not self.path.exists():
                if (self.path.parent/f'v14_{self.name.lower()}_state.json').exists():
                    raise RuntimeError('Control missing with prior engine state; reconcile, do not initialize')
                c=sqlite3.connect(self.path,timeout=10,isolation_level=None)
                try:
                    c.execute('PRAGMA synchronous=FULL'); l=Locked(c,self.name); l.initialize(); yield l
                finally: c.close()
            else:
                with self.connection() as c: yield Locked(c,self.name)
    @contextmanager
    def connection(self):
        c=sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw',uri=True,timeout=10,isolation_level=None)
        try: c.execute('PRAGMA synchronous=FULL'); yield c
        finally: c.close()
    def migrate(self, engine_state, cash_reader, verify_flat):
        migrated=V19Control(self.path).migrate(engine_state,verify_flat,cash_reader)
        if migrated:
            s=self.status()
            print('V19 MIGRATION VERIFIED historical_results',s['historical_count'],'starting_cash',s['starting_cash'],'cycle_base',s['cycle_base'],'loss_streak',s['loss_streak'],'v19_count',s['v19_count'],'backup',s['migration_backup'],flush=True)
        return migrated
    def status(self):
        with self.connection() as c: return Locked(c,self.name).read()
    def allowed(self,name):
        try: return permission(self.status(),name)
        except Exception: return False
    def drain(self):
        try:
            s=self.status(); return not s['armed'] or bool(s['halt']) or any(a['status']=='intent' for a in s['active'].values())
        except Exception: return True
    def finish(self,name,cid,ticker,net,cash=None,filled_qty=None):
        if name!='BTC': raise RuntimeError('Wrong strategy')
        # Engine calls only after certified flatness and fill/settlement reconciliation.
        return V19Control(self.path).finish(cid,ticker,net,filled_qty,True,cash=cash)
    def release(self,name,cid):
        with self.lock() as l:
            s=l.read(); a=s['active'].get(name)
            if a:
                if a['cid']!=cid: raise RuntimeError('Reservation mismatch')
                del s['active'][name]; l.write(s)
    def halt(self,reason):
        with self.lock() as l:
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or reason; l.write(s)


class Locked:
    def __init__(self,c,name): self.c=c; self.name=name
    def initialize(self):
        raise RuntimeError('Existing BTC database required for V19 migration')
    def read_raw(self):
        row=self.c.execute('SELECT body FROM control WHERE id=1').fetchone()
        if row is None: raise RuntimeError('Local control missing; disarmed')
        s=json.loads(row[0])
        if s.get('strategy')!=self.name: raise RuntimeError('Wrong strategy control database')
        return s
    def read(self):
        return V19Control.read(self.c)
    def write(self,s):
        if s.get('strategy')!=self.name: raise RuntimeError('Wrong strategy')
        q=self.c.execute('UPDATE control SET body=? WHERE id=1',(json.dumps(s),))
        if q.rowcount!=1: raise RuntimeError('Local state missing')
    def reserve(self,name,cid,ticker,cash,price,fee):
        s=self.read()
        if self.c.execute("SELECT 1 FROM results WHERE cid=?",(cid,)).fetchone(): raise RuntimeError("Duplicate CID")
        q=reserve(s,name,cid,ticker,cash,price,fee)
        if q or s.get('halt'): self.write(s)
        return q
    def accept(self,name,cid):
        s=self.read(); a=s['active'].get(name)
        if not a or a['cid']!=cid: raise RuntimeError('Reservation mismatch')
        a['status']='accepted'; self.write(s)
if __name__=='__main__':
    import argparse, os
    from strategy import ARM, SERIES, validate_fee_metadata
    p=argparse.ArgumentParser(); p.add_argument('action',choices=['status','arm','reactivate','pause','halt','results','v19-results']); p.add_argument('--confirm',default=''); a=p.parse_args()
    if not Path('/data').is_mount(): raise SystemExit('Persistent /data volume required')
    c=Control()
    with c.lock() as l:
        if a.action in ('arm','reactivate'):
            expected='V19_NATIVE_EXITS_AND_BTC_FLAT' if a.action=='arm' else 'V19_RESET_CYCLE_AND_BTC_FLAT'
            if a.confirm!=expected: raise SystemExit('Verify ordinary and conditional orders flat before explicit live activation')
            if os.environ.get('V14_ARM')!=ARM: raise SystemExit('V19 environment authorization missing')
            s=l.read()
            if s['active'] or (a.action=='arm' and (s['halt'] or not target_qty(s))) or Path('/data/STOP_NEW_ENTRIES').exists(): raise SystemExit('Cannot arm halted, active or stopped control; manual review required')
            from preflight import verify_series_flat
            from kalshi_api_helpers import API
            api=API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
            verify_series_flat(api); validate_fee_metadata(api.request('GET','/series/'+SERIES).get('series',{}))
            from live_18h import read_state, available_cents
            engine=read_state()
            if not engine or engine.get('phase')!='IDLE' or engine.get('position') is not None or engine.get('completed_markets')!=s['completed'][NAME]: raise SystemExit('Engine not flat/reconciled')
            cash=D(available_cents(api))/100
            if a.action=='reactivate': V19Control.reactivate(l.c,cash)
            else:
                if not can_fund(target_qty(s),cash): raise SystemExit('Insufficient available buying power for full cycle order')
                s['armed']=True; l.write(s)
        elif a.action=='pause':
            s=l.read_raw(); s['armed']=False; l.write(s)
        elif a.action=='halt':
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or 'operator halt'; l.write(s)
        elif a.action=='v19-results':
            print(json.dumps(l.c.execute('SELECT * FROM v19_results ORDER BY rowid').fetchall())); raise SystemExit(0)
        elif a.action=='results':
            print(json.dumps(l.c.execute('SELECT * FROM results ORDER BY rowid').fetchall())); raise SystemExit(0)
        print(json.dumps(l.read_raw() if a.action=='pause' else l.read(),indent=2))
