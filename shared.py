"""Per-service durable V14 control, backed by SQLite on its own /data volume.
File lock serializes this strategy's entry intent, exchange write, and operator halt.
Never shares state or cash reservations with another service.
"""
from contextlib import contextmanager
from decimal import Decimal as D
from pathlib import Path
import fcntl, json, sqlite3, time
from strategy import NAME, qty_for, next_streak, base_for, LOSS_LIMIT, post_win_sizing, MULTIPLIERS, UNIT_DEBIT, minimum_funding
BASE={'BTC':0}


def initial(name=NAME):
    return {'strategy':name,'armed':False,'halt':None,'streak':{name:0},'active':{},'seen':{name:[]},'completed':{name:0},'cycle_base':None,'sizing_version':161,'multiplier':1,'cash_high_water':None,'peak_base':None}


def permission(s,name):
    return bool(s['strategy']==name and s['armed'] and not s['halt'] and name not in s['active'] and s['streak'][name]<LOSS_LIMIT)


def reserve(s,name,cid,ticker,cash,price,fee):
    if not permission(s,name) or ticker in s['seen'][name]: return 0
    base=s.get('cycle_base')
    if base is None: raise RuntimeError('Missing persisted recovery cycle base')
    q=qty_for(s['streak'][name],base); cash=D(str(cash)); debit=D(q)*UNIT_DEBIT
    if not cash.is_finite() or cash<0: raise RuntimeError('Invalid available buying power')
    if D(str(price))+D(str(fee))!=UNIT_DEBIT: raise RuntimeError('Unexpected entry funding assumptions')
    if q<1 or D(str(cash))<debit:
        s['armed']=False; s['halt']=f'{name} insufficient buying power for full ladder size {q}; required {debit}; available {cash}'
        return 0
    s['cycle_base']=base
    s['active'][name]={'cid':cid,'ticker':ticker,'qty':q,'reserved':str(debit),'status':'intent'}
    s['seen'][name]=(s['seen'][name]+[ticker])[-4096:]
    return q


def apply_result(s,name,cid,net,cash=None):
    a=s['active'].get(name)
    if s['strategy']!=name or not a or a['cid']!=cid: raise RuntimeError('Missing matching local entry reservation')
    s['streak'][name]=next_streak(s['streak'][name],net); s['completed'][name]+=1
    del s['active'][name]
    if D(str(net))>0:
        if cash is None: raise RuntimeError('Post-win cash required')
        base, high, peak = post_win_sizing(cash,s['cash_high_water'],s['peak_base'])
        s['cycle_base']=base; s['cash_high_water']=str(high); s['peak_base']=peak
        if base<1: s['armed']=False; s['halt']=s['halt'] or name+' insufficient cash for recovery base unit'
    s['multiplier']=MULTIPLIERS[s['streak'][name]] if s['streak'][name]<LOSS_LIMIT else 0
    if s['streak'][name]>=LOSS_LIMIT:
        s['halt']=s['halt'] or name+' reached eight consecutive realized net losses'; s['armed']=False
    return s['streak'][name]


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
        # Only transition from the existing V15 control after a fresh cycle, flat and paused.
        with self.lock() as l:
            s=l.read_raw()
            if s.get('sizing_version')==161:
                l.read(); return False
            version=s.get('sizing_version')
            if version not in (15,16): raise RuntimeError('Expected V15 or V16 sizing version')
            if s.get('armed') is not False or s.get('halt') or s.get('active') != {} or s.get('streak') != {'BTC':0}:
                raise RuntimeError('V16 migration requires paused, unhalted, flat BTC at zero loss streak')
            if not engine_state or engine_state.get('phase')!='IDLE' or engine_state.get('position') is not None:
                raise RuntimeError('V16 migration requires existing flat IDLE engine state')
            count=l.c.execute('SELECT COUNT(*) FROM results').fetchone()[0]
            if s.get('completed') != {'BTC':count} or engine_state.get('completed_markets')!=count:
                raise RuntimeError('V16 migration: historical result count mismatch')
            verify_flat()
            cash=D(str(cash_reader()))
            calculated=base_for(cash)
            base=calculated if version==15 else s['cycle_base']
            if type(base) is not int or base<0: raise RuntimeError('Invalid prior base')
            if version==16 and cash<D(base)*D('13'): raise RuntimeError('Existing base lacks four-loss recovery funding; manual review required')
            high=max(cash,D(base)*D('26'))
            backup=self.path.with_name(self.path.stem+('.pre_v16_' if version==15 else '.pre_v161_')+str(time.time_ns())+'.sqlite3')
            dest=sqlite3.connect(backup)
            try: l.c.backup(dest)
            finally: dest.close()
            s['sizing_version']=161; s['cycle_base']=base; s['multiplier']=1; s['cash_high_water']=str(high); s['peak_base']=base
            if base<1: s['halt']='BTC insufficient cash for initial V16 base unit'; s['armed']=False
            l.write(s)
            print('V16.1 MIGRATION VERIFIED historical_results',count,'cycle_base',base,'cash_high_water',high,'peak_base',base,'eight_loss_funding',minimum_funding(base),'backup',backup,flush=True)
            return True
    def status(self):
        with self.connection() as c: return Locked(c,self.name).read()
    def allowed(self,name):
        try: return permission(self.status(),name)
        except Exception: return False
    def drain(self):
        try:
            s=self.status(); return not s['armed'] or bool(s['halt']) or any(a['status']=='intent' for a in s['active'].values())
        except Exception: return True
    def finish(self,name,cid,ticker,net,cash=None):
        with self.lock() as l: return l.finish(name,cid,ticker,net,cash)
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
        # Called only on an explicitly new local DB; never resets an existing one.
        self.c.execute('BEGIN IMMEDIATE')
        try:
            self.c.execute('CREATE TABLE control (id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL)')
            self.c.execute('CREATE TABLE results (cid TEXT PRIMARY KEY, strategy TEXT NOT NULL, ticker TEXT NOT NULL, net TEXT NOT NULL, streak INTEGER NOT NULL, created_at TEXT DEFAULT CURRENT_TIMESTAMP)')
            self.c.execute('INSERT INTO control VALUES (1,?)',(json.dumps(initial(self.name)),)); self.c.execute('COMMIT')
        except BaseException:
            self.c.execute('ROLLBACK'); raise
    def read_raw(self):
        row=self.c.execute('SELECT body FROM control WHERE id=1').fetchone()
        if row is None: raise RuntimeError('Local control missing; disarmed')
        s=json.loads(row[0])
        if s.get('strategy')!=self.name: raise RuntimeError('Wrong strategy control database')
        return s
    def read(self):
        s=self.read_raw()
        if s.get('sizing_version')!=161: raise RuntimeError('V16.1 migration required')
        if s['cycle_base'] is not None:
            peak=s.get('peak_base'); high=D(str(s.get('cash_high_water')))
            if type(peak) is not int or peak<s['cycle_base'] or not high.is_finite() or high<D(peak)*D('26'): raise RuntimeError('Invalid persisted high-water state')
        streak=s['streak'][self.name]
        qty_for(streak,s['cycle_base'] if s['cycle_base'] is not None else 0)
        if s.get('multiplier')!=(MULTIPLIERS[streak] if streak<LOSS_LIMIT else 0): raise RuntimeError('Persisted multiplier mismatch')
        if s['cycle_base'] is None and (streak or s['armed']): raise RuntimeError('Missing persisted cycle base')
        return s
    def write(self,s):
        if s.get('strategy')!=self.name: raise RuntimeError('Wrong strategy')
        q=self.c.execute('UPDATE control SET body=? WHERE id=1',(json.dumps(s),))
        if q.rowcount!=1: raise RuntimeError('Local state missing')
    def reserve(self,name,cid,ticker,cash,price,fee):
        s=self.read(); q=reserve(s,name,cid,ticker,cash,price,fee)
        if q or s.get('halt'): self.write(s)
        return q
    def accept(self,name,cid):
        s=self.read(); a=s['active'].get(name)
        if not a or a['cid']!=cid: raise RuntimeError('Reservation mismatch')
        a['status']='accepted'; self.write(s)
    def finish(self,name,cid,ticker,net,cash=None):
        net=D(str(net))
        if not net.is_finite(): raise ValueError('Invalid net')
        self.c.execute('BEGIN IMMEDIATE')
        try:
            prior=self.c.execute('SELECT strategy,ticker,net,streak FROM results WHERE cid=?',(cid,)).fetchone()
            if prior:
                if (prior[0],prior[1],D(prior[2]))!=(name,ticker,net): raise RuntimeError('Conflicting duplicate trade result')
                n=prior[3]
            else:
                s=self.read(); a=s['active'].get(name)
                if not a or a['ticker']!=ticker: raise RuntimeError('Ticker mismatch')
                n=apply_result(s,name,cid,net,cash)
                self.c.execute('INSERT INTO results(cid,strategy,ticker,net,streak) VALUES(?,?,?,?,?)',(cid,name,ticker,str(net),n)); self.write(s)
            self.c.execute('COMMIT'); return n
        except BaseException:
            self.c.execute('ROLLBACK'); raise


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(); p.add_argument('action',choices=['init','status','arm','halt','results','rearm-eight-loss']); p.add_argument('--confirm',default=''); a=p.parse_args()
    if not Path('/data').is_mount(): raise SystemExit('Persistent /data volume required')
    c=Control()
    with c.lock(create=a.action=='init') as l:
        if a.action=='arm':
            if a.confirm!='V13_FLAT_AND_STOPPED': raise SystemExit('Verify V13 stopped, account flat at transition, and this series flat; explicit confirmation required')
            s=l.read()
            if s['halt'] or s['active'] or s['cycle_base'] is None or s['cycle_base']<1 or s['streak'][NAME]>=LOSS_LIMIT or Path('/data/STOP_NEW_ENTRIES').exists(): raise SystemExit('Cannot arm latched, active or stopped control; manual reconciliation required')
            from preflight import verify_series_flat
            verify_series_flat()
            s['armed']=True; l.write(s)
        elif a.action=='rearm-eight-loss':
            if a.confirm!='V16_EIGHT_LOSS_REVIEWED_FLAT': raise SystemExit('Explicit eight-loss review and flat-account confirmation required')
            s=l.read()
            if s['armed'] or s['active'] or s['streak'][NAME]!=LOSS_LIMIT or s['halt']!=NAME+' reached eight consecutive realized net losses' or Path('/data/STOP_NEW_ENTRIES').exists(): raise SystemExit('Not a clean eight-loss halt; manual reconciliation required')
            engine=json.loads(Path('/data/v14_btc_state.json').read_text())
            if engine.get('phase')!='IDLE' or engine.get('position') is not None or engine.get('completed_markets')!=s['completed'][NAME]: raise SystemExit('Engine not flat or count mismatch')
            from preflight import verify_series_flat
            from kalshi_api_helpers import API
            from strategy import validate_fee_metadata,SERIES
            import os
            api=API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
            verify_series_flat(api)
            validate_fee_metadata(api.request('GET','/series/'+SERIES).get('series',{}))
            cash=D(str(api.balance()['balance']))/100
            if s['cycle_base']<1 or cash<minimum_funding(s['cycle_base']): raise SystemExit('Cannot fund another eight-loss sequence at the locked base; do not rearm')
            s['manual_rearm_events']=s.get('manual_rearm_events',[])+[{'utc':time.time(),'completed':s['completed'][NAME],'prior_streak':LOSS_LIMIT,'base':s['cycle_base']}]
            s['streak'][NAME]=0; s['multiplier']=1; s['halt']=None
            # Separate explicit arm required; never auto-activate after loss limit.
            l.write(s)
        elif a.action=='halt':
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or 'operator halt'; l.write(s)
        elif a.action=='results':
            print(json.dumps(l.c.execute('SELECT * FROM results ORDER BY rowid').fetchall())); raise SystemExit(0)
        print(json.dumps(l.read(),indent=2))
