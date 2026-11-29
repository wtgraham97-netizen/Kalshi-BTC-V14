"""Per-service durable V14 control, backed by SQLite on its own /data volume.
File lock serializes this strategy's entry intent, exchange write, and operator halt.
Never shares state or cash reservations with another service.
"""
from contextlib import contextmanager
from decimal import Decimal as D
from pathlib import Path
import fcntl, json, sqlite3, time
from strategy import NAME, qty_for, next_streak, base_for, LOSS_LIMIT
BASE={'BTC':0}


def initial(name=NAME):
    return {'strategy':name,'armed':False,'halt':None,'streak':{name:0},'active':{},'seen':{name:[]},'completed':{name:0},'cycle_base':None,'sizing_version':15}


def permission(s,name):
    return bool(s['strategy']==name and s['armed'] and not s['halt'] and name not in s['active'] and s['streak'][name]<LOSS_LIMIT)


def reserve(s,name,cid,ticker,cash,price,fee):
    if not permission(s,name) or ticker in s['seen'][name]: return 0
    base=s.get('cycle_base')
    if base is None:
        if s['streak'][name]!=0: raise RuntimeError('Missing recovery cycle base')
        base=base_for(cash)
    q=qty_for(s['streak'][name],base); debit=D(q)*(D(str(price))+D(str(fee)))
    if q<1: return 0
    if D(str(cash))<debit: return 0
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
        s['cycle_base']=base_for(cash)
    if s['streak'][name]>=LOSS_LIMIT:
        s['halt']=s['halt'] or name+' reached six consecutive realized net losses'; s['armed']=False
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
        # Called under the engine process lock, before any entry or recovery.
        # The V14.2 transition must be flat, paused and at a fresh cycle.
        with self.lock() as l:
            s=l.read_raw()
            if s.get('sizing_version')==15: return False
            if 'sizing_version' in s: raise RuntimeError('Unknown sizing version')
            if s.get('armed') is not False or s.get('halt') or s.get('active') != {} or s.get('streak') != {'BTC':0}:
                raise RuntimeError('V15 migration requires paused, unhalted, flat BTC at zero loss streak')
            if not engine_state or engine_state.get('phase')!='IDLE' or engine_state.get('position') is not None:
                raise RuntimeError('V15 migration requires an existing flat IDLE engine state')
            count=l.c.execute('SELECT COUNT(*) FROM results').fetchone()[0]
            if s.get('completed') != {'BTC':count} or engine_state.get('completed_markets')!=count:
                raise RuntimeError('V15 migration: historical result count mismatch')
            verify_flat()
            base=base_for(cash_reader())
            backup=self.path.with_name(self.path.stem+'.pre_v15_'+str(time.time_ns())+'.sqlite3')
            with sqlite3.connect(backup) as dest: l.c.backup(dest)
            s['sizing_version']=15; s['cycle_base']=base
            l.write(s)
            print('V15 MIGRATION VERIFIED historical_results',count,'cycle_base',base,'backup',backup,flush=True)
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
        if s.get('sizing_version')!=15: raise RuntimeError('V15 migration required')
        return s
    def write(self,s):
        if s.get('strategy')!=self.name: raise RuntimeError('Wrong strategy')
        q=self.c.execute('UPDATE control SET body=? WHERE id=1',(json.dumps(s),))
        if q.rowcount!=1: raise RuntimeError('Local state missing')
    def reserve(self,name,cid,ticker,cash,price,fee):
        s=self.read(); q=reserve(s,name,cid,ticker,cash,price,fee)
        if q: self.write(s)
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
    p=argparse.ArgumentParser(); p.add_argument('action',choices=['init','status','arm','halt','results']); p.add_argument('--confirm',default=''); a=p.parse_args()
    if not Path('/data').is_mount(): raise SystemExit('Persistent /data volume required')
    c=Control()
    with c.lock(create=a.action=='init') as l:
        if a.action=='arm':
            if a.confirm!='V13_FLAT_AND_STOPPED': raise SystemExit('Verify V13 stopped, account flat at transition, and this series flat; explicit confirmation required')
            s=l.read()
            if s['halt'] or s['active'] or s['streak'][NAME]>=LOSS_LIMIT or Path('/data/STOP_NEW_ENTRIES').exists(): raise SystemExit('Cannot arm latched, active or stopped control; manual reconciliation required')
            from preflight import verify_series_flat
            verify_series_flat()
            s['armed']=True; l.write(s)
        elif a.action=='halt':
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or 'operator halt'; l.write(s)
        elif a.action=='results':
            print(json.dumps(l.c.execute('SELECT * FROM results ORDER BY rowid').fetchall())); raise SystemExit(0)
        print(json.dumps(l.read(),indent=2))
