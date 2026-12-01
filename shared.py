"""Per-service durable V14 control, backed by SQLite on its own /data volume.
File lock serializes this strategy's entry intent, exchange write, and operator halt.
Never shares state or cash reservations with another service.
"""
from contextlib import contextmanager
from decimal import Decimal as D
from pathlib import Path
import fcntl, json, sqlite3, time
from strategy import NAME, qty_for, next_streak, base_for, LOSS_LIMIT, size_for, SEQUENCE_LENGTH, advance_sequence, MULTIPLIERS, UNIT_DEBIT, minimum_funding
BASE={'BTC':0}


def initial(name=NAME):
    return {'strategy':name,'armed':False,'halt':None,'streak':{name:0},'active':{},'seen':{name:[]},'completed':{name:0},'cycle_base':None,'sizing_version':175,'multiplier':1,'cash_high_water':None,'peak_base':None,'realized_equity':None,'first_sequence_exhausted':False,'current_loss_streak':0}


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
    net=D(str(net))
    equity,high,exhausted,current,halted=advance_sequence(s['realized_equity'],s['cash_high_water'],s['first_sequence_exhausted'],s['current_loss_streak'],net)
    was_exhausted=s['first_sequence_exhausted']
    s.update(realized_equity=str(equity),cash_high_water=str(high),first_sequence_exhausted=exhausted,current_loss_streak=current)
    # Legacy ladder index, not the number of consecutive losses. The first exhausted
    # sequence contributes five slots until realized recovery, even across wins.
    s['streak'][name]=SEQUENCE_LENGTH*int(exhausted)+current
    s['completed'][name]+=1
    del s['active'][name]
    # Recalculate only at a realized win or on entry to recovery after loss five.
    # Lock the base within each individual five-loss run.
    if net>0 or (exhausted and not was_exhausted):
        if cash is None: raise RuntimeError('Post-result available cash required')
        base=size_for(cash,exhausted)
        s['cycle_base']=base; s['peak_base']=max(s['peak_base'],base)
        if base<1: s['armed']=False; s['halt']=s['halt'] or name+' insufficient cash for full base unit'
    s['multiplier']=MULTIPLIERS[s['streak'][name]] if s['streak'][name]<LOSS_LIMIT else 0
    if halted:
        s['halt']=s['halt'] or name+' exhausted second five-loss sequence before realized high-water recovery'; s['armed']=False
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
        """Reconstruct the new five-loss campaign from verified V16.1 records.
        Never silently clear an exhausted sequence, old halt, or pending intent.
        Only the observed production V16.1 schema is supported by this package.
        """
        with self.lock() as l:
            s=l.read_raw()
            if s.get('sizing_version')==175:
                l.read(); return False
            if s.get('sizing_version')!=161:
                raise RuntimeError('V17.5 migration requires existing V16.1 state; other versions require review')
            if s.get('armed') is not False or s.get('halt') or s.get('active')!={} or s.get('streak')!={'BTC':0}:
                raise RuntimeError('V17.5 migration requires paused, unhalted BTC at zero streak')
            if not engine_state or engine_state.get('phase')!='IDLE' or engine_state.get('position') is not None:
                raise RuntimeError('V17.5 migration requires flat IDLE engine')
            rows=l.c.execute('SELECT cid,strategy,ticker,net,streak FROM results ORDER BY rowid').fetchall()
            count=len(rows)
            if s.get('completed')!={'BTC':count} or engine_state.get('completed_markets')!=count:
                raise RuntimeError('V17.5 migration historical result count mismatch')
            anchor=self.path.with_name('v14_btc_control.pre_v161_1796055197208506502.sqlite3')
            with sqlite3.connect(anchor.resolve().as_uri()+'?mode=ro',uri=True) as prior:
                original=prior.execute('SELECT cid,strategy,ticker,net,streak FROM results ORDER BY rowid').fetchall()
                old=json.loads(prior.execute('SELECT body FROM control WHERE id=1').fetchone()[0])
            if len(original)!=132 or rows[:132]!=original or old.get('sizing_version')!=16 or old.get('completed')!={'BTC':132} or old.get('active') or old.get('halt') or old.get('armed') is not False or old.get('streak')!={'BTC':0}:
                raise RuntimeError('V17.5 migration anchor backup mismatch')
            if any(e.get('completed',132)>=132 for e in s.get('manual_rearm_events',[])):
                raise RuntimeError('V17.5 migration manual rearm after anchor requires review')
            equity=high=D('146.63'); exhausted=False; current=0; halted=False; legacy=0
            for _,name,_,net,recorded in rows[132:]:
                if name!='BTC' or not D(net).is_finite(): raise RuntimeError('Invalid historical result')
                legacy=min(8,legacy+1) if D(net)<0 else (0 if D(net)>0 else legacy)
                if legacy!=recorded: raise RuntimeError('V17.5 migration legacy streak mismatch')
                if not halted:
                    equity,high,exhausted,current,halted=advance_sequence(equity,high,exhausted,current,net)
                else:
                    equity+=D(net)  # retain historical halt even if later profits occurred
            if legacy!=s['streak']['BTC']: raise RuntimeError('V17.5 migration final streak mismatch')
            verify_flat()
            cash=D(str(cash_reader())); base=size_for(cash,exhausted)
            index=SEQUENCE_LENGTH*int(exhausted)+current
            backup=self.path.with_name(self.path.stem+'.pre_v175_'+str(time.time_ns())+'.sqlite3')
            dest=sqlite3.connect(backup)
            try: l.c.backup(dest)
            finally: dest.close()
            s.update(sizing_version=175,armed=False,cycle_base=base,peak_base=base,realized_equity=str(equity),cash_high_water=str(high),first_sequence_exhausted=exhausted,current_loss_streak=current,multiplier=MULTIPLIERS[index] if index<LOSS_LIMIT else 0)
            s['streak']['BTC']=index
            if halted: s['halt']='BTC historical second five-loss sequence exhausted before realized high-water recovery; manual review required'
            elif base<1: s['halt']='BTC insufficient cash for V17.5 base unit'
            l.write(s); l.read()
            print('V17.5 MIGRATION VERIFIED historical_results',count,'cycle_base',base,'realized_equity',equity,'cash_high_water',high,'first_sequence_exhausted',exhausted,'current_loss_streak',current,'ladder_index',index,'halt',s['halt'],'backup',backup,flush=True)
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
        if s.get('sizing_version')!=175: raise RuntimeError('V17.5 live-capable schema required')
        if s['cycle_base'] is not None:
            peak=s.get('peak_base'); high=D(str(s.get('cash_high_water'))); equity=D(str(s.get('realized_equity')))
            if type(peak) is not int or peak<s['cycle_base'] or not high.is_finite() or not equity.is_finite() or high<0 or (equity>high and not s['halt']): raise RuntimeError('Invalid persisted high-water state')
        streak=s['streak'][self.name]; exhausted=s.get('first_sequence_exhausted'); current=s.get('current_loss_streak')
        if type(exhausted) is not bool or type(current) is not int or not 0<=current<=SEQUENCE_LENGTH or (current==SEQUENCE_LENGTH and not exhausted) or streak!=SEQUENCE_LENGTH*int(exhausted)+current:
            raise RuntimeError('Persisted sequence mismatch')
        if streak==LOSS_LIMIT and (not s['halt'] or s['armed']): raise RuntimeError('Invalid exhausted shutdown state')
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
    import argparse, os
    from strategy import ARM, SERIES, validate_fee_metadata
    p=argparse.ArgumentParser(); p.add_argument('action',choices=['status','arm','pause','halt','results']); p.add_argument('--confirm',default=''); a=p.parse_args()
    if not Path('/data').is_mount(): raise SystemExit('Persistent /data volume required')
    c=Control()
    with c.lock() as l:
        if a.action=='arm':
            if a.confirm!='V17_5_PAPER_VALIDATED_AND_BTC_FLAT': raise SystemExit('Complete forward paper validation and verify ordinary/conditional orders flat before explicit live activation')
            if os.environ.get('V14_ARM')!=ARM: raise SystemExit('V17.5 environment authorization missing')
            s=l.read()
            if s['halt'] or s['active'] or not s['cycle_base'] or s['streak'][NAME]>=LOSS_LIMIT or Path('/data/STOP_NEW_ENTRIES').exists(): raise SystemExit('Cannot arm halted, active or stopped control; manual review required')
            from preflight import verify_series_flat
            from kalshi_api_helpers import API
            api=API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
            verify_series_flat(api); validate_fee_metadata(api.request('GET','/series/'+SERIES).get('series',{}))
            from live_18h import read_state, available_cents
            engine=read_state()
            if not engine or engine.get('phase')!='IDLE' or engine.get('position') is not None or engine.get('completed_markets')!=s['completed'][NAME]: raise SystemExit('Engine not flat/reconciled')
            if D(available_cents(api))/100 < D(qty_for(s['streak'][NAME],s['cycle_base']))*UNIT_DEBIT: raise SystemExit('Insufficient available buying power')
            s['armed']=True; l.write(s)
        elif a.action=='pause':
            s=l.read_raw(); s['armed']=False; l.write(s)
        elif a.action=='halt':
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or 'operator halt'; l.write(s)
        elif a.action=='results':
            print(json.dumps(l.c.execute('SELECT * FROM results ORDER BY rowid').fetchall())); raise SystemExit(0)
        print(json.dumps(l.read_raw() if a.action=='pause' else l.read(),indent=2))
