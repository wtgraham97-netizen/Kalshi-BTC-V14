"""Persistent BTC V19 cycle control. All amounts in USD. No exchange writes."""
from contextlib import contextmanager
from decimal import Decimal as D, ROUND_CEILING
from pathlib import Path
import fcntl, json, sqlite3, time
VERSION=19
DIVISOR=D('62')
LOSS_LIMIT=6
MAX_ENTRY=D('.82')
FEE_RESERVE=(D('.07')*MAX_ENTRY*(1-MAX_ENTRY)).quantize(D('.01'),rounding=ROUND_CEILING)
UNIT_DEBIT=MAX_ENTRY+FEE_RESERVE
LOSS_HALT='BTC sixth consecutive net loss; manual reactivation required'
FUNDS_HALT='BTC insufficient buying power for full V19 cycle order'

def money(x, *, negative=False):
    v=D(str(x))
    if not v.is_finite() or (v<0 and not negative): raise ValueError('Invalid monetary value')
    return v

def base_for(cash): return int(money(cash)//DIVISOR)

def target_qty(s):
    return 0 if s['loss_streak']>=LOSS_LIMIT else s['cycle_base']*2**s['loss_streak']

def can_fund(q,cash):
    return type(q) is int and q>0 and q*UNIT_DEBIT<=money(cash)

class Control:
    def __init__(self,path): self.path=Path(path)
    @contextmanager
    def locked(self):
        with self.path.with_suffix('.lock').open('a+') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            db=sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw',uri=True,isolation_level=None,timeout=10)
            try:
                db.execute('PRAGMA synchronous=FULL'); yield db
            finally: db.close()
    @staticmethod
    def raw(db):
        row=db.execute('SELECT body FROM control WHERE id=1').fetchone()
        if not row: raise RuntimeError('Missing control')
        s=json.loads(row[0])
        if s.get('strategy')!='BTC': raise RuntimeError('Not BTC control')
        return s
    @staticmethod
    def write(db,s):
        if db.execute('UPDATE control SET body=? WHERE id=1',(json.dumps(s),)).rowcount!=1: raise RuntimeError('Missing control')
    @classmethod
    def read(cls,db):
        s=cls.raw(db)
        if s.get('sizing_version')!=VERSION: raise RuntimeError('V19 migration required')
        if type(s['cycle_base']) is not int or s['cycle_base']<0 or type(s['loss_streak']) is not int or not 0<=s['loss_streak']<=LOSS_LIMIT: raise RuntimeError('Invalid cycle')
        if s['loss_streak']==LOSS_LIMIT and (s['armed'] or not s['halt']): raise RuntimeError('Missing six-loss latch')
        if type(s['armed']) is not bool or len(s['active'])>1 or (s['armed'] and s['halt']): raise RuntimeError('Invalid control state')
        if s['completed']['BTC']!=s['historical_count']+s['v19_count']: raise RuntimeError('Lifetime count mismatch')
        if s['v19_count']!=s['v19_wins']+s['v19_losses']+s['v19_breakeven']: raise RuntimeError('Result count mismatch')
        if money(s['starting_cash'])+money(s['v19_net'],negative=True)!=money(s['strategy_equity'],negative=True): raise RuntimeError('Strategy P&L mismatch')
        return s
    def status(self):
        with self.locked() as db: return self.read(db)
    def migrate(self,engine,verify_flat,cash_reader):
        with self.locked() as db:
            old=self.raw(db)
            if old.get('sizing_version')==VERSION: self.read(db); return False
            if old.get('sizing_version')!=18: raise RuntimeError('Expected V18 source schema')
            if old.get('armed') is not False or old.get('active')!={}: raise RuntimeError('Pause V18 and reconcile first')
            if not engine or engine.get('phase')!='IDLE' or engine.get('position') is not None: raise RuntimeError('Engine not idle/flat')
            n=db.execute('SELECT count(*) FROM results').fetchone()[0]
            if old.get('completed')!={'BTC':n} or engine.get('completed_markets')!=n: raise RuntimeError('Lifetime result count mismatch')
            if db.execute("SELECT 1 FROM results WHERE strategy!='BTC' LIMIT 1").fetchone(): raise RuntimeError('Foreign result')
            if verify_flat() is not True: raise RuntimeError('Exchange flatness not verified')
            cash=money(cash_reader()); backup=self.path.with_name(self.path.stem+'.pre_v19_'+str(time.time_ns())+'.sqlite3')
            dest=sqlite3.connect(backup)
            try: db.backup(dest)
            finally: dest.close()
            # Preserve lifetime results, V18 results, seen markets and lifetime counter.
            s={'strategy':'BTC','sizing_version':VERSION,'armed':False,'halt':None,'active':{},
               'seen':old['seen'],'completed':old['completed'],'historical_count':n,
               'migration_at_ns':time.time_ns(),'migration_backup':str(backup),
               'starting_cash':str(cash),'strategy_equity':str(cash),'cycle_base':base_for(cash),'loss_streak':0,
               'v19_count':0,'v19_net':'0','v19_wins':0,'v19_losses':0,'v19_breakeven':0,'manual_reactivations':0}
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute('CREATE TABLE v19_results (cid TEXT PRIMARY KEY REFERENCES results(cid), qty TEXT NOT NULL, net TEXT NOT NULL, cycle_base INTEGER NOT NULL, loss_streak INTEGER NOT NULL, cash_after_win TEXT, strategy_equity TEXT NOT NULL)')
                db.execute('CREATE TABLE v19_reactivations (at_ns INTEGER PRIMARY KEY, previous_halt TEXT NOT NULL, cash TEXT NOT NULL, cycle_base INTEGER NOT NULL)')
                self.write(db,s); self.read(db); db.execute('COMMIT')
            except BaseException: db.execute('ROLLBACK'); raise
            return True
    def finish(self,cid,ticker,net,filled_qty,verified_flat,cash=None):
        net=money(net,negative=True); q=money(filled_qty)
        if q<=0 or verified_flat is not True: raise RuntimeError('Cannot book unverified exit')
        with self.locked() as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                s=self.read(db)
                prior=db.execute('SELECT r.ticker,r.net,v.qty FROM results r LEFT JOIN v19_results v ON r.cid=v.cid WHERE r.cid=?',(cid,)).fetchone()
                if prior:
                    if prior[2] is None or (prior[0],D(prior[1]),D(prior[2]))!=(ticker,net,q): raise RuntimeError('Conflicting or pre-V19 result')
                    db.execute('COMMIT'); return False
                a=s['active'].get('BTC')
                if not a or (a['cid'],a['ticker'])!=(cid,ticker) or q>a['qty']: raise RuntimeError('Invalid reservation/fill')
                cash_after_win=None
                if net>0:
                    cash_after_win=money(cash); s['cycle_base']=base_for(cash_after_win); s['loss_streak']=0
                    if not s['cycle_base']: s['armed']=False; s['halt']=s['halt'] or FUNDS_HALT
                elif net<0:
                    s['loss_streak']+=1
                    if s['loss_streak']>=LOSS_LIMIT: s['armed']=False; s['halt']=s['halt'] or LOSS_HALT
                s['strategy_equity']=str(money(s['strategy_equity'],negative=True)+net)
                s['v19_net']=str(money(s['v19_net'],negative=True)+net)
                s['v19_count']+=1; s['completed']['BTC']+=1; s['v19_wins' if net>0 else 'v19_losses' if net<0 else 'v19_breakeven']+=1
                del s['active']['BTC']
                db.execute('INSERT INTO results(cid,strategy,ticker,net,streak) VALUES(?,?,?,?,?)',(cid,'BTC',ticker,str(net),s['loss_streak']))
                db.execute('INSERT INTO v19_results VALUES(?,?,?,?,?,?,?)',(cid,str(q),str(net),s['cycle_base'],s['loss_streak'],str(cash_after_win) if cash_after_win is not None else None,s['strategy_equity']))
                self.write(db,s); self.read(db); db.execute('COMMIT'); return True
            except BaseException: db.execute('ROLLBACK'); raise
    @classmethod
    def reactivate(cls,db,cash):
        """Caller holds shared lock and verifies exchange & engine flatness. Explicit only."""
        db.execute('BEGIN IMMEDIATE')
        try:
            s=cls.read(db)
            if s['armed'] or s['active'] or s['halt'] not in (LOSS_HALT,FUNDS_HALT): raise RuntimeError('Only a sizing shutdown can be manually reset')
            cash=money(cash); base=base_for(cash)
            if not can_fund(base,cash): raise RuntimeError('Insufficient cash for new cycle')
            db.execute('INSERT INTO v19_reactivations VALUES(?,?,?,?)',(time.time_ns(),s['halt'],str(cash),base))
            s.update(cycle_base=base,loss_streak=0,halt=None,armed=True,manual_reactivations=s['manual_reactivations']+1)
            cls.write(db,s); cls.read(db); db.execute('COMMIT'); return s
        except BaseException: db.execute('ROLLBACK'); raise
