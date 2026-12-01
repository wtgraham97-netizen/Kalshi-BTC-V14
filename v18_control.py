"""V18 durable control layer. No exchange-write methods. Migration is explicit and requires an authenticated flatness verifier; no migration on import."""
from contextlib import contextmanager
from decimal import Decimal as D, ROUND_CEILING
from pathlib import Path
import fcntl, json, sqlite3, time

VERSION=18
TRIGGER=D('.80'); MAX_ENTRY=D('.82'); TAKE_PROFIT=D('.999'); STOP=D('.70')
ALLOCATION=D('.05')
FEE_RESERVE=(D('.07')*MAX_ENTRY*(1-MAX_ENTRY)).quantize(D('.01'),rounding=ROUND_CEILING)
UNIT_DEBIT=MAX_ENTRY+FEE_RESERVE

def money(x, *, negative=False):
    v=D(str(x))
    if not v.is_finite() or (v<0 and not negative): raise ValueError('Invalid monetary value')
    return v

def target_qty(equity):
    return int((money(equity)*ALLOCATION)//MAX_ENTRY)

def affordable_qty(peak_qty, cash):
    if type(peak_qty) is not int or peak_qty<0: raise ValueError('Invalid peak quantity')
    return min(peak_qty,int(money(cash)//UNIT_DEBIT))

class Control:
    def __init__(self,path):
        self.path=Path(path)
    @contextmanager
    def locked(self):
        # Same file lock as V17.5; do not open the database concurrently without it.
        with self.path.with_suffix('.lock').open('a+') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            db=sqlite3.connect(self.path.resolve().as_uri()+'?mode=rw',uri=True,isolation_level=None,timeout=10)
            try:
                db.execute('PRAGMA synchronous=FULL')
                yield db
            finally: db.close()
    @staticmethod
    def raw(db):
        row=db.execute('SELECT body FROM control WHERE id=1').fetchone()
        if row is None: raise RuntimeError('Missing control')
        s=json.loads(row[0])
        if s.get('strategy')!='BTC': raise RuntimeError('Not BTC control')
        return s
    @staticmethod
    def write(db,s):
        if db.execute('UPDATE control SET body=? WHERE id=1',(json.dumps(s),)).rowcount!=1: raise RuntimeError('Missing control')
    @classmethod
    def read(cls,db):
        s=cls.raw(db)
        if s.get('sizing_version')!=VERSION: raise RuntimeError('V18 migration required')
        high=money(s['high_water']); equity=money(s['realized_equity'],negative=True); start=money(s['starting_equity'])
        if high<start or high<equity or s['peak_qty']!=target_qty(high): raise RuntimeError('Invalid high-water state')
        if s['completed']['BTC']!=s['historical_count']+s['v18_count']: raise RuntimeError('Lifetime count mismatch')
        if money(s['v18_net'],negative=True)+start!=equity: raise RuntimeError('V18 equity mismatch')
        if s['v18_count']!=s['v18_wins']+s['v18_losses']+s['v18_breakeven']: raise RuntimeError('V18 result counts mismatch')
        if type(s['armed']) is not bool or len(s['active'])>1 or (s['armed'] and s['halt']): raise RuntimeError('Invalid control state')
        return s
    def status(self):
        with self.locked() as db: return self.read(db)
    def migrate(self,engine,verify_flat,equity_reader):
        """One-time, transactional reset. Caller must verify ALL ordinary and
        conditional orders/positions flat, fee schedule, and actual equity.
        The verifier returns True only after those checks. No implicit reset.
        """
        with self.locked() as db:
            old=self.raw(db)
            if old.get('sizing_version')==VERSION:
                self.read(db); return False
            if old.get('sizing_version')!=175: raise RuntimeError('Expected V17.5 source schema')
            if old.get('armed') is not False or old.get('active')!={}: raise RuntimeError('Pause and reconcile first')
            if not engine or engine.get('phase')!='IDLE' or engine.get('position') is not None: raise RuntimeError('Engine not idle/flat')
            n=db.execute('SELECT count(*) FROM results').fetchone()[0]
            if old.get('completed')!={'BTC':n} or engine.get('completed_markets')!=n: raise RuntimeError('Lifetime result count mismatch')
            if db.execute("SELECT 1 FROM results WHERE strategy!='BTC' LIMIT 1").fetchone(): raise RuntimeError('Foreign result')
            if verify_flat() is not True: raise RuntimeError('Exchange flatness not confirmed')
            equity=money(equity_reader())
            backup=self.path.with_name(self.path.stem+'.pre_v18_'+str(time.time_ns())+'.sqlite3')
            dest=sqlite3.connect(backup)
            try: db.backup(dest)
            finally: dest.close()
            # Keep lifetime result rows, market deduplication and completed counter.
            # Old sizing, high-water, loss/recovery and halt state remain in backup only.
            s={'strategy':'BTC','sizing_version':VERSION,'armed':False,'halt':None,'active':{},
               'seen':old['seen'],'completed':old['completed'],'historical_count':n,
               'migration_at_ns':time.time_ns(),'migration_backup':str(backup),
               'starting_equity':str(equity),'realized_equity':str(equity),'high_water':str(equity),
               'peak_qty':target_qty(equity),'v18_count':0,'v18_net':'0','v18_wins':0,'v18_losses':0,'v18_breakeven':0}
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute('CREATE TABLE v18_results (cid TEXT PRIMARY KEY REFERENCES results(cid), qty TEXT NOT NULL, net TEXT NOT NULL, equity TEXT NOT NULL, high_water TEXT NOT NULL, peak_qty INTEGER NOT NULL)')
                self.write(db,s); self.read(db)
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK'); raise
            return True
    def reserve(self,cid,ticker,cash):
        """Only a local intent; no API writes. Use fresh available buying power."""
        with self.locked() as db:
            s=self.read(db)
            if not s['armed'] or s['halt'] or s['active'] or ticker in s['seen']['BTC']: return 0
            if db.execute('SELECT 1 FROM results WHERE cid=?',(cid,)).fetchone(): raise RuntimeError('Duplicate CID')
            q=affordable_qty(s['peak_qty'],cash)
            if not q: return 0 # no loss streak or insufficient-cash permanent latch
            s['active']['BTC']={'cid':cid,'ticker':ticker,'qty':q,'reserved':str(q*UNIT_DEBIT),'status':'intent'}
            s['seen']['BTC']=(s['seen']['BTC']+[ticker])[-4096:]
            self.write(db,s); return q
    def release_unfilled(self,cid,verified_zero):
        with self.locked() as db:
            s=self.read(db); a=s['active'].get('BTC')
            if verified_zero is not True or not a or a['cid']!=cid: raise RuntimeError('Unfilled status not verified')
            del s['active']['BTC']; self.write(db,s)
    def finish(self,cid,ticker,net,filled_qty,verified_flat):
        net=money(net,negative=True); q=money(filled_qty)
        if q<=0 or verified_flat is not True: raise RuntimeError('Cannot book unverified exit')
        with self.locked() as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                s=self.read(db)
                prior=db.execute('SELECT r.ticker,r.net,v.qty FROM results r LEFT JOIN v18_results v ON r.cid=v.cid WHERE r.cid=?',(cid,)).fetchone()
                if prior:
                    if prior[2] is None or (prior[0],D(prior[1]),D(prior[2]))!=(ticker,net,q): raise RuntimeError('Conflicting or pre-V18 result')
                    db.execute('COMMIT'); return False
                a=s['active'].get('BTC')
                if not a or (a['cid'],a['ticker'])!=(cid,ticker) or q>a['qty']: raise RuntimeError('Invalid reservation/fill')
                equity=money(s['realized_equity'],negative=True)+net
                high=max(money(s['high_water']),equity)
                s.update(realized_equity=str(equity),high_water=str(high),peak_qty=target_qty(high),v18_net=str(money(s['v18_net'],negative=True)+net))
                s['v18_count']+=1; s['completed']['BTC']+=1; s['v18_wins' if net>0 else 'v18_losses' if net<0 else 'v18_breakeven']+=1
                del s['active']['BTC']
                db.execute('INSERT INTO results(cid,strategy,ticker,net,streak) VALUES(?,?,?,?,0)',(cid,'BTC',ticker,str(net)))
                db.execute('INSERT INTO v18_results VALUES(?,?,?,?,?,?)',(cid,str(q),str(net),str(equity),str(high),s['peak_qty']))
                self.write(db,s); self.read(db); db.execute('COMMIT'); return True
            except BaseException:
                db.execute('ROLLBACK'); raise
    def halt(self,reason):
        if not reason: raise ValueError('Missing safety reason')
        with self.locked() as db:
            s=self.read(db); s['armed']=False; s['halt']=s['halt'] or str(reason); self.write(db,s)

# No production arming or trading command exists in this candidate.
