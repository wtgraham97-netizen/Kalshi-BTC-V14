"""Single shared PostgreSQL control plane. No in-memory live fallback.
Session-level advisory lock serializes entry submission and result recording.
Durable intent precedes exchange write; unknown intent blocks both strategies.
"""
from contextlib import contextmanager
from decimal import Decimal as D
import json, os
from strategy import qty_for,next_streak
LOCK=14002819
KEY='v14_pair_1'
BASE={'BTC':2,'ETH':1}

def initial():
    return {'armed':False,'halt':None,'streak':{'BTC':0,'ETH':0},'active':{},'seen':{'BTC':[],'ETH':[]},'completed':{'BTC':0,'ETH':0}}

def permission(s,name):
    return bool(s['armed'] and not s['halt'] and name not in s['active'] and s['streak'][name]<7 and not any(x['status']=='intent' for x in s['active'].values()))

def reserve(s,name,cid,ticker,cash,price,fee):
    if not permission(s,name) or ticker in s['seen'][name]: return 0
    q=qty_for(s['streak'][name], BASE[name])
    # Subtract other's full reservation, even when exchange cash already reflects it.
    # Deliberately conservative; skip rather than change ladder quantity.
    other=sum((D(x['reserved']) for x in s['active'].values()),D(0))
    debit=D(q)*(D(price)+D(fee))
    if D(cash)-other<debit: return 0
    s['active'][name]={'cid':cid,'ticker':ticker,'qty':q,'reserved':str(debit),'status':'intent'}
    s['seen'][name]=(s['seen'][name]+[ticker])[-4096:]
    return q

def apply_result(s,name,cid,net):
    a=s['active'].get(name)
    if not a or a['cid']!=cid: raise RuntimeError('Missing matching shared entry reservation')
    s['streak'][name]=next_streak(s['streak'][name],net)
    s['completed'][name]+=1
    del s['active'][name]
    if s['streak'][name]>=7 and not s['halt']:
        s['halt']=name+' reached seven consecutive realized net losses'
        s['armed']=False
    return s['streak'][name]

class Control:
    def __init__(self,url=None):
        self.url=url or os.environ.get('V14_DATABASE_URL')
        if not self.url: raise RuntimeError('V14_DATABASE_URL missing')
    @contextmanager
    def lock(self):
        import psycopg
        with psycopg.connect(self.url,connect_timeout=5,autocommit=True,options='-c statement_timeout=10000 -c lock_timeout=10000') as c:
            c.execute('SELECT pg_advisory_lock(%s)',(LOCK,))
            try: yield Locked(c)
            finally: c.execute('SELECT pg_advisory_unlock(%s)',(LOCK,))
    def status(self):
        # Committed snapshot; no need to block on the peer's network write.
        import psycopg
        with psycopg.connect(self.url,connect_timeout=5,autocommit=True,options='-c statement_timeout=5000') as c:
            return Locked(c).read()
    def allowed(self,name):
        try: return permission(self.status(),name)
        except Exception: return False
    def drain(self):
        try:
            s=self.status(); return not s['armed'] or bool(s['halt']) or any(a['status']=='intent' for a in s['active'].values())
        except Exception: return True
    def finish(self,name,cid,ticker,net):
        with self.lock() as l: return l.finish(name,cid,ticker,net)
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
    def __init__(self,c): self.c=c
    def initialize(self):
        self.c.execute('CREATE TABLE IF NOT EXISTS v14_control (id text PRIMARY KEY, body jsonb NOT NULL)')
        self.c.execute('CREATE TABLE IF NOT EXISTS v14_results (cid text PRIMARY KEY, strategy text NOT NULL, ticker text NOT NULL, net numeric NOT NULL, streak integer NOT NULL, created_at timestamptz DEFAULT now())')
        self.c.execute('INSERT INTO v14_control VALUES (%s,%s::jsonb) ON CONFLICT DO NOTHING',(KEY,json.dumps(initial())))
    def read(self):
        row=self.c.execute('SELECT body FROM v14_control WHERE id=%s',(KEY,)).fetchone()
        if row is None: raise RuntimeError('Shared state missing; disarmed')
        return row[0]
    def write(self,s):
        q=self.c.execute('UPDATE v14_control SET body=%s::jsonb WHERE id=%s',(json.dumps(s),KEY))
        if q.rowcount!=1: raise RuntimeError('Shared state missing')
    def reserve(self,name,cid,ticker,cash,price,fee):
        s=self.read(); q=reserve(s,name,cid,ticker,cash,price,fee)
        if q: self.write(s)  # autocommit while advisory lock remains held
        return q
    def accept(self,name,cid):
        s=self.read(); a=s['active'].get(name)
        if not a or a['cid']!=cid: raise RuntimeError('Reservation mismatch')
        a['status']='accepted'; self.write(s)
    def finish(self,name,cid,ticker,net):
        # Exactly-once ledger and streak transition in same transaction.
        with self.c.transaction():
            prior=self.c.execute('SELECT strategy,ticker,net,streak FROM v14_results WHERE cid=%s',(cid,)).fetchone()
            if prior:
                if prior[:3]!=(name,ticker,D(net)): raise RuntimeError('Conflicting duplicate trade result')
                return prior[3]
            s=self.read(); n=apply_result(s,name,cid,net)
            self.c.execute('INSERT INTO v14_results(cid,strategy,ticker,net,streak) VALUES(%s,%s,%s,%s,%s)',(cid,name,ticker,D(net),n))
            self.write(s)
            return n

if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(); p.add_argument('action',choices=['init','status','arm','halt','results']); p.add_argument('--confirm',default=''); a=p.parse_args()
    c=Control()
    with c.lock() as l:
        if a.action=='init': l.initialize()
        elif a.action=='arm':
            if a.confirm!='V13_FLAT_AND_STOPPED': raise SystemExit('Verify V13 stopped, account flat, both new services configured; explicit confirmation required')
            s=l.read()
            if s['halt'] or s['active']: raise SystemExit('Cannot arm latched or active control. Manual reconciliation required.')
            from preflight import verify_flat
            verify_flat()
            s['armed']=True; l.write(s)
        elif a.action=='halt':
            s=l.read(); s['armed']=False; s['halt']=s['halt'] or 'operator halt'; l.write(s)
        elif a.action=='results':
            print(l.c.execute('SELECT * FROM v14_results ORDER BY created_at').fetchall()); raise SystemExit(0)
        print(json.dumps(l.read(),indent=2))
