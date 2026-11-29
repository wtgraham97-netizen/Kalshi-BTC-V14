"""Immutable per-repository settings; all prices are outcome-side dollars."""
from decimal import Decimal as D
from pathlib import Path
import json
NAME = json.loads(Path(__file__).with_name('strategy.json').read_text())['strategy']
if NAME not in ('BTC','ETH'): raise RuntimeError('Invalid strategy')
SERIES = 'KX'+NAME+'15M'
BASE_QTY = 2 if NAME=='BTC' else 1
TRIGGER = D('.80')
MAX_ENTRY = D('.80') if NAME=='BTC' else D('.20')
STOP = D('.70') if NAME=='BTC' else D('.005')
TP = D('.95') if NAME=='BTC' else D('.50')
SLIPPAGE_CENTS = 10 if NAME=='BTC' else 0
EXIT_FLOOR = D('.60') if NAME=='BTC' else D('.001')
MIN_SECONDS_LEFT=35
ENTRY_SECONDS=30
FEE_RESERVE=D('.07')  # conservative per contract reserve for entry only
ARM='AUTHORIZE_V14_'+NAME+'_REAL_MONEY'

def qty_for(streak, base=BASE_QTY):
    if type(streak) is not int or not 0<=streak<=7: raise ValueError('Invalid loss streak')
    return base*2**streak if streak<7 else 0

def next_streak(streak, net):
    if type(streak) is not int or not 0<=streak<=7: raise ValueError('Invalid streak')
    net=D(str(net))
    if not net.is_finite(): raise ValueError('Invalid P&L')
    if net<0: return min(streak+1,7)
    if net>0: return 0
    return streak

def signal_side(snap, name=NAME):
    for side in ('yes','no'):
        q=getattr(snap,side)
        if q.bid is not None and q.bid>=TRIGGER:
            return side if name=='BTC' else ('no' if side=='yes' else 'yes')
    return None
