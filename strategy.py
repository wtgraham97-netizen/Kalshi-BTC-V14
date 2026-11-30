"""Immutable per-repository settings; all prices are outcome-side dollars."""
from decimal import Decimal as D, ROUND_CEILING
from pathlib import Path
import json
NAME = json.loads(Path(__file__).with_name('strategy.json').read_text())['strategy']
if NAME not in ('BTC','ETH'): raise RuntimeError('Invalid strategy')
SERIES = 'KX'+NAME+'15M'
BASE_QTY = 0  # BTC V15: calculate from available cash
LOSS_LIMIT = 8
MULTIPLIERS = (1, 2, 4, 8, 1, 2, 4, 8)
UP_THRESHOLD = D("26")
RECOVERY_DIVISOR = D("13")
FEE_MULTIPLIER = D("1")
TAKER_RATE = D(".07")
MAKER_RATE = D(".0175")

def base_for(cash):
    cash = D(str(cash))
    if not cash.is_finite() or cash < 0: raise ValueError('Invalid cash')
    return int(cash // UP_THRESHOLD)

TRIGGER = D('.80')
MAX_ENTRY = D('.82') if NAME=='BTC' else D('.20')
STOP = D('.70') if NAME=='BTC' else D('.005')
TP = D('.96') if NAME=='BTC' else D('.50')
SLIPPAGE_CENTS = 10 if NAME=='BTC' else 0
EXIT_FLOOR = D('.60') if NAME=='BTC' else D('.001')
MIN_SECONDS_LEFT=35
ENTRY_SECONDS=30
# Upper bound at the 82c limit, rounded up per whole contract to cents.
# At standard quadratic rate, premium + fee increases throughout [0,.82].
# Conservative relative to the exchange's per-order fee rounding accumulator.
FEE_RESERVE=(TAKER_RATE*FEE_MULTIPLIER*MAX_ENTRY*(1-MAX_ENTRY)).quantize(D('.01'),rounding=ROUND_CEILING)
UNIT_DEBIT=MAX_ENTRY+FEE_RESERVE
DOWN_THRESHOLD=UNIT_DEBIT*sum(MULTIPLIERS)

def validate_fee_metadata(series):
    if series.get('ticker') != SERIES or series.get('fee_type') != 'quadratic' or D(str(series.get('fee_multiplier'))) != FEE_MULTIPLIER:
        raise RuntimeError('Unexpected series fee schedule: review before trading')

def minimum_funding(base):
    if type(base) is not int or base<0: raise ValueError('Invalid base')
    return DOWN_THRESHOLD*base

def post_win_sizing(cash, high_water, peak_base):
    cash, high_water = D(str(cash)), D(str(high_water))
    if not cash.is_finite() or cash < 0 or not high_water.is_finite() or high_water < 0 or type(peak_base) is not int or peak_base < 0:
        raise ValueError('Invalid sizing inputs')
    if cash > high_water:
        base = base_for(cash)
        return base, cash, base
    return min(peak_base, int(cash // RECOVERY_DIVISOR)), high_water, peak_base

ARM='AUTHORIZE_V14_'+NAME+'_REAL_MONEY'

def qty_for(streak, base=BASE_QTY):
    if type(streak) is not int or not 0<=streak<=LOSS_LIMIT: raise ValueError('Invalid loss streak')
    if type(base) is not int or base<0: raise ValueError('Invalid base')
    return base*MULTIPLIERS[streak] if streak<LOSS_LIMIT else 0

def next_streak(streak, net):
    if type(streak) is not int or not 0<=streak<=LOSS_LIMIT: raise ValueError('Invalid streak')
    net=D(str(net))
    if not net.is_finite(): raise ValueError('Invalid P&L')
    if net<0: return min(streak+1,LOSS_LIMIT)
    if net>0: return 0
    return streak

def signal_side(snap, name=NAME):
    for side in ('yes','no'):
        q=getattr(snap,side)
        if q.bid is not None and q.bid>=TRIGGER:
            return side if name=='BTC' else ('no' if side=='yes' else 'yes')
    return None
