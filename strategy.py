"""Immutable per-repository settings; all prices are outcome-side dollars."""
from decimal import Decimal as D, ROUND_CEILING
from pathlib import Path
import json
NAME = json.loads(Path(__file__).with_name('strategy.json').read_text())['strategy']
if NAME not in ('BTC','ETH'): raise RuntimeError('Invalid strategy')
SERIES = 'KX'+NAME+'15M'
FEE_MULTIPLIER = D('1')
TAKER_RATE = D('.07')
MAKER_RATE = D('.0175')
ALLOCATION = D('.05')

TRIGGER = D('.80')
MAX_ENTRY = D('.82') if NAME=='BTC' else D('.20')
STOP = D('.70') if NAME=='BTC' else D('.005')
TP = D('.999') if NAME=='BTC' else D('.50')
SLIPPAGE_CENTS = 10 if NAME=='BTC' else 0
EXIT_FLOOR = D('.60') if NAME=='BTC' else D('.001')
MIN_SECONDS_LEFT=35
ENTRY_SECONDS=30
# Upper bound at the 82c limit, rounded up per whole contract to cents.
# At standard quadratic rate, premium + fee increases throughout [0,.82].
# Conservative relative to the exchange's per-order fee rounding accumulator.
FEE_RESERVE=(TAKER_RATE*FEE_MULTIPLIER*MAX_ENTRY*(1-MAX_ENTRY)).quantize(D('.01'),rounding=ROUND_CEILING)
UNIT_DEBIT=MAX_ENTRY+FEE_RESERVE
def validate_fee_metadata(series):
    if series.get('ticker') != SERIES or series.get('fee_type') != 'quadratic' or D(str(series.get('fee_multiplier'))) != FEE_MULTIPLIER:
        raise RuntimeError('Unexpected series fee schedule: review before trading')

ARM='AUTHORIZE_V18_BTC_REAL_MONEY'

def signal_side(snap, name=NAME):
    for side in ('yes','no'):
        q=getattr(snap,side)
        if q.bid is not None and q.bid>=TRIGGER:
            return side if name=='BTC' else ('no' if side=='yes' else 'yes')
    return None
