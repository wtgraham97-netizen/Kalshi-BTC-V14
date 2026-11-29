"""Read-only exchange account check, used by local control arm. No write methods called."""
import os
from kalshi_api_helpers import API,PilotError
from kalshi_bot import number

def verify_flat(api=None):
    api=api or API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
    orders=api.open_orders(); positions=api.positions()
    if orders.get('cursor') or positions.get('cursor') or not isinstance(orders.get('orders'),list) or not isinstance(positions.get('market_positions'),list):
        raise PilotError('Cannot verify entire account: incomplete response')
    active=[p for p in positions['market_positions'] if number(p['position_fp'])!=0]
    if orders['orders'] or active: raise PilotError('Account is not flat: cancel entry orders and reconcile positions before arming')
    print('READ-ONLY PREFLIGHT: no resting ordinary orders; no open market positions. Verify conditional exit orders in Kalshi Pro separately.',flush=True)
    return True

def verify_series_flat(api=None):
    from kalshi_api_helpers import assert_no_btc_orders_or_positions
    api=api or API(os.environ.get('KALSHI_API_KEY_ID',''),os.environ.get('KALSHI_PRIVATE_KEY_PEM',''))
    assert_no_btc_orders_or_positions(api)
    print('READ-ONLY PREFLIGHT: this strategy series has no resting ordinary orders or open positions. Verify conditional exits separately.',flush=True)
    return True

if __name__=='__main__': verify_flat()
