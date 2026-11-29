"""Shared Kalshi API authentication, order and BRTI feed helpers.

NOTE: Import only; this file contains NO trading session or autonomous trading loop.
"""
from __future__ import annotations
import argparse
import base64
import json
import os
import sys
import time
import uuid
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote
import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding as pad
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from kalshi_bot import (Configuration, KalshiPublic, CoinbaseProxy, KalshiBRTI,
                        number, favorable, valid_price_tick)

HOST = 'https://external-api.kalshi.com/trade-api/v2'
from strategy import SERIES, TRIGGER, MAX_ENTRY, STOP, TP
ONE = Decimal('1')

class PilotError(RuntimeError):
    pass


def book_side(outcome: str, buying: bool) -> str:
    if outcome not in ('yes','no'):
        raise ValueError('Invalid outcome')
    return 'bid' if (outcome == 'yes') == buying else 'ask'


def yes_price(outcome: str, outcome_price: Decimal) -> Decimal:
    if outcome not in ('yes','no') or not 0 < outcome_price < 1:
        raise ValueError('Invalid price/outcome')
    return outcome_price if outcome == 'yes' else ONE - outcome_price


def price_str(p: Decimal) -> str:
    return f'{p:.4f}'


def window(cfg: Configuration, remain: float) -> Decimal | None:
    if 0 < remain <= cfg.late_entry_max_remaining_seconds:
        return number(cfg.late_min_btc_distance_pct)
    if cfg.late_entry_max_remaining_seconds < remain <= cfg.early_entry_max_remaining_seconds:
        return number(cfg.early_min_btc_distance_pct)
    return None


class API:
    def __init__(self, key_id: str, pem: str, session=None):
        if not key_id or not pem:
            raise PilotError('Missing API credentials in Railway variables')
        if '\\n' in pem and '\n' not in pem:
            pem = pem.replace('\\n','\n')
        try:
            self.key = serialization.load_pem_private_key(pem.encode(), password=None)
        except (ValueError, TypeError):
            raise PilotError('Private key cannot be decoded') from None
        self.key_id = key_id
        self.session = session or requests.Session()

    def signed_headers(self, method: str, path: str) -> dict:
        stamp = str(round(time.time()*1000))
        signing = (stamp+method+'/trade-api/v2'+path.split('?',1)[0]).encode()
        if isinstance(self.key, Ed25519PrivateKey):
            sig = self.key.sign(signing)
        else:
            sig = self.key.sign(signing, pad.PSS(mgf=pad.MGF1(hashes.SHA256()),
                                                salt_length=pad.PSS.DIGEST_LENGTH), hashes.SHA256())
        return {'KALSHI-ACCESS-KEY':self.key_id,
                'KALSHI-ACCESS-TIMESTAMP':stamp,
                'KALSHI-ACCESS-SIGNATURE':base64.b64encode(sig).decode(),
                'Content-Type':'application/json'}

    def request(self, method: str, path: str, *, params=None, payload=None):
        if not path.startswith('/') or '..' in path:
            raise PilotError('Unsafe API path')
        try:
            r = self.session.request(method,HOST+path,params=params,json=payload,
                                      headers=self.signed_headers(method,path),
                                      timeout=7,allow_redirects=False)
        except requests.RequestException:
            raise PilotError(f'{method} {path} NETWORK FAILURE — inspect Kalshi Pro now') from None
        if not 200 <= r.status_code < 300:
            raise PilotError(f'{method} {path} HTTP {r.status_code} — inspect account')
        try:
            return r.json()
        except ValueError:
            raise PilotError(f'{method} {path}: unexpected response') from None

    def balance(self): return self.request('GET','/portfolio/balance')
    def open_orders(self): return self.request('GET','/portfolio/orders',params={'status':'resting','limit':100})
    def positions(self): return self.request('GET','/portfolio/positions',params={'count_filter':'position','limit':100})
    def order(self,oid): return self.request('GET','/portfolio/orders/'+quote(oid,safe='')).get('order',{})
    def cancel(self,oid,ticker):
        return self.request('DELETE','/portfolio/events/orders/'+quote(oid,safe=''),
                            params={'market_ticker':ticker})

    def submit(self,ticker:str,outcome:str,buying:bool,outcome_price:Decimal,
               tif:str, *, expiry:int|None=None, reduce_only:bool=False):
        req={'ticker':ticker,'client_order_id':str(uuid.uuid4()),
             'side':book_side(outcome,buying),'count':'1.00',
             'price':price_str(yes_price(outcome,outcome_price)),
             'time_in_force':tif,'self_trade_prevention_type':'taker_at_cross',
             'post_only':False,'cancel_order_on_pause':True,'reduce_only':reduce_only}
        if expiry is not None:
            if tif != 'good_till_canceled':
                raise PilotError('Expiration requires good_till_canceled')
            req['expiration_time']=expiry
        if reduce_only and tif!='immediate_or_cancel':
            raise PilotError('Reduce-only requires IOC')
        return self.request('POST','/portfolio/events/orders',payload=req)


def assert_no_btc_orders_or_positions(api: API):
    orders, positions = api.open_orders(),api.positions()
    if orders.get('cursor') or positions.get('cursor') or not isinstance(orders.get('orders'),list) or not isinstance(positions.get('market_positions'),list):
        raise PilotError('Account orders/positions incomplete; cannot verify flat')
    if any(str(o.get('ticker','')).startswith(SERIES+'-') for o in orders.get('orders',[])):
        raise PilotError(SERIES+' resting orders already exist; refusing to enter')
    if any(str(p.get('ticker','')).startswith(SERIES+'-') and
           number(p['position_fp']) != 0 for p in positions.get('market_positions',[])):
        raise PilotError(SERIES+' positions already exist; refusing to enter')


def current_qty(api: API,ticker:str,outcome:str) -> Decimal:
    resp=api.request('GET','/portfolio/positions',
                     params={'ticker':ticker,'count_filter':'position','limit':100})
    if resp.get('cursor'):
        raise PilotError('Position query incomplete')
    positions=[p for p in resp.get('market_positions',[]) if p.get('ticker')==ticker]
    if not positions:
        return Decimal('0')
    signed=number(positions[0]['position_fp'])
    # Account in positions is YES-positive, NO-negative.
    expected = signed if outcome=='yes' else -signed
    if expected < 0 or expected > ONE:
        raise PilotError('Unexpected net position; manual reconciliation required')
    return expected


def canceled_or_filled(api:API, oid:str,ticker:str, *, tries=4) -> bool:
    for _ in range(tries):
        order=api.order(oid)
        if order.get('status') in ('canceled','executed'):
            return True
        time.sleep(.6)
    return False


def tick_ok(snap,outcome):
    # Ask price 99.5c must be valid, and stop price used for detection.
    return all(valid_price_tick(yes_price(outcome,p),snap.price_ranges)
               for p in (MAX_ENTRY,STOP,TP))


def marker(path:Path, **record):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as f:
        json.dump(record,f,indent=2)


def get_btc_feed(args, api):
    if args.allow_proxy:
        print('WARNING: Coinbase is not the Kalshi settlement benchmark.',flush=True)
        return CoinbaseProxy()
    pem=os.environ['KALSHI_PRIVATE_KEY_PEM'].replace('\\n','\n')
    keyfile=Path('/tmp/kalshi_live_v6_brti_key.pem')
    keyfile.write_text(pem)
    keyfile.chmod(0o600)
    feed=KalshiBRTI(os.environ['KALSHI_API_KEY_ID'],str(keyfile))
    feed.start()
    return feed

