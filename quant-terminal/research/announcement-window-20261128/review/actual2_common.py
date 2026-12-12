"""Bounded independent review utilities; no production strategy imports."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[3]
BOOKS='https://clob.polymarket.com/books'

def require(ok,message):
    if not ok:raise ValueError(message)

def sha(raw):return hashlib.sha256(raw).hexdigest()
def encoded(value):return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def ms(stamp):
    require(isinstance(stamp,dict) and all(type(stamp.get(k)) is int and stamp[k]>=0 for k in ('wall_ns','monotonic_ns')),'missing original clock pair')
    return stamp['wall_ns']//1000000

def clocks(received,recorded,requested=None):
    for stamp in (received,recorded)+((requested,) if requested else ()):ms(stamp)
    pairs=[(received,recorded)]+([(requested,received)] if requested else [])
    for a,b in pairs:
        wall=b['wall_ns']-a['wall_ns'];mono=b['monotonic_ns']-a['monotonic_ns']
        require(min(wall,mono)>=0 and abs(wall-mono)<=250000000,'network clock/append discontinuity')

def number(value):
    result=Decimal(str(value));require(result.is_finite(),'nonfinite number');return result

def decode(raw):
    def pairs(items):
        out={}
        for key,value in items:require(key not in out,'duplicate JSON key');out[key]=value
        return out
    def bad(_):raise ValueError('nonfinite JSON literal')
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=bad)

def read_response(path,inspection,row):
    r=row['value'];ref=r['body_ref'];require(inspection['blobs'].get(ref['sha256'])==ref,'blob roster differs')
    require(ref['path']=='blobs/'+ref['sha256']+'.bin' and 0<=ref['bytes']<=16000000,'blob path/size bound')
    target=Path(path)/ref['path'];require(not target.is_symlink(),'blob symlink')
    with target.open('rb') as f:raw=f.read(ref['bytes']+1)
    require(len(raw)==ref['bytes'] and sha(raw)==ref['sha256']==r['body_sha256'],'raw body hash differs')
    clocks(r['received_at'],row['recorded_at'],r['requested_at'])
    return {'receipt':{k:v for k,v in r.items() if k!='body_ref'},'body':raw,'sequence':row['sequence'],
        'recorded_at':row['recorded_at'],'available_ms':ms(row['recorded_at'])+1}

def successful(response,url,method='GET'):
    r=response['receipt'];require(r.get('url')==url and r.get('method')==method and r.get('read_only') is True,'HTTP route differs')
    require(r.get('status')==200 and not r.get('error'),'unsuccessful original HTTP response')
    require(sha(response['body'])==r['body_sha256'],'raw response digest mismatch')
    clocks(r['received_at'],response['recorded_at'],r['requested_at'])
    return ms(r['received_at'])

def body_levels(rows,reverse):
    require(isinstance(rows,list) and len(rows)<=2000,'book level bound')
    values={}
    for row in rows:
        p,q=number(row['price']),number(row['size'])
        require(0<p<1 and q>=0 and p not in values,'bad/duplicate depth level');values[p]=q
    return [[str(p),str(q)] for p,q in sorted(values.items(),reverse=reverse) if q]
