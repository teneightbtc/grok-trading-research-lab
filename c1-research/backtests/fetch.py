import requests, time, json, pandas as pd, sys
S=requests.Session(); S.headers['User-Agent']='Mozilla/5.0'
END=int(pd.Timestamp('2026-11-01T00:00Z').timestamp()*1000)
START=int(pd.Timestamp('2024-11-01T00:00Z').timestamp()*1000)
def klines(sym, iv, base='https://data-api.binance.vision/api/v3/klines'):
    out=[]; t=START
    while t<END:
        r=S.get(base,params=dict(symbol=sym,interval=iv,startTime=t,endTime=END-1,limit=1000),timeout=30).json()
        if not r: break
        out+=r; t=r[-1][0]+1; time.sleep(0.15)
    df=pd.DataFrame(out,columns='ot o h l c v ct qv n tbv tqv x'.split()).iloc[:,:6]
    for k in 'ohlcv': df[k]=df[k].astype(float)
    df['ot']=pd.to_datetime(df.ot,unit='ms',utc=True)
    df.to_pickle(f'{sym}_{iv}.pkl'); print(sym,iv,len(df),flush=True)
def funding(sym):
    out=[]; t=START
    while t<END:
        r=S.get('https://fapi.binance.com/fapi/v1/fundingRate',params=dict(symbol=sym,startTime=t,endTime=END-1,limit=1000),timeout=30).json()
        if not r: break
        out+=r; t=r[-1]['fundingTime']+1; time.sleep(0.3)
    df=pd.DataFrame(out); df['fundingRate']=df.fundingRate.astype(float); df['t']=pd.to_datetime(df.fundingTime,unit='ms',utc=True)
    df[['t','fundingRate']].to_pickle(f'{sym}_funding.pkl'); print(sym,'funding',len(df),flush=True)
for s in ['BTCUSDT','ETHUSDT','SOLUSDT']: funding(s)
for s in ['BTCUSDT','ETHUSDT','SOLUSDT']:
    klines(s,'1d'); klines(s,'1h'); klines(s,'5m')
