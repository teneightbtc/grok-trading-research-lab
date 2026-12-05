import pandas as pd, numpy as np, json
from lib import *
SYMS=['BTCUSDT','ETHUSDT','SOLUSDT']
res=[]; series={}
def daily_eq(eq_series):
    return eq_series.resample('1D').last().ffill()
# ---------------- GRID (spot / perp) ----------------
def grid(sym, width=0.10, n=20, fee=0.001, lev=1.0, recenter='30D'):
    df=load(sym,'5m'); eq=1000.0; out=[]; ts=[]
    groups=df.groupby(pd.Grouper(freq=recenter))
    fills=0
    for _,g in groups:
        if len(g)==0: continue
        p0=g.o.iloc[0]; lv=p0*np.exp(np.linspace(np.log(1-width),np.log(1+width),n+1))
        per=eq*lev/n          # notional per slot
        cash=eq; qty=np.zeros(n); hold=np.zeros(n,bool)
        for k in range(n):
            if lv[k]>=p0:   # slot fully above price -> hold coin bought now
                q=per/p0; qty[k]=q; hold[k]=True; cash-=per*fee; fills+=1
        cost_basis=(qty*p0).sum()
        # account: equity = cash + sum(qty_held*(price - entry)) for perp-style; use pnl accounting
        entry=np.where(hold,p0,0.0)
        realized=0.0
        O=g.o.values;H=g.h.values;L=g.l.values;C=g.c.values;T=g.index
        for i in range(len(g)):
            segs=[L[i],H[i]] if C[i]>=O[i] else [H[i],L[i]]
            for sp in segs:
                if sp==L[i]:
                    m=(~hold)&(lv[:-1]>=sp)
                    for k in np.where(m)[0]:
                        qty[k]=per/lv[k]; entry[k]=lv[k]; hold[k]=True; realized-=per*fee; fills+=1
                else:
                    m=hold&(lv[1:]<=sp)
                    for k in np.where(m)[0]:
                        realized+=qty[k]*(lv[k+1]-entry[k]) - qty[k]*lv[k+1]*fee; hold[k]=False; qty[k]=0; entry[k]=0; fills+=1
            if i%12==11 or i==len(g)-1:
                unreal=(qty*(C[i]-entry)).sum()
                cur=cash+realized+unreal+(eq-cash)*0  # cash already eq minus initial fees
                cur=eq-( (eq-cash) ) + realized + unreal
                if cur<=0: return pd.Series(out+[0.0],index=ts+[T[i]]), fills
                out.append(cur); ts.append(T[i])
        # recenter: close everything
        unreal=(qty*(C[-1]-entry)).sum(); closefee=(qty*C[-1]).sum()*fee
        eq=cash+realized+unreal-closefee
        if eq<=0: break
    return pd.Series(out,index=ts), fills
for sym in ['BTCUSDT','ETHUSDT','SOLUSDT']:
    for (lev,fee,lbl) in [(1,0.001,'spot 0.10% fee'),(3,0.0002,'perp 3x maker 0.02%'),(5,0.0002,'perp 5x maker 0.02%')]:
        s,f=grid(sym,lev=lev,fee=fee); e=daily_eq(s); nm=f'Grid {sym[:-4]} ±10% 20 lv, {lbl}'
        d=stats(e,nm); d['fills']=f; res.append(d); series[nm]=e; print(d,flush=True)
# tight grid BTC
s,f=grid('BTCUSDT',width=0.03,n=30,fee=0.0002,lev=5); e=daily_eq(s); nm='Grid BTC ±3% 30 lv, perp 5x maker 0.02%'; d=stats(e,nm); d['fills']=f; res.append(d); series[nm]=e; print(d,flush=True)
# ---------------- VOLUME-SPIKE quick in/out (5m) ----------------
def volspike(mode='momentum', mult=5, thr=0.004, hold=6, lev=3, fee=0.0005):
    eqs=[]
    for sym in SYMS:
        df=load(sym,'5m').copy()
        df['qv']=df.v*df.c; med=df.qv.rolling(288).median().shift(1)
        ret=df.c/df.o-1
        sig=(df.qv>mult*med)&(ret.abs()>thr)
        C=df.c.values; S=sig.values; R=ret.values
        eq=1000/3; curve=np.full(len(df),np.nan); i=0; n=0; wins=0; gross=0
        while i<len(df):
            if S[i] and i+hold<len(df):
                d=np.sign(R[i]) * (1 if mode=='momentum' else -1)
                r=d*(C[i+hold]/C[i]-1)
                pnl=eq*lev*(r-2*fee); gross+=eq*lev*r
                eq+=pnl; n+=1; wins+= r-2*fee>0
                curve[i:i+hold+1]=eq; i+=hold+1
                if eq<=0: eq=0; curve[i:]=0; break
            else:
                curve[i]=eq; i+=1
        eqs.append(pd.Series(curve,index=df.index).ffill())
        print(sym,mode,'trades',n,'winrate',round(wins/max(n,1),3),'gross$',round(gross,1),flush=True)
    tot=sum(eqs); return daily_eq(tot)
for mode in ['momentum','fade']:
    for fee,lbl in [(0.0005,'taker 0.05%'),(0.0,'zero fees')]:
        e=volspike(mode,fee=fee); nm=f'Volume-spike {mode} 5m in / 30m out, 3x, {lbl}'; d=stats(e,nm); res.append(d); series[nm]=e; print(d,flush=True)
pd.DataFrame(res).to_csv('res_intraday.csv',index=False); pd.DataFrame(series).to_pickle('series_intraday.pkl')
