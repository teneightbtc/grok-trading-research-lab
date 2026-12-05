import pandas as pd, numpy as np, json
from lib import *
SYMS=['BTCUSDT','ETHUSDT','SOLUSDT']
D={s:load(s,'1d') for s in SYMS}
F={}
for s in SYMS:
    f=pd.read_pickle(f'{s}_funding.pkl'); f['d']=f.t.dt.floor('D'); F[s]=f.groupby('d').fundingRate.sum()
idx=D['BTCUSDT'].index
res=[]; series={}
# --- volatility table
vol=[]
for s in SYMS:
    c=D[s].c; r=c.pct_change().dropna()
    vol.append(dict(asset=s.replace('USDT',''),median_abs_daily_pct=round(r.abs().median()*100,2),mean_abs_daily_pct=round(r.abs().mean()*100,2),
        median_range_pct=round(((D[s].h-D[s].l)/D[s].o).median()*100,2),pct_days_abs_ge10=round((r.abs()>=0.10).mean()*100,1),
        lev_needed_capture_full_median_move=round(0.10/r.abs().median(),1)))
for s in ['SPY','QQQ']:
    y=pd.read_pickle(f'{s}_1d.pkl'); r=y.adj.pct_change().dropna()
    vol.append(dict(asset=s,median_abs_daily_pct=round(r.abs().median()*100,2),mean_abs_daily_pct=round(r.abs().mean()*100,2),
        median_range_pct=round(((y.h-y.l)/y.o).median()*100,2),pct_days_abs_ge10=round((r.abs()>=0.10).mean()*100,1),
        lev_needed_capture_full_median_move=round(0.10/r.abs().median(),1)))
# --- buy & hold
for s in SYMS:
    eq=1000*D[s].c/D[s].o.iloc[0]; res.append(stats(eq,f'Buy&hold {s[:-4]} 1x')); series[f'bh_{s[:-4]}']=eq
for s in ['SPY','QQQ']:
    y=pd.read_pickle(f'{s}_1d.pkl'); eq=1000*y.adj/y.adj.iloc[0]; eq.index=y.t; res.append(stats(eq,f'Buy&hold {s} 1x'))
# --- trend ensemble
LBS=[10,20,30,60,90]
def trend_pos(df, longshort=False):
    c=df.c; pos=pd.Series(0.0,index=c.index)
    for L in LBS:
        hi=c.rolling(L).max().shift(1); lo=c.rolling(L).min().shift(1); mid=(hi+lo)/2
        st=np.zeros(len(c)); cur=0
        for i in range(len(c)):
            if np.isnan(hi.iloc[i]): st[i]=0; continue
            if cur==0:
                if c.iloc[i]>=hi.iloc[i]: cur=1
                elif longshort and c.iloc[i]<=lo.iloc[i]: cur=-1
            elif cur==1 and c.iloc[i]<mid.iloc[i]: cur=0 if not (longshort and c.iloc[i]<=lo.iloc[i]) else -1
            elif cur==-1 and c.iloc[i]>mid.iloc[i]: cur=0 if not c.iloc[i]>=hi.iloc[i] else 1
            st[i]=cur
        pos+=st/len(LBS)
    rv=c.pct_change().rolling(30).std()*np.sqrt(365)
    scale=(0.25/rv).clip(upper=2.0).fillna(0)
    return (pos*scale)
def run_trend(lev, longshort=False, fee=0.0005):
    expos={s:trend_pos(D[s],longshort)/3 for s in SYMS}   # equal weight 3 assets
    eq=1000.0; out=[]; prev={s:0.0 for s in SYMS}; dead=False
    for i,t in enumerate(idx):
        if i==0: out.append(eq); continue
        if dead: out.append(0.0); continue
        pnl=0.0; worst=0.0
        for s in SYMS:
            w=expos[s].iloc[i-1]*lev   # decided at prev close
            r=D[s].c.iloc[i]/D[s].c.iloc[i-1]-1
            adverse=(D[s].l.iloc[i]/D[s].c.iloc[i-1]-1) if w>0 else (D[s].h.iloc[i]/D[s].c.iloc[i-1]-1)
            worst+=w*adverse
            fr=F[s].get(t,0.0)
            pnl+=w*r - w*fr - abs(w-prev[s])*fee
            prev[s]=w
        if worst<=-0.9: eq=0; dead=True
        else: eq*=1+pnl
        if eq<=0: eq=0; dead=True
        out.append(eq)
    return pd.Series(out,index=idx)
for ls in [False,True]:
    for lev in [1,3,5,10]:
        eq=run_trend(lev,ls); nm=f"Trend ensemble {'L/S' if ls else 'long-only'} {lev}x"; res.append(stats(eq,nm)); series[nm]=eq
# --- funding carry
fdf=pd.DataFrame(F).reindex(idx).fillna(0)
def carry(mode, perp_lev=1):
    N=1/(1+1/perp_lev)  # notional fraction of capital
    eq=1000.0; out=[]; cur=None
    trail=fdf.rolling(7).mean().shift(1)
    for i,t in enumerate(idx):
        if mode=='BTC always': want='BTCUSDT'
        else:
            row=trail.iloc[i]
            want=row.idxmax() if (row.notna().all() and row.max()>0) else None
        if want!=cur:
            legs=0
            if cur: legs+=2   # close spot+perp
            if want: legs+=2
            eq-= eq*N*legs*0.00075  # avg of spot 0.1% & perp 0.05%
            cur=want
        if cur: eq*=1+N*fdf.loc[t,cur]
        out.append(eq)
    return pd.Series(out,index=idx)
for mode in ['BTC always','Best-of-3 switch']:
    for pl in [1,3]:
        eq=carry(mode,pl); nm=f'Funding carry {mode} (perp {pl}x margin)'; res.append(stats(eq,nm)); series[nm]=eq
# funding summary
fsum=[]
for s in SYMS:
    f=pd.read_pickle(f'{s}_funding.pkl')
    fsum.append(dict(asset=s[:-4],mean_8h_pct=round(f.fundingRate.mean()*100,4),apr_pct=round(f.fundingRate.mean()*3*365*100,1),pct_negative=round((f.fundingRate<0).mean()*100,1),
      last90d_apr=round(f.fundingRate.iloc[-270:].mean()*3*365*100,1)))
pd.DataFrame(res).to_csv('res_daily.csv',index=False)
pd.DataFrame(series).to_pickle('series_daily.pkl')
print(pd.DataFrame(vol).to_string()); print(pd.DataFrame(fsum).to_string()); print(pd.DataFrame(res).to_string())
json.dump(dict(vol=vol,fsum=fsum,res=res),open('daily.json','w'),default=str)
