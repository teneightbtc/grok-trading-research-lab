import pandas as pd, numpy as np
def load(sym,iv):
    df=pd.read_pickle(f'{sym}_{iv}.pkl'); return df.set_index('ot')
def stats(eq, name, start=1000.0):
    """eq: daily equity series (index dates) starting value start"""
    eq=eq.astype(float)
    r=eq.pct_change().fillna(eq.iloc[0]/start-1)
    dd=(eq/eq.cummax()-1).min()
    d=dict(strategy=name, days=len(r), final=round(eq.iloc[-1],0),
        total_ret_pct=round((eq.iloc[-1]/start-1)*100,1),
        mean_daily_pct=round(r.mean()*100,3), median_daily_pct=round(r.median()*100,3),
        pct_days_ge10=round((r>=0.10).mean()*100,1), pct_days_ge1=round((r>=0.01).mean()*100,1),
        pct_days_neg=round((r<0).mean()*100,1),
        best_day_pct=round(r.max()*100,1), worst_day_pct=round(r.min()*100,1),
        maxdd_pct=round(dd*100,1),
        sharpe=round(r.mean()/r.std()*np.sqrt(365),2) if r.std()>0 else None,
        avg_usd_day_on_1k=round(r.mean()*1000,2), realised_usd_per_day=round((eq.iloc[-1]-start)/len(r),2), cagr_pct=round(((eq.iloc[-1]/start)**(365/len(r))-1)*100,1) if eq.iloc[-1]>0 else -100.0)
    return d
