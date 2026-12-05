import numpy as np, json
rng=np.random.default_rng(7)
out=[]
# Kelly ceiling: best achievable median (log) growth per day for a strategy with annual Sharpe S, sized optimally
for S in [0.5,1,1.5,2,3,5,8.3]:
    sd=S/np.sqrt(365); g=sd**2/2
    out.append(dict(sharpe=S, max_median_daily_growth_pct=round((np.exp(g)-1)*100,3), usd_day_on_1k_first_day=round((np.exp(g)-1)*1000,2)))
print('Kelly ceiling'); [print(o) for o in out]
need_S=np.sqrt(2*np.log(1.1)*365); print('Sharpe needed for 10%/day median growth at full Kelly:',round(need_S,2))
# MC: force mean 10%/day arithmetic with fat tails (t, df=3) for given Sharpe; 365 days, 20k paths
mc=[]
for S in [1,2,3,5]:
    mu=0.10; sigma=mu*np.sqrt(365)/S
    t=rng.standard_t(3,size=(20000,365))/np.sqrt(3)   # unit variance
    r=np.clip(mu+sigma*t,-1,None)
    eq=np.cumprod(1+r,axis=1)
    ruin=(eq.min(axis=1)<=0.1).mean()
    mc.append(dict(sharpe=S,daily_vol_pct=round(sigma*100,1),p_lose_90pct_within_year=round(ruin*100,1),median_final_x=float(np.round(np.median(eq[:,-1]),4))))
print('Forcing 10%/day mean'); [print(m) for m in mc]
# Same but sized at full Kelly (mean = sd^2 => leverage f = mu/sd^2) for realistic Sharpe; show median $/day
mc2=[]
for S in [1,2,3]:
    for kf in [0.5,1,2]:
        sd_base=0.02; mu_base=S/np.sqrt(365)*sd_base
        f=kf*mu_base/sd_base**2
        t=rng.standard_t(3,size=(20000,365))/np.sqrt(3)
        r=np.clip(f*(mu_base+sd_base*t),-1,None)
        eq=1000*np.cumprod(1+r,axis=1)
        dd=(eq/np.maximum.accumulate(eq,axis=1)-1).min(axis=1)
        mc2.append(dict(sharpe=S,kelly_fraction=kf,leverage_on_2pct_vol_asset=round(f,1),median_final_usd=round(float(np.median(eq[:,-1]))),median_usd_per_day=round(float((np.median(eq[:,-1])-1000)/365),2),p_maxdd_over_50pct=round(float((dd<-0.5).mean()*100),1),p_end_below_start=round(float((eq[:,-1]<1000).mean()*100),1)))
print('Kelly-sized'); [print(m) for m in mc2]
json.dump(dict(kelly=out,need_S=need_S,mc=mc,mc2=mc2),open('mc.json','w'))
