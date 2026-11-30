import sys,glob,wave,numpy as np,csv
from pymicro_wakeword import MicroWakeWord, MicroWakeWordFeatures
def load(f):
    w=wave.open(f);return np.frombuffer(w.readframes(w.getnframes()),dtype=np.int16)
def score(m,audio):
    mw=MicroWakeWord.from_config(f'models/hey_gervasia_{m}.json');feat=MicroWakeWordFeatures()
    x=np.concatenate([np.zeros(16000,np.int16),audio,np.zeros(16000,np.int16)]);best=0.0
    for i in range(0,len(x)-160,160):
        for f in feat.process_streaming(x[i:i+160].tobytes()):
            p=mw.process_streaming_prob(f)
            if p: best=max(best,p)
    mw.close();return best
files=sorted(glob.glob(sys.argv[1]));res={};rows=[]
for f in files:
    a=load(f).astype(np.float32);who=f.split('/')[-1].split('_')[0]
    for g in [1.0,0.3,0.1]:
        for m in ['v2','v3']:
            s=score(m,np.clip(a*g,-32768,32767).astype(np.int16))
            res.setdefault((m,g),[]).append(s);res.setdefault((m,g,who),[]).append(s);rows.append([f,who,m,g,round(s,3)])
csv.writer(open('eval_family.csv','w')).writerows([['file','who','model','volume','best_prob']]+rows)
for k,v in sorted(res.items(),key=lambda kv:str(kv[0])):
    v=np.array(v);print(f"{k}: n={len(v)} median {np.median(v):.2f} | >=0.50 {np.mean(v>=0.5)*100:.0f}% | >=0.60 {np.mean(v>=0.6)*100:.0f}% | >=0.80 {np.mean(v>=0.8)*100:.0f}%")
