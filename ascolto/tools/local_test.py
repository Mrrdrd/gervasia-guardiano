# Local only: fake ReSpeaker stream over UDP on localhost, fake events.
import asyncio,json,os,socket,struct,sys,time,wave,glob,shutil
import numpy as np
sys.path.insert(0,sys.argv[1]); import ascolto as A
T=sys.argv[2]; shutil.rmtree(T,ignore_errors=True); os.makedirs(T)
log=os.path.join(T,'log.jsonl'); open(log,'w').close()
opts=A.load_options('/nonexistent'); opts.update(out_dir=os.path.join(T,'out'),buffer_minutes=1,udp_port=5099,chi_parla_log=log,
  shadow_model=os.path.abspath('models/hey_gervasia_v2.json'))
def clip(f):
    w=wave.open(f);return np.frombuffer(w.readframes(w.getnframes()),np.int16)
fam=sorted(glob.glob('fam/*.wav'))
rng=np.random.default_rng(1);D=40
mono=(rng.normal(0,150,D*16000)).astype(np.int16)
plan={6:fam[2],18:fam[40],30:fam[60]}   # seconds -> wake word clip
for s,f in plan.items():
    c=clip(f)//3; mono[s*16000:s*16000+len(c)]+=c
stereo=np.stack([mono,mono//2],1).astype('<i2')
async def sender():
    s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);seq=0;t0=time.time();step=512
    for i in range(0,len(stereo),step):
        while time.time()-t0<i/16000: await asyncio.sleep(0.005)
        ch=stereo[i:i+step]
        if 20*16000<=i<20*16000+step*4: seq+=len(ch);continue   # simulate 4 lost packets
        s.sendto(b'GVA1'+struct.pack('<I',seq)+ch.tobytes(),('127.0.0.1',5099));seq+=len(ch)
async def events(rec):
    await asyncio.sleep(7.5); rec.on_satellite(opts['respeaker_entity'],'listening','idle')        # ReSpeaker woke on clip 1
    await asyncio.sleep(1); rec.on_satellite(opts['respeaker_entity'],'idle','listening')
    await asyncio.sleep(11); rec.on_satellite(opts['other_satellites'][0],'listening','idle')       # BOX only, on clip 2 = miss
    await asyncio.sleep(16); open(log,'a').write(json.dumps({'text':'Gervasia segna, non mi hai sentito'})+'\n')
async def main():
    rec=A.Recorder(opts);loop=asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda:A.Udp(rec),local_addr=('127.0.0.1',5099))
    bg=[asyncio.create_task(x) for x in (rec.tick(),A.follow_chi_parla(rec))]
    await asyncio.gather(sender(),events(rec)); await asyncio.sleep(3)
    print('packets',rec.packets,'lost frames',rec.ring.lost)
asyncio.run(main())
