import json,subprocess,sys,urllib.request,hashlib
B='http://127.0.0.1:8080/api/v1'
def get(u): return json.load(urllib.request.urlopen(u))
def up(path,out):
    subprocess.run(['curl','-sS','--compressed','-o',out,'https://json.tarkov.dev/'+path],check=True)
    raw=open(out,'rb').read(); return json.loads(raw), hashlib.md5(raw).hexdigest()
meta=get(B+'/meta')
def cmp(a,b,tr,path,st):
    if isinstance(a,dict) and isinstance(b,dict):
        if set(a)!=set(b): st['diff'].append((path,'keys')); return
        for k in a: cmp(a[k],b[k],tr,path+'/'+k,st)
    elif isinstance(a,list) and isinstance(b,list):
        if len(a)!=len(b): st['diff'].append((path,'len')); return
        for i,(x,y) in enumerate(zip(a,b)): cmp(x,y,tr,path+'/'+str(i),st)
    elif a==b and type(a)==type(b): st['same']+=1
    elif isinstance(a,str) and isinstance(b,str) and tr.get(a)==b: st['translated']+=1
    elif isinstance(a,(int,float)) and isinstance(b,(int,float)) and not isinstance(a,bool) and a==b: st['same']+=1; st['numtype']+=1
    else: st['diff'].append((path,repr(a)[:40],repr(b)[:40]))
for mode,ds,lang,sections in [('regular','items','de',['items','itemCategories','handbookCategories','armorMaterials','mastering','skills','playerLevels','fleaMarket','specialItems','settings']),('pve','tasks','ru',['tasks','questItems','achievements','prestige']),('pvp-season','maps','ja',['maps','mobs','lootContainers','stationaryWeapons','goonReports']),('regular','barters','en',['barters']),('regular','hideout','zh',['hideout']),('regular','traders','th',['traders']),('pvp-season','season','de',['season'])]:
    u,md5=up(f'{mode}/{ds}','/tmp/tk/v_data.json'); tr,_=up(f'{mode}/{ds}_{lang}','/tmp/tk/v_tr.json') if ds not in('barters',) else ({'data':{}},0)
    tr=tr['data']
    ver=meta[f'{mode}/{ds}']['version']
    if not md5.startswith(ver): print(mode,ds,'SNAPSHOT MISMATCH (upstream changed meanwhile)',md5[:12],ver); continue
    for sec in sections:
        ours=get(f'{B}/{mode}/{sec}?lang={lang}')['data']
        src=u['data'][sec] if ds in('items','tasks','maps') else u['data']
        if isinstance(src,dict) and isinstance(ours,list): src=list(src.values())
        st={'same':0,'translated':0,'numtype':0,'diff':[]}
        cmp(src,ours,tr,'',st)
        print(f"{mode}/{ds}:{sec} lang={lang} identical_leaves={st['same']} translated_leaves={st['translated']} diffs={len(st['diff'])}", st['diff'][:3])
