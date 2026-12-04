"""Portable reference components. No cloud credentials or services required."""
import collections, concurrent.futures, hashlib, json, math, random, re, sqlite3, subprocess, tempfile, time, pathlib, threading, os

def incident(logs):
    counts=collections.Counter(x['service'] for x in logs if x['level']=='ERROR')
    if not counts: return {'status':'healthy','evidence':[]}
    service=sorted(counts,key=lambda k:(-counts[k],k))[0]
    evidence=[x['message'] for x in logs if x['service']==service and x['level']=='ERROR']
    cause='dependency timeout' if any('timeout' in x.lower() for x in evidence) else 'unclassified error'
    return {'status':'investigate','service':service,'hypothesis':cause,'evidence':evidence,'plan':['inspect dependency health','request approval before any remediation'],'executed':False}

def retrieve(docs,tenant,roles,query):
    words=lambda s:set(re.findall(r'[a-z0-9]+',s.lower()))
    hits=[]
    for d in docs:
        if d['tenant']!=tenant or not set(d['roles']).intersection(roles): continue
        score=len(words(query)&words(d['text']))
        if score: hits.append((score,d['id'],d['text']))
    hits.sort(key=lambda x:(-x[0],x[1]))
    return {'answer':' '.join(x[2] for x in hits[:2]) if hits else 'No authorized evidence found.','citations':[x[1] for x in hits[:2]]}

class Gateway:
    def __init__(self,keys,quota=2):
        self.keys=keys; self.quota=quota; self.usage=collections.Counter(); self.lock=threading.Lock(); self.pool=concurrent.futures.ThreadPoolExecutor(2)
    def request(self,key,prompt):
        if key not in self.keys: return {'status':401}
        tenant=self.keys[key]
        if not isinstance(prompt,str) or len(prompt)>1000: return {'status':400}
        with self.lock:
            if self.usage[tenant]>=self.quota: return {'status':429}
            self.usage[tenant]+=1
        # A deterministic local stand-in, not an actual LLM.
        result=self.pool.submit(lambda: ' '.join(prompt.split()[:12])).result()
        return {'status':200,'tenant':tenant,'output':result,'backend':'mock-extractive'}
    def close(self): self.pool.shutdown()

class Ledger:
    def __init__(self,path=':memory:'):
        self.db=sqlite3.connect(path)
        self.db.executescript('CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, account TEXT, cents INTEGER); CREATE TABLE IF NOT EXISTS dead(id TEXT, reason TEXT);')
    def ingest(self,e):
        with self.db:
            if not isinstance(e.get('cents'),int) or isinstance(e.get('cents'),bool) or e['cents']<=0 or not e.get('id') or not e.get('account'):
                self.db.execute('INSERT INTO dead VALUES(?,?)',(str(e.get('id')),'invalid event')); return 'dead-letter'
            cur=self.db.execute('INSERT OR IGNORE INTO events VALUES(?,?,?)',(e['id'],e['account'],e['cents']))
            return 'accepted' if cur.rowcount else 'duplicate'
    def totals(self): return dict(self.db.execute('SELECT account,SUM(cents) FROM events GROUP BY account'))
    def close(self): self.db.close()

class CDC:
    def __init__(self,root):
        self.src=sqlite3.connect(str(root/'source.db')); self.dst=sqlite3.connect(str(root/'replica.db'))
        self.src.executescript('CREATE TABLE IF NOT EXISTS records(id TEXT PRIMARY KEY,value TEXT); CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY AUTOINCREMENT,op TEXT,id TEXT,value TEXT); CREATE TRIGGER IF NOT EXISTS ins AFTER INSERT ON records BEGIN INSERT INTO changes(op,id,value) VALUES("upsert",new.id,new.value); END; CREATE TRIGGER IF NOT EXISTS upd AFTER UPDATE ON records BEGIN INSERT INTO changes(op,id,value) VALUES("upsert",new.id,new.value); END; CREATE TRIGGER IF NOT EXISTS del AFTER DELETE ON records BEGIN INSERT INTO changes(op,id,value) VALUES("delete",old.id,NULL); END;')
        self.dst.executescript('CREATE TABLE IF NOT EXISTS records(id TEXT PRIMARY KEY,value TEXT); CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY CHECK(id=1),seq INTEGER); INSERT OR IGNORE INTO checkpoint VALUES(1,0);')
    def put(self,k,v):
        with self.src: self.src.execute('INSERT INTO records VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value',(k,v))
    def delete(self,k):
        with self.src: self.src.execute('DELETE FROM records WHERE id=?',(k,))
    def replicate(self):
        cp=self.dst.execute('SELECT seq FROM checkpoint').fetchone()[0]
        rows=list(self.src.execute('SELECT * FROM changes WHERE seq>? ORDER BY seq',(cp,)))
        with self.dst:
            for seq,op,k,v in rows:
                if op=='delete': self.dst.execute('DELETE FROM records WHERE id=?',(k,))
                else: self.dst.execute('INSERT INTO records VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value',(k,v))
                self.dst.execute('UPDATE checkpoint SET seq=? WHERE id=1',(seq,))
        return len(rows)
    def view(self): return dict(self.dst.execute('SELECT * FROM records'))
    def close(self): self.src.close(); self.dst.close()

class Lake:
    def __init__(self,root): self.root=root; root.mkdir(exist_ok=True)
    def versions(self): return sorted(int(p.stem.split('-')[1]) for p in self.root.glob('snapshot-*.json'))
    def read(self,version=None):
        if version is None:
            vs=self.versions(); version=vs[-1] if vs else 0
        return json.loads((self.root/f'snapshot-{version}.json').read_text()) if version else {}
    def commit(self,changes,expected):
        vs=self.versions(); latest=vs[-1] if vs else 0
        if expected!=latest: raise ValueError('stale snapshot')
        data=self.read(latest)
        for k,v in changes.items():
            if v is None: data.pop(k,None)
            else: data[k]=v
        # Single-host exclusive writer via O_EXCL lock; atomic publication.
        lock=self.root/'writer.lock'; fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY)
        try:
            vs=self.versions()
            if (vs[-1] if vs else 0)!=expected: raise ValueError('stale snapshot')
            temp=self.root/'pending.tmp'; temp.write_text(json.dumps(data,sort_keys=True)); os.replace(temp,self.root/f'snapshot-{latest+1}.json')
        finally: os.close(fd); lock.unlink()
        return latest+1

def sigmoid(z): return 1/(1+math.exp(-max(-50,min(50,z))))
def probability(w,x): return sigmoid(sum(a*b for a,b in zip(w,[1]+list(x))))
def gradient(w,rows):
    g=[0.0]*len(w)
    for x,y in rows:
        err=probability(w,x)-y
        for i,v in enumerate([1]+list(x)): g[i]+=err*v
    return g

def train(rows,workers=1,epochs=100):
    w=[0.0]*(len(rows[0][0])+1); shards=[rows[i::workers] for i in range(workers)]
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        for _ in range(epochs):
            grads=list(pool.map(lambda s:gradient(w,s),shards))
            w=[a-0.5*sum(g[i] for g in grads)/len(rows) for i,a in enumerate(w)]
    return w

def dataset(seed=7,n=400):
    r=random.Random(seed); out=[]
    for _ in range(n):
        a,b=r.random(),r.random(); out.append(([a,b],int(1.2*a+b>1.15)))
    return out

def accuracy(w,rows): return round(sum((probability(w,x)>=.5)==bool(y) for x,y in rows)/len(rows),4)
def score(w,features):
    p=probability(w,features); return {'score':round(p,5),'decision':'review' if p>=.5 else 'allow'}

def recommend(hist,user,k=3):
    seen=set(hist[user]); counts=collections.Counter()
    for other,items in hist.items():
        if other==user: continue
        overlap=len(seen&set(items))
        for item in set(items)-seen: counts[item]+=overlap
    return [item for item,n in sorted(counts.items(),key=lambda kv:(-kv[1],kv[0])) if n>0][:k]

class Controller:
    def __init__(self,desired,quota): self.desired=desired; self.quota=quota; self.actual={k:[] for k in desired}; self.seq=0
    def reconcile(self):
        actions=[]
        for tenant,n in self.desired.items():
            if n>self.quota[tenant] or n<0: raise ValueError('quota violation')
        for tenant,n in sorted(self.desired.items()):
            live=[x for x in self.actual[tenant] if x['healthy']]
            actions += [{'tenant':tenant,'delete':x['id']} for x in self.actual[tenant] if not x['healthy']]
            while len(live)>n: actions.append({'tenant':tenant,'delete':live.pop()['id']})
            while len(live)<n:
                self.seq+=1; live.append({'id':self.seq,'healthy':True}); actions.append({'tenant':tenant,'create':self.seq})
            self.actual[tenant]=live
        return actions

def provision(root,name,replicas):
    if not re.fullmatch('[a-z][a-z0-9-]{0,30}',name) or not 1<=replicas<=5: raise ValueError('invalid service request')
    # JSON is valid YAML for kubectl; actual apply is deliberately not performed.
    obj={'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':name},'spec':{'replicas':replicas,'selector':{'matchLabels':{'app':name}},'template':{'metadata':{'labels':{'app':name}},'spec':{'containers':[{'name':'app','image':'nginx:1.28','ports':[{'containerPort':80}],'resources':{'requests':{'cpu':'50m','memory':'32Mi'},'limits':{'cpu':'250m','memory':'128Mi'}}}]}}}}
    path=root/f'{name}.json'; content=json.dumps(obj,indent=2,sort_keys=True); changed=not path.exists() or path.read_text()!=content
    if changed: path.write_text(content)
    return {'manifest':path.name,'changed':changed,'applied':False}

class Recovery:
    def __init__(self): self.primary={}; self.secondary={}; self.active='primary'; self.healthy=True; self.audit=[]
    def write(self,k,v):
        if self.active=='primary' and not self.healthy: raise RuntimeError('primary unavailable')
        target=self.primary if self.active=='primary' else self.secondary; target[k]=v
    def replicate(self):
        if self.active!='primary' or not self.healthy: raise RuntimeError('replication unavailable')
        self.secondary=dict(self.primary)
    def failover(self,approved=False):
        if self.healthy or not approved: return False
        self.active='secondary'; self.audit.append('approved failover'); return True
    def read(self,k): return (self.primary if self.active=='primary' else self.secondary).get(k)

def firmware(root,mode):
    src=pathlib.Path(__file__).with_name('device.c'); exe=root/'device';
    subprocess.run(['gcc','-std=c11','-Wall','-Wextra','-Werror','-O2',str(src),'-o',str(exe)],check=True,capture_output=True,text=True)
    out=subprocess.check_output([str(exe),mode],text=True)
    return json.loads(out)

class OTA:
    def __init__(self,public): self.public=public; self.version=1; self.active=b'v1'; self.pending=None
    def stage(self,version,image,signature):
        from cryptography.exceptions import InvalidSignature
        if version<=self.version: return False
        try: self.public.verify(signature,version.to_bytes(8,'big')+image)
        except InvalidSignature: return False
        self.pending=(version,image); return True
    def boot(self,healthy):
        if self.pending is None: return False
        if healthy: self.version,self.active=self.pending
        self.pending=None; return healthy

def ota_demo():
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    key=Ed25519PrivateKey.generate(); devices=[OTA(key.public_key()) for _ in range(3)]; image=b'firmware-v2'; sig=key.sign((2).to_bytes(8,'big')+image)
    tamper=devices[0].stage(2,b'bad',sig); staged=[d.stage(2,image,sig) for d in devices]; results=[d.boot(i!=2) for i,d in enumerate(devices)]
    return {'tamper_accepted':tamper,'staged':staged,'boot_confirmed':results,'versions':[d.version for d in devices],'rollback_attack_accepted':devices[0].stage(2,image,sig)}

def anomaly(values):
    base=values[:-1]; mean=sum(base)/len(base); sd=math.sqrt(sum((v-mean)**2 for v in base)/len(base)); z=abs(values[-1]-mean)/max(sd,.01)
    return {'baseline':round(mean,3),'z_score':round(z,3),'alert':z>3}

def route(grid,start,goal):
    queue=collections.deque([(start,[start])]); seen={start}
    while queue:
        (r,c),path=queue.popleft()
        if (r,c)==goal: return path
        for nr,nc in [(r+1,c),(r-1,c),(r,c+1),(r,c-1)]:
            if 0<=nr<len(grid) and 0<=nc<len(grid[0]) and grid[nr][nc]==0 and (nr,nc) not in seen:
                seen.add((nr,nc)); queue.append(((nr,nc),path+[(nr,nc)]))
    return []
