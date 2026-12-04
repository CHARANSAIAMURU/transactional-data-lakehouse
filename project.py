from core import *
TITLE='Enterprise transactional data lakehouse'



def demo(root):
    lake=Lake(root/'lake'); v1=lake.commit({'a':{'amount':10},'b':{'amount':20}},0); v2=lake.commit({'a':{'amount':15},'b':None},v1); conflict=False
    try: lake.commit({'c':{}},v1)
    except ValueError: conflict=True
    assert conflict and lake.read(v1)['a']['amount']==10 and lake.read(v2)=={'a':{'amount':15}}; return {'versions':[v1,v2],'snapshot_1':lake.read(v1),'snapshot_2':lake.read(v2),'stale_commit_rejected':conflict}
