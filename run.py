import argparse, json, pathlib, tempfile, shutil, html
from project import demo, TITLE

def run():
    with tempfile.TemporaryDirectory() as d:
        return demo(pathlib.Path(d))

def main():
    p=argparse.ArgumentParser(description=TITLE); p.add_argument('--output',default='output'); args=p.parse_args()
    target=pathlib.Path(args.output); target.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory() as d:
        root=pathlib.Path(d); result=demo(root)
        artifacts=target/'artifacts'; artifacts.mkdir(exist_ok=True)
        for item in root.iterdir():
            if item.name=='device': continue
            if item.is_dir(): shutil.copytree(item,artifacts/item.name,dirs_exist_ok=True)
            else: shutil.copy2(item,artifacts/item.name)
    payload=json.dumps(result,indent=2,sort_keys=True); (target/'result.json').write_text(payload+'\n',encoding='utf-8')
    page='<!doctype html><html lang="en"><meta charset="utf-8"><title>'+html.escape(TITLE)+'</title><style>body{font:16px system-ui;background:#eef2f6;color:#142438;margin:0;padding:32px}main{max-width:900px;margin:auto;background:white;padding:32px;border-radius:12px}pre{white-space:pre-wrap;background:#f3f6f8;padding:20px;overflow-wrap:anywhere}h1{font-size:26px}.status{color:#14663f;font-weight:bold}</style><main><p>ENGINEERING PORTFOLIO / LOCAL REFERENCE</p><h1>'+html.escape(TITLE)+'</h1><p class="status">PASS — demo assertions completed</p><p>Actual output from a local execution using synthetic data or simulated services.</p><pre>'+html.escape(payload)+'</pre></main></html>'
    (target/'demo.html').write_text(page,encoding='utf-8'); print(payload)
if __name__=='__main__': main()
