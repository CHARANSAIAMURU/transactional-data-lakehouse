"""Local read-only HTTP interface for demo output. Not production authentication."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import argparse, json
from run import run
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ('/health','/demo'):
            self.send_error(404); return
        try: data={'status':'ok'} if self.path=='/health' else run(); body=json.dumps(data).encode(); self.send_response(200)
        except Exception: body=b'{"error":"demo execution failed"}'; self.send_response(500)
        self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--port',type=int,default=8080); a=p.parse_args(); ThreadingHTTPServer(('127.0.0.1',a.port),Handler).serve_forever()
