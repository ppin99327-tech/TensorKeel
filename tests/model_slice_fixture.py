"""Disposable mock engine over private loopback; NOT vLLM or CUDA."""
import http.server
import json
import os
import socketserver
import sys
from pathlib import Path

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*_):pass
    def reply(self,value,status=200):
        raw=json.dumps(value).encode();self.send_response(status);self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
    def do_GET(self):
        if self.path=="/health":self.reply({})
        elif self.path=="/v1/models":self.reply({"data":[{"id":self.server.alias}]})
        else:self.reply({},404)
    def do_POST(self):
        if self.path!="/v1/completions":return self.reply({},404)
        v=json.loads(self.rfile.read(int(self.headers.get("Content-Length","0"))))
        if v["model"]!=self.server.alias or v["stream"] or not isinstance(v["prompt"],list):return self.reply({},400)
        if v["prompt"]==[ord(x) for x in "CRASH_FIXTURE"]:os._exit(77)
        self.reply({"choices":[{"text":self.server.alias+" fixture result","finish_reason":"stop"}],"usage":{"prompt_tokens":len(v["prompt"]),"completion_tokens":1}})
class Server(socketserver.ThreadingMixIn,socketserver.TCPServer):
    daemon_threads=True
    allow_reuse_address=False

if __name__=="__main__":
    with Server(("127.0.0.1",0),Handler) as server:
        server.alias=sys.argv[2]
        with open(sys.argv[1],"x") as marker:marker.write(str(server.server_address[1]))
        os.chmod(sys.argv[1],0o600);server.serve_forever()
