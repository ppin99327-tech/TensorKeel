"""Independent local Unix-domain mock engine; NOT vLLM/CUDA."""
import os,socketserver,sys
from model_slice_fixture import Handler

class Server(socketserver.ThreadingMixIn,socketserver.UnixStreamServer):
    daemon_threads=True

if __name__=='__main__':
    os.umask(0o077)
    with Server(sys.argv[1],Handler) as server:
        server.alias=sys.argv[2]
        server.serve_forever()
