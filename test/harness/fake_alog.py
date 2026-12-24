#!/usr/bin/env python3
#** fake_alog.py mode [bind_address] - A fake activity log server for depot_alog in run_io.sh.  It prints "PORT n" and
#** then for each transfer reads the 8 byte envelope and its header text, which names the log's size, and:
#**   ok        acks the header (cmd 1, size 0), reads the log data and acks it too
#**   noack     acks the header, reads the log data and closes without acking it
#**   closehdr  closes right after the header without any ack
#** Each transfer prints a line naming what it did, which run_io.sh waits for
import socket, sys
mode = sys.argv[1]
ls = socket.socket(); ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
ls.bind((sys.argv[2] if len(sys.argv) > 2 else "", 0)); ls.listen(4)
print("PORT", ls.getsockname()[1], flush=True)
def readn(c, n):
    b = b""
    while len(b) < n:
        d = c.recv(n - len(b))
        if not d: break
        b += d
    return b
ack = bytes([1, 0, 0, 0, 0, 0, 0, 0])
while True:
    c, a = ls.accept(); c.settimeout(30)
    try:
        env = readn(c, 8); size = env[4] + 256*env[5] + 65536*env[6] + 16777216*env[7]
        hdr = readn(c, size).decode(errors="replace")
        print("transfer cmd=%s header=%r" % (list(env[:4]), hdr.strip()), flush=True)
        if mode == "closehdr":
            print("DONE closed after the header", flush=True); continue
        c.sendall(ack)
        msize = int(hdr.split()[1]); data = readn(c, msize)
        if mode == "ok":
            c.sendall(ack); print("DONE acked %d of %d data bytes" % (len(data), msize), flush=True)
        else:
            print("DONE read %d of %d data bytes and closed without an ack" % (len(data), msize), flush=True)
    except Exception as e:
        print("DONE error %s" % e, flush=True)
    finally:
        c.close()
