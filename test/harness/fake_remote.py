#!/usr/bin/env python3
#** fake_remote.py - A fake remote depot for depot to depot copies and the depot admin tools, for depot_copy.
#**   usage: fake_remote.py [stall [split]]
#** It listens on a free port and prints "PORT n".  Every command line it's sent is printed as a RECV line.
#**   IBP_WRITE/STORE and their checksum forms: answers "1", reads the data, then fails the write with -63
#**   IBP_LOAD and IBP_LOAD_CHKSUM: answers "1 len" and sends len bytes, P's for the 1st half and Q's for the rest,
#**     pausing stall seconds (default 0) between the halves
#**   IBP_STATUS version (1 4 5): "1", the line "fake_remote version" and END
#**   anything else gets -1
#** With split > 0 each reply line is sent in 2 pieces, split seconds apart, so the reader has to put the line
#** back together: "-6" + "3 0", "1 <le" + "n>", and "1" + " ", "fake_remote version" + "EN" + "D"
import socket, sys, threading, time

STALL = float(sys.argv[1]) if len(sys.argv) > 1 else 0
SPLIT = float(sys.argv[2]) if len(sys.argv) > 2 else 0

def send(c, *pieces):
    #** Sends the pieces, pausing SPLIT seconds between them, or all at once if SPLIT is 0
    if SPLIT <= 0:
        c.sendall(b"".join(pieces))
        return
    for i, p in enumerate(pieces):
        if i > 0: time.sleep(SPLIT)
        c.sendall(p)

def serve(c):
    f = c.makefile('rb')
    try:
        line = f.readline()
        t = line.decode(errors="replace").split()
        print("RECV %r" % line[:200], flush=True)
        if len(t) > 1 and t[1] in ('13', '3', '24', '26', '29', '30'):
            n = int(t[-2])
            c.sendall(b"1 \n")
            got = f.read(n)
            print("DATA %d bytes" % len(got), flush=True)
            send(c, b"-6", b"3 0 \n")
        elif len(t) > 1 and t[1] in ('8', '27'):
            n = int(t[-2])
            h = ("1 %d \n" % n).encode()
            send(c, h[:3], h[3:] + b"P" * (n // 2))
            if STALL: time.sleep(STALL)
            c.sendall(b"Q" * (n - n // 2))
        elif len(t) > 2 and t[1] == '4' and t[2] == '5':
            send(c, b"1", b" \nfake_remote version\nEN", b"D\n")
        else:
            c.sendall(b"-1 \n")
        f.read()
    except Exception as e:
        print("ERR", e, flush=True)
    f.close()
    c.close()

s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('0.0.0.0', 0))
s.listen(16)
print("PORT %d" % s.getsockname()[1], flush=True)
while True:
    c, _ = s.accept()
    threading.Thread(target=serve, args=(c,), daemon=True).start()
