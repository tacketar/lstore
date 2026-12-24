#!/usr/bin/env python3
#** A fake IBP depot for checking lio_depot_health's handling of depots and RIDs that don't answer.
#** usage: fake_depot.py port rids [hang_rids] [missing_rids] [hangall]
#**   port 0 picks a free port.  The port is printed as "PORT n" once it's listening.
#**   It answers the RID list and fails the version command, so the tool asks about each RID on its own.  RID
#**   inquiries get a 100 MB RID (so the I/O test skips it as read-only), except hang_rids, which never get an
#**   answer, and missing_rids, which get IBP_E_INVALID_RID.  With hangall it never answers anything.
#**   The lists are comma separated.  It runs until it's killed.
import socket, sys, threading, time

port = int(sys.argv[1])
rids = sys.argv[2].split(',')
hang = set(sys.argv[3].split(',')) - {''} if len(sys.argv) > 3 else set()
missing = set(sys.argv[4].split(',')) - {''} if len(sys.argv) > 4 else set()
hangall = len(sys.argv) > 5 and sys.argv[5] == 'hangall'

def serve(c):
    f = c.makefile('rb')
    try:
        for line in f:
            t = line.decode(errors="replace").split()
            if hangall:
                time.sleep(3600); return
            if t[:3] == ['1', '4', '3']:              #** IBP_STATUS IBP_ST_RES: the RID list
                c.sendall(('1 ' + ' '.join(rids) + ' \n').encode())
            elif t[:3] == ['1', '4', '5']:            #** IBP_STATUS IBP_ST_VERSION
                c.sendall(b'-1\n')
            elif len(t) >= 4 and t[:2] == ['1', '4'] and t[3] == '1':   #** IBP_STATUS rid IBP_ST_INQ
                if t[2] in hang:
                    time.sleep(3600); return
                if t[2] in missing:
                    c.sendall(b'-50\n'); continue
                body = 'CT:100000000 AT:90000000 RE \n'
                c.sendall(('1 %d\n' % len(body)).encode() + body.encode())
            else:
                c.sendall(b'-1\n')
    except Exception:
        pass

s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('0.0.0.0', port))
s.listen(512)
print('PORT %d' % s.getsockname()[1], flush=True)
while True:
    c, _ = s.accept()
    threading.Thread(target=serve, args=(c,), daemon=True).start()
