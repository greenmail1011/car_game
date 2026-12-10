#!/usr/bin/env python3
"""五人極速賽車 — 離線區網伺服器（只用 Python 3 標準庫，不需安裝任何套件）。

用法：  python server.py [埠號]     （預設 8080）
1. 在這台電腦執行本程式，瀏覽器開 http://localhost:8080
2. 手機連到「同一個 Wi-Fi 或這台電腦分享的熱點」，掃大螢幕上的 QR code 即可加入。
完全不需要網際網路。
"""
import asyncio, base64, hashlib, json, mimetypes, os, socket, sys, webbrowser
from urllib.parse import urlsplit, unquote

ROOT = os.path.dirname(os.path.abspath(__file__))
GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
MAX_PHONES = 32
mimetypes.add_type('application/manifest+json', '.webmanifest')
mimetypes.add_type('text/javascript', '.js')

state = {'host': None, 'phones': {}, 'next': 1, 'port': 8080}


def lan_ips():
    ips = []
    def add(ip):
        if ip and not ip.startswith(('127.', '169.254.', '0.')) and ip not in ips:
            ips.append(ip)
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            add(info[4][0])
    except Exception:
        pass
    for target in ('192.168.255.255', '10.255.255.255', '172.31.255.255', '8.8.8.8'):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect((target, 9))
            add(s.getsockname()[0])
            s.close()
        except Exception:
            pass
    def rank(ip):  # 常見區網/熱點網段排前面
        if ip.startswith('192.168.'): return 0
        if ip.startswith('10.'): return 1
        if ip.startswith('172.'): return 2
        return 3
    return sorted(ips, key=rank)


def ws_frame(text, op=1):
    data = text.encode('utf-8'); n = len(data); b = bytearray([0x80 | op])
    if n < 126: b.append(n)
    elif n < 65536: b.append(126); b += n.to_bytes(2, 'big')
    else: b.append(127); b += n.to_bytes(8, 'big')
    return bytes(b) + data


async def read_frame(r):
    h = await r.readexactly(2)
    fin, op, masked, n = h[0] & 0x80, h[0] & 0x0F, h[1] & 0x80, h[1] & 0x7F
    if n == 126: n = int.from_bytes(await r.readexactly(2), 'big')
    elif n == 127: n = int.from_bytes(await r.readexactly(8), 'big')
    if n > 65536: raise ValueError('frame too big')
    mask = await r.readexactly(4) if masked else None
    data = await r.readexactly(n)
    if mask: data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
    return fin, op, data


class Client:
    def __init__(self, writer, role):
        self.w, self.role, self.id, self.alive = writer, role, None, True

    def send(self, obj):
        if not self.alive: return
        try:
            self.w.write(ws_frame(obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False, separators=(',', ':'))))
        except Exception:
            self.alive = False

    def close(self):
        self.alive = False
        try: self.w.write(ws_frame('', 8)); self.w.close()
        except Exception: pass


async def ws_session(reader, writer, role):
    c = Client(writer, role)
    if role == 'host':
        old = state['host']
        if old: old.close()
        state['host'] = c
        for pid, p in list(state['phones'].items()):  # 新的大螢幕：讓手機重新加入
            p.close()
        state['phones'].clear()
    else:
        host = state['host']
        if not host or len(state['phones']) >= MAX_PHONES:
            c.close(); return
        c.id = 'p%d' % state['next']; state['next'] += 1
        state['phones'][c.id] = c
        host.send({'t': 'open', 'id': c.id})
    buf = b''
    try:
        while c.alive:
            fin, op, data = await read_frame(reader)
            if op == 8: break
            if op == 9: writer.write(ws_frame(data.decode('latin1'), 10)); continue
            if op == 10: continue
            if op in (0, 1, 2):
                buf += data
                if len(buf) > 65536: break
                if not fin: continue
                text, buf = buf.decode('utf-8', 'replace'), b''
                try: msg = json.loads(text)
                except Exception: continue
                if role == 'phone':
                    h = state['host']
                    if h and len(text) < 2048: h.send({'t': 'msg', 'id': c.id, 'd': msg})
                else:
                    if not isinstance(msg, dict): continue
                    p = state['phones'].get(msg.get('id'))
                    if not p: continue
                    if msg.get('t') == 'msg': p.send(msg.get('d'))
                    elif msg.get('t') == 'kick': p.close()
    except (asyncio.IncompleteReadError, ConnectionError, ValueError, OSError):
        pass
    finally:
        c.alive = False
        if role == 'host':
            if state['host'] is c:
                state['host'] = None
                for p in list(state['phones'].values()): p.close()
                state['phones'].clear()
        else:
            if state['phones'].get(c.id) is c:
                del state['phones'][c.id]
                if state['host']: state['host'].send({'t': 'close', 'id': c.id})
        try: writer.close()
        except Exception: pass


def http_resp(code, body=b'', ctype='text/plain; charset=utf-8', extra=''):
    reason = {200: 'OK', 403: 'Forbidden', 404: 'Not Found', 400: 'Bad Request'}.get(code, 'OK')
    return ('HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %d\r\nCache-Control: no-cache\r\nConnection: close\r\n%s\r\n'
            % (code, reason, ctype, len(body), extra)).encode() + body


async def handle(reader, writer):
    try:
        sock = writer.get_extra_info('socket')
        if sock: sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 10)
        lines = head.decode('latin1').split('\r\n')
        method, target, _ = lines[0].split(' ', 2)
        hd = {}
        for ln in lines[1:]:
            if ':' in ln:
                k, v = ln.split(':', 1); hd[k.strip().lower()] = v.strip()
        u = urlsplit(target); path = unquote(u.path)
        if path == '/ws' and hd.get('upgrade', '').lower() == 'websocket':
            origin = hd.get('origin')
            if origin and urlsplit(origin).netloc != hd.get('host', ''):
                writer.write(http_resp(403, b'bad origin')); await writer.drain(); writer.close(); return
            acc = base64.b64encode(hashlib.sha1((hd['sec-websocket-key'] + GUID).encode()).digest()).decode()
            writer.write(('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n' % acc).encode())
            await writer.drain()
            role = 'host' if 'role=host' in u.query else 'phone'
            await ws_session(reader, writer, role); return
        if path == '/__info':
            body = json.dumps({'local': True, 'ips': lan_ips(), 'port': state['port']}).encode()
            writer.write(http_resp(200, body, 'application/json', 'Access-Control-Allow-Origin: null\r\n'))
        elif method not in ('GET', 'HEAD'):
            writer.write(http_resp(400, b'bad method'))
        else:
            if path == '/': path = '/index.html'
            fp = os.path.realpath(os.path.join(ROOT, path.lstrip('/')))
            if not (fp == ROOT or fp.startswith(ROOT + os.sep)) or os.path.basename(fp).startswith('.') or fp.endswith('.py') or not os.path.isfile(fp):
                writer.write(http_resp(404, b'not found'))
            else:
                with open(fp, 'rb') as f: data = f.read()
                ct = mimetypes.guess_type(fp)[0] or 'application/octet-stream'
                if ct.startswith('text/') or ct.endswith('json'): ct += '; charset=utf-8'
                writer.write(http_resp(200, b'' if method == 'HEAD' else data, ct))
        await writer.drain()
    except Exception:
        pass
    finally:
        try: writer.close()
        except Exception: pass


async def main(port):
    server = None
    for p in range(port, port + 20):
        try:
            server = await asyncio.start_server(handle, '0.0.0.0', p); state['port'] = p; break
        except OSError:
            continue
    if not server:
        print('找不到可用的埠號'); return
    ips = lan_ips(); p = state['port']
    print('=' * 56)
    print(' 五人極速賽車 — 離線區網伺服器已啟動')
    print('=' * 56)
    print(' 這台電腦（大螢幕）請開：  http://localhost:%d' % p)
    for ip in ips:
        print(' 手機（連同一個 Wi-Fi/熱點）也可手動輸入： http://%s:%d/controller.html' % (ip, p))
    if not ips:
        print(' ※ 找不到區網 IP：請先讓電腦連上 Wi-Fi，或開啟「行動熱點」。')
    print(' 第一次執行若跳出防火牆詢問，請選「允許（私人網路）」。')
    print(' 關閉本視窗即可結束。')
    print('=' * 56)
    try: webbrowser.open('http://localhost:%d' % p)
    except Exception: pass
    async with server:
        await server.serve_forever()


if __name__ == '__main__':
    try:
        asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 8080))
    except KeyboardInterrupt:
        pass
