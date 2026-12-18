const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
// UUID and node domains are set via Railway environment variables so the
// public repository never contains usable credentials.
const UUID = (process.env.UUID || '').toLowerCase();
const US_DOMAIN = process.env.US_DOMAIN || '';
const SG_DOMAIN = process.env.SG_DOMAIN || '';

function uuidToBytes(u) {
  return Buffer.from(u.replace(/-/g, ''), 'hex');
}

function nodeLink(domain, remark) {
  const q = new URLSearchParams({
    encryption: 'none', security: 'tls', sni: domain, fp: 'chrome',
    type: 'ws', host: domain, path: '/ws'
  });
  return `vless://${UUID}@${domain}:443?${q.toString()}#${encodeURIComponent(remark)}`;
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if (path === '/') { res.writeHead(200, {'Content-Type':'text/plain'}); res.end('ok'); return; }
  if (path === '/sub') {
    const links = [];
    if (US_DOMAIN) links.push(nodeLink(US_DOMAIN, '美国加利福尼亚机房'));
    if (SG_DOMAIN) links.push(nodeLink(SG_DOMAIN, '新加坡机房'));
    res.writeHead(200, {'Content-Type':'text/plain'});
    res.end(Buffer.from(links.join('\n'), 'utf8').toString('base64'));
    return;
  }
  res.writeHead(404, {'Content-Type':'text/plain'}); res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  if ((req.url || '').split('?')[0] !== '/ws') { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let stage = 0; // 0 = awaiting VLESS header, 1 = relaying
  let tcp = null;
  let buf = Buffer.alloc(0);
  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (stage === 1) { if (tcp && !tcp.destroyed) tcp.write(chunk); return; }
    buf = Buffer.concat([buf, chunk]);
    // VLESS header: ver(1) uuid(16) addonsLen(1) addons command(1) port(2) addrType(1) addr
    if (buf.length < 18) return;
    const ver = buf[0];
    const id = buf.subarray(1, 17);
    if (!UUID || !id.equals(uuidToBytes(UUID))) { ws.close(); return; }
    const addonsLen = buf[17];
    const off = 18 + addonsLen;
    if (buf.length < off + 4) return;
    const command = buf[off];
    const port = buf.readUInt16BE(off + 1);
    const addrType = buf[off + 3];
    let host, headerLen;
    if (addrType === 1) { // IPv4
      if (buf.length < off + 8) return;
      host = [...buf.subarray(off + 4, off + 8)].join('.');
      headerLen = off + 8;
    } else if (addrType === 2) { // domain
      if (buf.length < off + 5) return;
      const len = buf[off + 4];
      if (buf.length < off + 5 + len) return;
      host = buf.subarray(off + 5, off + 5 + len).toString('utf8');
      headerLen = off + 5 + len;
    } else if (addrType === 3) { // IPv6
      if (buf.length < off + 20) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + 4 + i).toString(16));
      host = parts.join(':');
      headerLen = off + 20;
    } else { ws.close(); return; }
    if (command !== 1) { ws.close(); return; } // TCP only
    const payload = buf.subarray(headerLen);
    stage = 1;
    tcp = net.connect(port, host, () => {
      ws.send(Buffer.from([ver, 0])); // VLESS response header
      if (payload.length) tcp.write(payload);
    });
    tcp.on('data', (d) => { if (ws.readyState === ws.OPEN) ws.send(d); });
    tcp.on('error', () => { try { ws.close(); } catch {} });
    tcp.on('close', () => { try { ws.close(); } catch {} });
  });
  ws.on('close', () => { if (tcp) tcp.destroy(); });
  ws.on('error', () => { if (tcp) tcp.destroy(); });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
