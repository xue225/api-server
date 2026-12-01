'use strict';
const http = require('http');
const net = require('net');
const dgram = require('dgram');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = parseInt(process.env.PORT || '3000', 10);
const WS_PATH = process.env.WS_PATH || '/ws';
let UUID = (process.env.UUID || '').trim();
if (!UUID) {
  UUID = crypto.randomUUID();
  console.log('[vless] UUID env not set; generated ephemeral UUID:', UUID);
}
const UUID_BUF = Buffer.from(UUID.replace(/-/g, ''), 'hex');
if (UUID_BUF.length !== 16) {
  console.error('[vless] UUID is not a valid UUID:', UUID);
  process.exit(1);
}
console.log(`[vless] listening on 0.0.0.0:${PORT}  ws path=${WS_PATH}`);
function parseVlessHeader(buf) {
  if (buf.length < 18) return null;
  const uuid = buf.subarray(1, 17);
  if (!uuid.equals(UUID_BUF)) return { error: 'bad uuid' };
  const addonLen = buf[17];
  let off = 18 + addonLen;
  if (buf.length < off + 3) return null;
  const cmd = buf[off]; off += 1;
  const port = buf.readUInt16BE(off); off += 2;
  if (buf.length < off + 1) return null;
  const atype = buf[off]; off += 1;
  let host;
  if (atype === 0x01) {
    if (buf.length < off + 4) return null;
    host = Array.from(buf.subarray(off, off + 4)).join('.');
    off += 4;
  } else if (atype === 0x02) {
    if (buf.length < off + 1) return null;
    const len = buf[off]; off += 1;
    if (buf.length < off + len) return null;
    host = buf.subarray(off, off + len).toString('utf8');
    off += len;
  } else if (atype === 0x03) {
    if (buf.length < off + 16) return null;
    host = formatIPv6(buf.subarray(off, off + 16));
    off += 16;
  } else {
    return { error: 'bad address type ' + atype };
  }
  return { cmd, port, host, data: buf.subarray(off) };
}
function formatIPv6(bytes) {
  const groups = [];
  for (let i = 0; i < 16; i += 2) groups.push(bytes.readUInt16BE(i).toString(16));
  let bestStart = -1, bestLen = 0, curStart = -1, curLen = 0;
  groups.forEach((g, i) => {
    if (g === '0') { if (curStart < 0) { curStart = i; curLen = 1; } else curLen++; if (curLen > bestLen) { bestLen = curLen; bestStart = curStart; } }
    else { curStart = -1; curLen = 0; }
  });
  if (bestLen < 2) return groups.join(':');
  return groups.slice(0, bestStart).join(':') + '::' + groups.slice(bestStart + bestLen).join(':');
}
function udpAddrBuf(host, port) {
  const portBuf = Buffer.alloc(2);
  portBuf.writeUInt16BE(port);
  if (net.isIPv4(host)) {
    return Buffer.concat([portBuf, Buffer.from([0x01]), Buffer.from(host.split('.').map(Number))]);
  }
  if (net.isIPv6(host)) {
    const bytes = Buffer.alloc(16);
    const expanded = expandIPv6(host);
    expanded.forEach((g, i) => bytes.writeUInt16BE(parseInt(g, 16) || 0, i * 2));
    return Buffer.concat([portBuf, Buffer.from([0x03]), bytes]);
  }
  const dom = Buffer.from(host, 'utf8');
  return Buffer.concat([portBuf, Buffer.from([0x02, dom.length]), dom]);
}
function expandIPv6(addr) {
  const [head, tail] = addr.split('::');
  const h = head ? head.split(':') : [];
  const t = tail ? tail.split(':') : [];
  const missing = 8 - h.length - t.length;
  return [...h, ...Array(missing).fill('0'), ...t];
}
function handleConnection(ws, req) {
  let target = null;
  let isUdp = false;
  let headerDone = false;
  let headerBuf = Buffer.alloc(0);
  let udpTarget = null;
  let closed = false;
  const closeAll = () => {
    if (closed) return;
    closed = true;
    try { ws.close(); } catch (e) { /* ignore */ }
    try { if (target) target.close ? target.close() : target.destroy(); } catch (e) { /* ignore */ }
  };
  ws.on('close', closeAll);
  ws.on('error', closeAll);
  function handleUdpPayload(buf) {
    let off = 0;
    while (off + 2 <= buf.length) {
      const len = buf.readUInt16BE(off); off += 2;
      if (off + len > buf.length) break;
      const pkt = buf.subarray(off, off + len); off += len;
      if (pkt.length < 3) continue;
      const port = pkt.readUInt16BE(0);
      const atype = pkt[2];
      let host, hdrLen;
      if (atype === 0x01) { if (pkt.length < 7) continue; host = Array.from(pkt.subarray(3, 7)).join('.'); hdrLen = 7; }
      else if (atype === 0x02) { if (pkt.length < 4) continue; const l = pkt[3]; if (pkt.length < 4 + l) continue; host = pkt.subarray(4, 4 + l).toString('utf8'); hdrLen = 4 + l; }
      else if (atype === 0x03) { if (pkt.length < 19) continue; host = formatIPv6(pkt.subarray(3, 19)); hdrLen = 19; }
      else continue;
      const data = pkt.subarray(hdrLen);
      try { target.send(data, port, host); } catch (e) { /* ignore */ }
    }
  }
  function setupTarget(parsed) {
    isUdp = parsed.cmd === 0x02;
    if (parsed.cmd !== 0x01 && parsed.cmd !== 0x02) { ws.close(); return; }
    if (ws.readyState === 1) ws.send(Buffer.from([0x00, 0x00]));
    if (!isUdp) {
      const sock = net.connect(parsed.port, parsed.host);
      target = sock;
      sock.once('connect', () => { if (parsed.data.length) sock.write(parsed.data); });
      sock.on('data', (chunk) => { if (ws.readyState === 1) ws.send(chunk); });
      sock.on('error', closeAll);
      sock.on('close', closeAll);
      ws.on('message', (msg) => {
        const buf = Buffer.from(msg);
        if (!sock.destroyed) sock.write(buf);
      });
    } else {
      udpTarget = { host: parsed.host, port: parsed.port };
      const udp = dgram.createSocket('udp4');
      target = udp;
      udp.on('message', (msg, rinfo) => {
        if (ws.readyState !== 1) return;
        const payload = Buffer.concat([udpAddrBuf(rinfo.address, rinfo.port), msg]);
        const lenBuf = Buffer.alloc(2);
        lenBuf.writeUInt16BE(payload.length);
        ws.send(Buffer.concat([lenBuf, payload]));
      });
      udp.on('error', closeAll);
      ws.on('message', (msg) => handleUdpPayload(Buffer.from(msg)));
      if (parsed.data.length) handleUdpPayload(parsed.data);
      void udpTarget;
    }
  }
  function onFirstChunk(chunk) {
    headerBuf = Buffer.concat([headerBuf, chunk]);
    const parsed = parseVlessHeader(headerBuf);
    if (parsed === null) return;
    headerBuf = Buffer.alloc(0);
    if (parsed.error) { ws.close(); return; }
    headerDone = true;
    setupTarget(parsed);
  }
  const proto = req.headers['sec-websocket-protocol'];
  if (proto) {
    try {
      const early = Buffer.from(
        String(proto).split(',')[0].trim().replace(/-/g, '+').replace(/_/g, '/'),
        'base64'
      );
      if (early.length) onFirstChunk(early);
    } catch (e) { /* not early data; ignore */ }
  }
  if (!headerDone) {
    ws.once('message', (msg) => onFirstChunk(Buffer.from(msg)));
  }
}
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(404);
  res.end();
});
const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (e) { /* ignore */ }
  if (pathname !== WS_PATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => handleConnection(ws, req));
});
server.listen(PORT, '0.0.0.0');
