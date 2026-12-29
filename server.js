'use strict';
/* Таверна Мастера — сервер общих сессий.
   Без внешних зависимостей: только Node (>=18).
   Состояние сессии хранится в памяти и сбрасывается в data/sessions.json.
   Обновления рассылаются всем подключённым через Server-Sent Events. */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');

const PORT = process.env.PORT || 8080;
const PUBLIC_DIR = path.join(__dirname, 'public');
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'sessions.json');

/* ---------- хранилище ---------- */
let sessions = {};
try {
  sessions = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')) || {};
} catch (e) {
  sessions = {};
}

let saveTimer = null;
function persist() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(DATA_FILE, JSON.stringify(sessions));
    } catch (e) {
      console.error('Не удалось сохранить сессии:', e.message);
    }
  }, 400);
}

/* ---------- потоки SSE ---------- */
const streams = new Map(); // code -> Set<{ cid, res }>

function broadcast(code, senderCid, payload) {
  const set = streams.get(code);
  if (!set) return;
  const frame = 'data: ' + JSON.stringify(payload) + '\n\n';
  for (const c of set) {
    if (senderCid && c.cid === senderCid) continue;
    try { c.res.write(frame); } catch (e) { /* соединение закрылось */ }
  }
}

/* ---------- утилиты ответов ---------- */
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.ico': 'image/x-icon'
};

function sendText(res, code, text, type) {
  res.writeHead(code, { 'Content-Type': type || 'text/plain; charset=utf-8' });
  res.end(text);
}

function sendJson(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(obj));
}

/* ---------- сервер ---------- */
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://localhost');
  const p = u.pathname;

  /* поток обновлений */
  if (p === '/api/stream') {
    const code = String(u.searchParams.get('code') || '').toUpperCase();
    const cid = String(u.searchParams.get('cid') || '');

    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write('retry: 2000\n\n');

    let set = streams.get(code);
    if (!set) { set = new Set(); streams.set(code, set); }
    const entry = { cid, res };
    set.add(entry);

    if (sessions[code]) {
      res.write('data: ' + JSON.stringify({ session: sessions[code] }) + '\n\n');
    }

    const ping = setInterval(() => {
      try { res.write(': ping\n\n'); } catch (e) {}
    }, 20000);

    req.on('close', () => {
      clearInterval(ping);
      set.delete(entry);
      if (!set.size) streams.delete(code);
    });
    return;
  }

  /* получить сессию по коду */
  if (p === '/api/session') {
    const code = String(u.searchParams.get('code') || '').toUpperCase();
    return sendJson(res, 200, { session: sessions[code] || null });
  }

  /* принять новое состояние сессии и разослать остальным */
  if (p === '/api/update' && req.method === 'POST') {
    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (body.length > 8e6) req.destroy(); // защита от слишком больших картинок
    });
    req.on('end', () => {
      let msg;
      try { msg = JSON.parse(body); } catch (e) { return sendJson(res, 400, { error: 'bad json' }); }
      const code = String(msg.code || '').toUpperCase();
      if (!code) return sendJson(res, 400, { error: 'no code' });

      if (msg.del) {
        delete sessions[code];
        persist();
        broadcast(code, msg.cid, { deleted: true });
        return sendJson(res, 200, { ok: true });
      }

      if (!msg.session) return sendJson(res, 400, { error: 'no session' });

      sessions[code] = msg.session;
      persist();
      broadcast(code, msg.cid, { session: msg.session });
      return sendJson(res, 200, { ok: true });
    });
    return;
  }

  /* статика */
  const rel = p === '/' ? '/index.html' : p;
  const safe = path.normalize(rel).replace(/^(\.\.[\/\\])+/, '');
  const file = path.join(PUBLIC_DIR, safe);

  if (!file.startsWith(PUBLIC_DIR)) return sendText(res, 403, 'Forbidden');

  fs.readFile(file, (err, data) => {
    if (err) return sendText(res, 404, 'Not found');
    const type = MIME[path.extname(file).toLowerCase()] || 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': type, 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

server.listen(PORT, () => {
  console.log('Таверна Мастера запущена: http://localhost:' + PORT);
});
