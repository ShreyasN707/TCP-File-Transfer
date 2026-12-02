// Minimal zero-dependency HTTP bridge + frontend for the TCP file transfer tool.
// Uses only Node.js built-in modules: http, net, fs, path, crypto, os.

const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const net = require('net');
const os = require('os');
const path = require('path');

const WEB_PORT = Number(process.env.WEB_PORT || process.argv[2] || 3000);
const RECEIVE_DIR = path.join(__dirname, 'received');
const INDEX_HTML_PATH = path.join(__dirname, 'public', 'index.html');
const CHUNK_SIZE = 64 * 1024;

fs.mkdirSync(RECEIVE_DIR, { recursive: true });

function sendJson(res, statusCode, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

/**
 * Streams a file on disk to the TCP server using our exact protocol:
 * [4-byte UInt32BE length][JSON header][64 KB file chunks] -> "OK" | "CORRUPT"
 */
function sendFileOverTcp(filePath, filename, host, port) {
  return new Promise((resolve, reject) => {
    const stats = fs.statSync(filePath);
    const fileSize = stats.size;

    const hash = crypto.createHash('sha256');
    const hashStream = fs.createReadStream(filePath, { highWaterMark: CHUNK_SIZE });
    hashStream.on('data', (c) => hash.update(c));
    hashStream.on('error', reject);
    hashStream.on('end', () => {
      const sha256 = hash.digest('hex');
      const headerPayload = Buffer.from(
        JSON.stringify({ filename, fileSize, chunkSize: CHUNK_SIZE, sha256 }),
        'utf8'
      );
      const lengthPrefix = Buffer.alloc(4);
      lengthPrefix.writeUInt32BE(headerPayload.length, 0);
      const framedHeader = Buffer.concat([lengthPrefix, headerPayload]);

      const startMs = Date.now();
      let reply = '';
      let done = false;
      let readStream = null;

      const socket = net.createConnection({ host, port }, () => {
        socket.write(framedHeader);
        if (fileSize === 0) {
          socket.end();
          return;
        }
        readStream = fs.createReadStream(filePath, { highWaterMark: CHUNK_SIZE });
        readStream.on('data', (chunk) => {
          if (!socket.write(chunk)) readStream.pause();
        });
        readStream.on('end', () => socket.end());
        readStream.on('error', (err) => {
          socket.destroy();
          if (!done) { done = true; reject(err); }
        });
      });

      socket.on('drain', () => {
        if (readStream) readStream.resume();
      });

      socket.on('data', (chunk) => {
        reply += chunk.toString('utf8');
      });

      socket.on('end', () => {
        if (done) return;
        done = true;
        const trimmed = reply.trim();
        const elapsedSec = Math.max((Date.now() - startMs) / 1000, 0.001);
        const speedMBps = (fileSize / (1024 * 1024) / elapsedSec).toFixed(2);
        resolve({
          ok: trimmed === 'OK',
          reply: trimmed,
          filename,
          fileSize,
          sha256,
          speedMBps,
        });
      });

      socket.on('error', (err) => {
        if (readStream) readStream.destroy();
        if (done) return;
        done = true;
        if (err.code === 'ECONNREFUSED') {
          reject(new Error(`Connection refused at ${host}:${port}. Is server.js running?`));
        } else {
          reject(err);
        }
      });
    });
  });
}

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];

  // Serve the single-page frontend.
  if (req.method === 'GET' && urlPath === '/') {
    fs.readFile(INDEX_HTML_PATH, (err, html) => {
      if (err) {
        res.writeHead(500);
        res.end('Failed to load UI');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(html);
    });
    return;
  }

  // List files saved in ./received.
  if (req.method === 'GET' && urlPath === '/api/received') {
    fs.readdir(RECEIVE_DIR, (err, entries) => {
      if (err) return sendJson(res, 500, { error: err.message });
      const files = entries
        .map((name) => {
          const full = path.join(RECEIVE_DIR, name);
          try {
            const st = fs.statSync(full);
            return st.isFile() ? { name, size: st.size, mtimeMs: st.mtimeMs } : null;
          } catch {
            return null;
          }
        })
        .filter(Boolean)
        .sort((a, b) => b.mtimeMs - a.mtimeMs);
      sendJson(res, 200, files);
    });
    return;
  }

  // Download a file from ./received.
  if (req.method === 'GET' && urlPath.startsWith('/api/received/')) {
    const requested = decodeURIComponent(urlPath.slice('/api/received/'.length));
    const safeName = path.basename(requested);
    const fullPath = path.join(RECEIVE_DIR, safeName);
    if (!fs.existsSync(fullPath)) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    res.writeHead(200, {
      'Content-Disposition': `attachment; filename="${safeName.replace(/"/g, '')}"`,
      'Content-Type': 'application/octet-stream',
    });
    fs.createReadStream(fullPath).pipe(res);
    return;
  }

  // Accept raw file body from browser, buffer to temp file, and forward over TCP.
  if (req.method === 'POST' && urlPath === '/api/send') {
    const rawName = req.headers['x-filename'] ? decodeURIComponent(req.headers['x-filename']) : 'upload.bin';
    const filename = path.basename(rawName);
    const host = String(req.headers['x-host'] || '127.0.0.1');
    const port = Number(req.headers['x-port'] || 4000);

    if (!Number.isInteger(port) || port <= 0 || port > 65535) {
      sendJson(res, 400, { ok: false, error: 'Invalid target TCP port' });
      return;
    }

    const tmpPath = path.join(os.tmpdir(), `tcp_upload_${Date.now()}_${Math.random().toString(36).slice(2)}`);
    const tmpWrite = fs.createWriteStream(tmpPath);

    req.pipe(tmpWrite);

    tmpWrite.on('finish', async () => {
      try {
        const result = await sendFileOverTcp(tmpPath, filename, host, port);
        sendJson(res, result.ok ? 200 : 500, result);
      } catch (err) {
        sendJson(res, 502, { ok: false, error: err.message });
      } finally {
        fs.unlink(tmpPath, () => {});
      }
    });

    tmpWrite.on('error', (err) => {
      fs.unlink(tmpPath, () => {});
      sendJson(res, 500, { ok: false, error: err.message });
    });
    return;
  }

  res.writeHead(404);
  res.end('Not found');
});

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`[web] Error: Port ${WEB_PORT} is already in use.`);
  } else {
    console.error(`[web] Error: ${err.message}`);
  }
  process.exit(1);
});

server.listen(WEB_PORT, '127.0.0.1', () => {
  console.log(`[web] Frontend running at http://127.0.0.1:${WEB_PORT}`);
});
