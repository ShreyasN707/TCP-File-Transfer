// Step 3-6: TCP File Transfer Client
// CLI usage: node client.js <host> <port> <filepath>
// Uses only Node.js built-in modules: net, fs, path, crypto.

const crypto = require('crypto');
const fs = require('fs');
const net = require('net');
const path = require('path');

const CHUNK_SIZE = 64 * 1024; // 64 KB chunks
const PROGRESS_INTERVAL_MS = 100;

const host = process.argv[2];
const port = Number(process.argv[3]);
const filepath = process.argv[4];

if (!host || !Number.isInteger(port) || port <= 0 || !filepath) {
  console.error('Usage: node client.js <host> <port> <filepath>');
  process.exit(1);
}

/**
 * Streams the file once to compute its SHA-256 hex digest before sending.
 */
function computeFileSha256(filePath) {
  return new Promise((resolve, reject) => {
    const hash = crypto.createHash('sha256');
    const stream = fs.createReadStream(filePath, { highWaterMark: CHUNK_SIZE });
    stream.on('data', (chunk) => hash.update(chunk));
    stream.on('end', () => resolve(hash.digest('hex')));
    stream.on('error', reject);
  });
}

/**
 * Formats progress %, speed (MB/s), and ETA for terminal display.
 */
function formatProgress(bytes, totalBytes, startTimeMs) {
  const elapsedSec = Math.max((Date.now() - startTimeMs) / 1000, 0.001);
  const percent = totalBytes > 0 ? Math.min((bytes / totalBytes) * 100, 100) : 100;
  const speedMBps = bytes / (1024 * 1024) / elapsedSec;
  const remainingMB = Math.max(totalBytes - bytes, 0) / (1024 * 1024);
  const etaSec = speedMBps > 0 ? remainingMB / speedMBps : 0;

  return `${percent.toFixed(1)}% | ${speedMBps.toFixed(2)} MB/s | ETA ${etaSec.toFixed(1)}s`;
}

function renderProgress(line) {
  if (process.stdout.isTTY) {
    process.stdout.write(`\r${line}   `);
  } else {
    console.log(line);
  }
}

async function main() {
  let stats;
  try {
    stats = fs.statSync(filepath);
    if (!stats.isFile()) {
      console.error(`[client] Error: "${filepath}" is not a regular file.`);
      process.exit(1);
    }
  } catch (err) {
    console.error(`[client] Error reading "${filepath}": ${err.message}`);
    process.exit(1);
  }

  const filename = path.basename(filepath);
  const fileSize = stats.size;
  console.log(`[client] Hashing "${filename}" (${fileSize} bytes)...`);
  const sha256 = await computeFileSha256(filepath);

  // Build framed header: [4-byte UInt32BE length][UTF-8 JSON payload]
  const headerJson = JSON.stringify({
    filename,
    fileSize,
    chunkSize: CHUNK_SIZE,
    sha256,
  });
  const headerPayload = Buffer.from(headerJson, 'utf8');
  const lengthPrefix = Buffer.alloc(4);
  lengthPrefix.writeUInt32BE(headerPayload.length, 0);
  const framedHeader = Buffer.concat([lengthPrefix, headerPayload]);

  let bytesSent = 0;
  let startTimeMs = 0;
  let lastProgressMs = 0;
  let serverReply = '';
  let transferFinished = false;
  let readStream = null;

  const socket = net.createConnection({ host, port }, () => {
    console.log(`[client] Connected to ${host}:${port}. Sending "${filename}"...`);
    startTimeMs = Date.now();
    lastProgressMs = startTimeMs;

    // Send the 4-byte length prefix + JSON header first.
    socket.write(framedHeader);

    if (fileSize === 0) {
      renderProgress(`[client] ${filename}: ${formatProgress(0, 0, startTimeMs)}`);
      if (process.stdout.isTTY) process.stdout.write('\n');
      socket.end();
      return;
    }

    readStream = fs.createReadStream(filepath, { highWaterMark: CHUNK_SIZE });

    readStream.on('data', (chunk) => {
      bytesSent += chunk.length;

      // Backpressure: if TCP send buffer is full, pause disk reads until 'drain'.
      if (!socket.write(chunk)) {
        readStream.pause();
      }

      const now = Date.now();
      if (now - lastProgressMs >= PROGRESS_INTERVAL_MS && bytesSent < fileSize) {
        lastProgressMs = now;
        renderProgress(`[client] ${filename}: ${formatProgress(bytesSent, fileSize, startTimeMs)}`);
      }
    });

    readStream.on('end', () => {
      renderProgress(`[client] ${filename}: ${formatProgress(bytesSent, fileSize, startTimeMs)}`);
      if (process.stdout.isTTY) process.stdout.write('\n');
      // Half-close write side so the server knows no more bytes are coming,
      // while keeping read side open to receive "OK" or "CORRUPT".
      socket.end();
    });

    readStream.on('error', (err) => {
      console.error(`\n[client] File read error: ${err.message}`);
      socket.destroy();
      process.exitCode = 1;
    });
  });

  socket.on('drain', () => {
    if (readStream) {
      readStream.resume();
    }
  });

  socket.on('data', (chunk) => {
    serverReply += chunk.toString('utf8');
  });

  socket.on('end', () => {
    const reply = serverReply.trim();
    if (reply === 'OK' || reply === 'CORRUPT') {
      transferFinished = true;
      console.log(`[client] Server verification: ${reply}`);
      if (reply !== 'OK') {
        process.exitCode = 1;
      }
    }
  });

  socket.on('close', (hadError) => {
    if (!transferFinished && !hadError) {
      console.error('\n[client] Error: Connection dropped mid-transfer before server confirmation.');
      if (readStream) readStream.destroy();
      process.exitCode = 1;
    }
  });

  socket.on('error', (err) => {
    if (readStream) readStream.destroy();
    if (err.code === 'ECONNREFUSED') {
      console.error(`[client] Error: Connection refused at ${host}:${port}. Is the server running?`);
    } else {
      console.error(`\n[client] Connection error: ${err.message}`);
    }
    transferFinished = true; // Avoid duplicate message in 'close'
    process.exitCode = 1;
  });
}

main().catch((err) => {
  console.error(`[client] Unexpected error: ${err.message}`);
  process.exit(1);
});
