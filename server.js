// Step 3-6: TCP File Transfer Server (framing, backpressure, progress, SHA-256, multi-client)
// Uses only Node.js built-in modules: net, fs, path, crypto.

const crypto = require('crypto');
const fs = require('fs');
const net = require('net');
const path = require('path');

const PORT = Number(process.env.PORT || process.argv[2] || 4000);
const HOST = process.env.HOST || '0.0.0.0';
const RECEIVE_DIR = path.join(__dirname, 'received');
const MAX_HEADER_BYTES = 1024 * 1024; // 1 MB safety cap on JSON header size
const PROGRESS_INTERVAL_MS = 200; // Throttle terminal progress output

// Ensure ./received exists before accepting connections.
fs.mkdirSync(RECEIVE_DIR, { recursive: true });

let nextClientId = 1;
const activePaths = new Set();

/**
 * Formats byte counts, speed (MB/s), and ETA into a readable progress string.
 */
function formatProgress(bytes, totalBytes, startTimeMs) {
  const elapsedSec = Math.max((Date.now() - startTimeMs) / 1000, 0.001);
  const percent = totalBytes > 0 ? Math.min((bytes / totalBytes) * 100, 100) : 100;
  const speedMBps = bytes / (1024 * 1024) / elapsedSec;
  const remainingMB = Math.max(totalBytes - bytes, 0) / (1024 * 1024);
  const etaSec = speedMBps > 0 ? remainingMB / speedMBps : 0;

  return `${percent.toFixed(1)}% | ${speedMBps.toFixed(2)} MB/s | ETA ${etaSec.toFixed(1)}s`;
}

/**
 * Picks a safe destination path inside ./received, avoiding path traversal
 * and preventing concurrent clients from overwriting the same filename.
 */
function resolveSafeOutputPath(rawFilename, clientId) {
  const safeName = path.basename(rawFilename || `file_${clientId}`);
  const parsed = path.parse(safeName);
  let candidate = path.join(RECEIVE_DIR, safeName);
  let suffix = 1;

  while (activePaths.has(candidate) || fs.existsSync(candidate)) {
    candidate = path.join(RECEIVE_DIR, `${parsed.name}_${clientId}_${suffix}${parsed.ext}`);
    suffix += 1;
  }

  activePaths.add(candidate);
  return candidate;
}

// allowHalfOpen: true keeps the server's write stream open after the client
// calls socket.end() (sends FIN), so the server can finish flushing to disk
// and send back "OK" or "CORRUPT" before closing its own side.
const server = net.createServer({ allowHalfOpen: true }, (socket) => {
  const clientId = nextClientId++;
  const clientAddr = `${socket.remoteAddress}:${socket.remotePort}`;
  console.log(`[server][#${clientId}] Connected: ${clientAddr}`);

  // Per-connection state machine for TCP stream framing:
  // 'HEADER_LEN' -> 'HEADER_JSON' -> 'FILE_DATA' -> 'DONE'
  let state = 'HEADER_LEN';
  let buffer = Buffer.alloc(0);
  let headerLength = 0;
  let header = null;

  let outPath = null;
  let writeStream = null;
  let hash = null;
  let bytesReceived = 0;
  let startTimeMs = 0;
  let lastProgressMs = 0;
  let finished = false;

  function cleanupPartialFile() {
    if (writeStream) {
      writeStream.destroy();
      writeStream = null;
    }
    if (outPath) {
      activePaths.delete(outPath);
      if (fs.existsSync(outPath)) {
        fs.unlink(outPath, () => {});
      }
    }
  }

  function finalizeTransfer() {
    if (finished) return;
    finished = true;
    state = 'DONE';

    console.log(
      `[server][#${clientId} ${header.filename}] ${formatProgress(bytesReceived, header.fileSize, startTimeMs)}`
    );

    // Wait for all buffered chunks to flush to disk before verifying hash & replying.
    writeStream.end(() => {
      activePaths.delete(outPath);
      const actualSha256 = hash.digest('hex');
      const isValid = actualSha256 === header.sha256;
      const reply = isValid ? 'OK' : 'CORRUPT';

      console.log(
        `[server][#${clientId} ${header.filename}] Saved to ${path.relative(__dirname, outPath)} | SHA-256: ${reply}`
      );

      // Send verification result and close the write side of the socket cleanly.
      socket.end(reply);
    });
  }

  function processFileChunk(chunk) {
    if (chunk.length === 0) return;

    // Only consume up to the declared fileSize so trailing bytes are ignored.
    const remaining = header.fileSize - bytesReceived;
    const slice = chunk.length > remaining ? chunk.subarray(0, remaining) : chunk;

    if (slice.length > 0) {
      bytesReceived += slice.length;
      hash.update(slice);

      // Backpressure: pause the TCP socket if the OS/disk write buffer is full.
      if (!writeStream.write(slice)) {
        socket.pause();
      }

      const now = Date.now();
      if (now - lastProgressMs >= PROGRESS_INTERVAL_MS && bytesReceived < header.fileSize) {
        lastProgressMs = now;
        console.log(
          `[server][#${clientId} ${header.filename}] ${formatProgress(bytesReceived, header.fileSize, startTimeMs)}`
        );
      }
    }

    if (bytesReceived >= header.fileSize) {
      finalizeTransfer();
    }
  }

  socket.on('data', (chunk) => {
    if (state === 'FILE_DATA') {
      processFileChunk(chunk);
      return;
    }
    if (state === 'DONE') {
      return;
    }

    // Accumulate incoming bytes because TCP may split or coalesce packets arbitrarily.
    buffer = Buffer.concat([buffer, chunk]);

    if (state === 'HEADER_LEN' && buffer.length >= 4) {
      headerLength = buffer.readUInt32BE(0);
      buffer = buffer.subarray(4);

      if (headerLength === 0 || headerLength > MAX_HEADER_BYTES) {
        console.error(`[server][#${clientId}] Invalid header length: ${headerLength}`);
        socket.destroy();
        return;
      }
      state = 'HEADER_JSON';
    }

    if (state === 'HEADER_JSON' && buffer.length >= headerLength) {
      const jsonBytes = buffer.subarray(0, headerLength);
      // Keep any remaining bytes: header and file data can arrive in the same TCP packet!
      const leftover = buffer.subarray(headerLength);
      buffer = Buffer.alloc(0);

      try {
        header = JSON.parse(jsonBytes.toString('utf8'));
      } catch (err) {
        console.error(`[server][#${clientId}] Malformed JSON header: ${err.message}`);
        socket.destroy();
        return;
      }

      if (
        typeof header.filename !== 'string' ||
        typeof header.fileSize !== 'number' ||
        header.fileSize < 0 ||
        typeof header.sha256 !== 'string'
      ) {
        console.error(`[server][#${clientId}] Invalid header fields`);
        socket.destroy();
        return;
      }

      outPath = resolveSafeOutputPath(header.filename, clientId);
      writeStream = fs.createWriteStream(outPath);
      hash = crypto.createHash('sha256');
      startTimeMs = Date.now();
      lastProgressMs = startTimeMs;
      state = 'FILE_DATA';

      writeStream.on('drain', () => {
        socket.resume();
      });

      writeStream.on('error', (err) => {
        console.error(`[server][#${clientId}] Disk write error: ${err.message}`);
        cleanupPartialFile();
        socket.destroy();
      });

      console.log(
        `[server][#${clientId}] Receiving "${header.filename}" (${header.fileSize} bytes)`
      );

      if (header.fileSize === 0) {
        finalizeTransfer();
        return;
      }

      if (leftover.length > 0) {
        processFileChunk(leftover);
      }
    }
  });

  socket.on('end', () => {
    if (!finished && state === 'FILE_DATA' && bytesReceived < header.fileSize) {
      console.error(
        `[server][#${clientId}] Connection dropped mid-transfer (${bytesReceived}/${header.fileSize} bytes)`
      );
      cleanupPartialFile();
    }
  });

  socket.on('close', (hadError) => {
    if (!finished) {
      if (state === 'FILE_DATA' && bytesReceived < header.fileSize) {
        console.error(
          `[server][#${clientId}] Connection closed mid-transfer (${bytesReceived}/${header.fileSize} bytes)`
        );
      }
      cleanupPartialFile();
    }
    console.log(`[server][#${clientId}] Disconnected${hadError ? ' (with error)' : ''}`);
  });

  socket.on('error', (err) => {
    console.error(`[server][#${clientId}] Socket error: ${err.message}`);
    cleanupPartialFile();
  });
});

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`[server] Error: Port ${PORT} is already in use.`);
  } else {
    console.error(`[server] Server error: ${err.message}`);
  }
  process.exit(1);
});

server.listen(PORT, HOST, () => {
  console.log(`[server] Listening on ${HOST}:${PORT}, saving files to ${RECEIVE_DIR}`);
});
