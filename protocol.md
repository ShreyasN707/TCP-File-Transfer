# TCP File Transfer Protocol

A minimal application-layer protocol running directly over a raw TCP socket.

## Wire Format

```
+-------------------+------------------------+------------------------------+
| 4-byte UInt32BE   | JSON Header (UTF-8)    | Raw File Bytes               |
| headerLength = N  | N bytes                | fileSize bytes               |
+-------------------+------------------------+------------------------------+
```

1. **Header Length Prefix (4 bytes)**
   - Unsigned 32-bit big-endian integer (`UInt32BE`) specifying the byte length `N` of the JSON header.
   - Maximum allowed header size is 1 MB (`1048576` bytes).

2. **JSON Header (`N` bytes, UTF-8)**
   ```json
   {
     "filename": "example.bin",
     "fileSize": 1048576,
     "chunkSize": 65536,
     "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
   }
   ```
   - `filename`: Base name of the file (sanitized on the server with `path.basename` to prevent directory traversal).
   - `fileSize`: Exact number of payload bytes to follow.
   - `chunkSize`: Chunk size used by the client (`65536` bytes / 64 KB).
   - `sha256`: Hex-encoded SHA-256 digest of the file computed by the client before transfer.

3. **File Payload (`fileSize` bytes)**
   - Streamed by the client in 64 KB chunks using `fs.createReadStream`.
   - Backpressure is handled on both sides via `stream.pause()`, `stream.resume()`, and the `'drain'` event.
   - Because TCP is an unframed byte stream, the server buffers incoming bytes until it has read the 4-byte prefix and `N`-byte JSON header, and immediately forwards any leftover bytes in the same packet into the file writer.

4. **Verification Reply & Clean Shutdown**
   - Once the server receives exactly `fileSize` bytes and flushes them to `./received/<filename>`, it compares the computed SHA-256 against `header.sha256`.
   - Server sends `"OK"` if the hashes match, or `"CORRUPT"` if they do not, then closes its write stream (`socket.end(reply)`).
   - Both sides close the TCP connection cleanly.
