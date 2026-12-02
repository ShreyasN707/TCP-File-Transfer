# Simple TCP File Transfer Tool (Node.js)

A minimal, zero-dependency TCP file transfer tool built with Node.js built-in modules (`net`, `fs`, `path`, `crypto`) to demonstrate core computer networking fundamentals.

## Files

- [`server.js`](server.js): Multi-client TCP server listening on a configurable port, saving received files to `./received`.
- [`client.js`](client.js): CLI client (`node client.js <host> <port> <filepath>`).
- [`web.js`](web.js) + [`public/index.html`](public/index.html): Optional zero-dependency web frontend (`http://127.0.0.1:3000`) that bridges browser uploads to the TCP server and lists `./received`.
- [`protocol.md`](protocol.md): Wire-format specification of the custom length-prefixed protocol.

## How to Run

Using the `backedrunner` conda environment:

1. **Start the server** (defaults to port `4000`, or pass a custom port as `PORT=5000` or as an argument):
   ```bash
   conda run -n backedrunner node server.js 4000
   ```

2. **Send a file from a client** (in another terminal):
   ```bash
   conda run -n backedrunner node client.js 127.0.0.1 4000 /path/to/file.bin
   ```

3. **Or use the web frontend** (with `server.js` running):
   ```bash
   conda run --no-capture-output -n backedrunner node web.js 3000
   ```
   Then open `http://127.0.0.1:3000` in your browser.

4. **Test multiple concurrent clients** sending to the same server:
   ```bash
   conda run -n backedrunner node client.js 127.0.0.1 4000 file1.bin &
   conda run -n backedrunner node client.js 127.0.0.1 4000 file2.bin &
   conda run -n backedrunner node client.js 127.0.0.1 4000 file3.bin &
   wait
   ```

Received files are saved in `./received/`.

## How It Works

- **TCP (Transmission Control Protocol):** A reliable, ordered, connection-oriented transport protocol. Unlike UDP, TCP guarantees that every byte arrives in the exact order it was sent without silent corruption or loss—or else the connection errors out.
- **Ports:** A 16-bit number (`1`–`65535`) that identifies a specific application or service on a machine. The server binds to a known port (e.g., `4000`) so clients know where to connect, while the OS assigns each client connection a temporary ephemeral port.
- **Sockets:** An endpoint for two-way communication between two programs over a network. In Node.js, `net.createServer` gives you a `net.Socket` for each connected client, allowing the server to handle multiple clients concurrently.
- **Framing:** TCP is a *byte stream*, not a message stream—it has no built-in concept of "end of header" or "message boundary." One `socket.write()` might arrive in multiple `data` events, or two `socket.write()` calls (header + first file chunk) might arrive in a single `data` event. We solve this with **length-prefix framing**: sending a fixed 4-byte integer telling the receiver how many bytes of JSON header to read before switching to raw file bytes.
- **Chunking & Backpressure:** Reading a 1 GB file into memory all at once would crash or exhaust RAM. Instead, we stream the file in **64 KB chunks**. If the network or disk is slower than the reader, Node's `write()` returns `false`, signaling **backpressure**—we `pause()` the reader and wait for the `'drain'` event before calling `resume()`.
