# BitTorrent Simulation

## Project Explanation

### What Is This Project?

This project is a **Java-based simulation of the BitTorrent peer-to-peer (P2P) file-sharing protocol**. It simulates a small network of 5 peers (nodes) that collaboratively share a file without any central server. One peer starts with the complete file; the others acquire it piece-by-piece directly from their neighbours, following the real BitTorrent wire protocol.

This is an academic implementation designed to demonstrate the core algorithms and networking mechanics that make BitTorrent one of the most efficient large-file distribution systems ever devised.

---

### Why BitTorrent?

Traditional file downloads rely on a single server — if the server is slow or overloaded, everyone suffers. BitTorrent solves this by having every downloader simultaneously become an uploader. The more peers that have (parts of) the file, the faster everyone downloads. Key ideas:

- **Piece-based transfer** — the file is split into fixed-size chunks; peers can download different pieces from different neighbours in parallel.
- **Tit-for-tat incentive** — peers prefer to upload to those who upload back to them (the *choking* mechanism), discouraging leeching.
- **Rarest-first selection** — pieces that fewer peers have are requested first, improving availability across the swarm.

---

### Architecture Overview

```
┌─────────────────────────────────────────────────────┐
│                   PeerProcess                       │
│                                                     │
│  Thread t1 ── startServer()  ← accept connections  │
│  Thread t2 ── read()         ← handle all messages  │
│  Thread t3 ── unchokingInterval()   ← every n sec  │
│  Thread t4 ── optimisticUnchokedInterval() ← m sec  │
└─────────────────────────────────────────────────────┘
         │ connects to / accepts from
         ▼
  ┌────────────────────────────────────┐
  │  Per-socket TCP connection         │
  │  • One ObjectOutputStream (reused) │
  │  • One ObjectInputStream  (reused) │
  └────────────────────────────────────┘
```

Each peer runs **four threads**:

| Thread | Role |
|--------|------|
| `t1` — Server | Listens for incoming TCP connections; registers streams and sends the handshake |
| `t2` — Reader | Polls all open sockets for messages; dispatches to the appropriate handler |
| `t3` — Unchoke Timer | Fires every `UnchokingInterval` seconds; triggers preferred-neighbour re-selection |
| `t4` — Opt. Unchoke Timer | Fires every `OptimisticUnchokingInterval` seconds; triggers random unchoke |

---

### Key Components

| Class | Responsibility |
|-------|----------------|
| `PeerProcess` | Core peer logic — connection management, message handling, piece tracking, neighbour selection |
| `StartPeer` | Unified entry point — parses config files and wires up all four threads for any peer ID |
| `Message` | Serializable wire message carrying type, index, payload (`byte[]`), and bitfield |
| `HandshakeMessage` | Opening handshake carrying the peer ID and the protocol header string |
| `Constants` | Interface defining the 8 BitTorrent message type constants (CHOKE, UNCHOKE, …, PIECE) |
| `MyCustomFormater` | Minimal log formatter — one line per event, no timestamp clutter |
| `BitTorrentTest` | 13-group, 46-assertion standalone test suite |

---

### Configuration Files

#### `Common.cfg`
Shared settings applied to all peers:

```
NumberOfPreferredNeighbors  2       # max simultaneously unchoked peers
UnchokingInterval           5       # seconds between neighbour re-selection
OptimisticUnchokingInterval 15      # seconds between optimistic unchoke
FileName                    tree.jpg
FileSize                    24301474  # bytes
PieceSize                   32768     # bytes per piece (~741 pieces total)
```

#### `PeerInfo.cfg`
One line per peer — `<ID>  <hostname>  <port>  <hasFile>`:

```
1001  lin114-00.cise.ufl.edu  6008  1   ← starts with the file
1002  lin114-01.cise.ufl.edu  6008  0
1003  lin114-02.cise.ufl.edu  6008  0
1004  lin114-03.cise.ufl.edu  6008  0
1005  lin114-04.cise.ufl.edu  6008  0
```

Peers are listed in start order. Each peer connects to all peers listed *before* it and starts a server for peers that will start *after* it.

---

### Message Flow

```
Peer A (has file)                       Peer B (wants file)
─────────────────                       ───────────────────
                    ←── TCP connect ───
HANDSHAKE(1001) ──────────────────────►
                    ◄──────────────── HANDSHAKE(1002)
BITFIELD("1111…") ────────────────────►
                    ◄──────────────── BITFIELD("0000…")
                    ◄──────────────── INTERESTED
UNCHOKE ───────────────────────────►
                    ◄──────────────── REQUEST(piece=5)
PIECE(5, data) ───────────────────────►
                                       store piece 5, update bitfield
                    ◄──────────────── HAVE("0000…1…")
                    ◄──────────────── REQUEST(piece=12)
  … continues until B has all pieces …
```

---

### Choking Algorithm

Every `UnchokingInterval` seconds:
1. Measure download rate from each peer (bytes received / elapsed time)
2. Select the top `NumberOfPreferredNeighbors` peers by rate → **unchoke** them
3. Send `CHOKE` to all others
4. Reset rate counters for the next interval

Every `OptimisticUnchokingInterval` seconds:
- Pick one random peer that is **not** already preferred → **optimistically unchoke** it
- This gives new peers a chance to prove themselves and prevents the network from getting stuck

---

## [Full Protocol Specification](https://drive.google.com/file/d/12MCD2RFjkV0vSQJS7VdEpUd7bwdOp-Fd/view?usp=share_link)

## Instructions to Run

From the project source directory:

```bash
cd BitTorrent/BitTorrents/src
```

### Option A — Unified entry point (recommended)

Run any peer by passing its ID as the sole argument:

```bash
java bitTorrents.StartPeer 1001
java bitTorrents.StartPeer 1002
java bitTorrents.StartPeer 1003
java bitTorrents.StartPeer 1004
java bitTorrents.StartPeer 1005
```

### Option B — Legacy per-peer commands (still supported)

The original per-peer classes now delegate to `StartPeer` internally:

```bash
java bitTorrents/peer_1001/PeerProcess1001 1001
java bitTorrents/peer_1002/PeerProcess1002 1002
java bitTorrents/peer_1003/PeerProcess1003 1003
java bitTorrents/peer_1004/PeerProcess1004 1004
java bitTorrents/peer_1005/PeerProcess1005 1005
```

## Running the Automated Tests

```bash
cd BitTorrent/BitTorrents/src
javac -cp . bitTorrents/*.java bitTorrents/peer_100*/PeerProcess*.java
java  -cp . bitTorrents.BitTorrentTest
```

Expected output: **46 passed, 0 failed**

## Team Contribution

- **Srinivas Koushik Kondubhatla** — Protocol definition, multithreading management, file transfer
- **Shruti Shivani** — Config parsing (`Common.cfg` / `PeerInfo.cfg`), logger configuration
- **Ayesha Naikodi** — Connection establishment, neighbour management

Equal contribution in debugging.

## Brief Description

Every peer follows these steps:

1. Get ID from command-line argument
2. Load configuration from `Common.cfg`
3. Read peer list from `PeerInfo.cfg`, start server, accept connections, and send handshake messages
4. Load and chunk the file into pieces (if this peer has it)
5. Continuously read incoming messages and respond per the protocol
6. Re-select preferred neighbours every unchoking interval; optimistically unchoke a random non-preferred peer every optimistic interval

## Protocol Description

1. After handshake, peers exchange `BITFIELD` messages
2. If the remote has pieces the local peer lacks → send `INTERESTED`; otherwise → `NOT_INTERESTED`
3. On receiving `BITFIELD` or `HAVE`, request missing pieces with `REQUEST`
4. On receiving `REQUEST`, serve the piece with `PIECE` (only to unchoked neighbours)
5. On receiving `PIECE`, update local bitfield, store the piece, and broadcast `HAVE` to all peers
6. Every unchoking interval: choke current neighbours, select top-K by download rate, unchoke them
7. Every optimistic-unchoking interval: pick one random non-preferred peer and unchoke it

## Key Improvements Applied

| Issue | Fix |
|---|---|
| `ObjectOutputStream` created per `send()` call (stream-header corruption) | Reuse one OOS per socket; call `reset()` + `flush()` |
| `ObjectInputStream` created per read iteration | Reuse one OIS per socket |
| Hardcoded output path `peer_1001/tree.jpg` | Derive from peer ID + `FileName` config |
| `List<Integer>` payload (~4× memory overhead) | Changed to `byte[]` |
| Non-thread-safe `ArrayList`/`HashMap` shared across threads | `CopyOnWriteArrayList`, `CopyOnWriteArraySet`, `ConcurrentHashMap` |
| `flag`, `optUc`, `Uc` not `volatile` | Marked `volatile` |
| Preferred neighbours selected randomly | Sorted by measured download rate (bytes/ns) |
| Optimistic unchoke could loop forever / pick preferred peer | Candidate list pre-filtered; no infinite loop |
| `processFile()` byte-by-byte reads | `BufferedInputStream` with `byte[]` buffer |
| Magic number `(byte) 4` in UNCHOKE handler | Use `Constants.BITFIELD` |
| Silent ping-pong on unknown message type | Unknown types silently dropped |
| 5 copy-paste `PeerProcess100X` classes | Consolidated into single `StartPeer.java` |
| `Constants` required instantiation (`new Constants()`) | Converted to interface with static constants |
| No graceful output assembly | `assembleFile()` method; correct per-peer output path |
| `HAVE` not broadcast after piece receipt | Broadcast to all connected peers after each piece |

## Termination

When all peers have received the complete file, the download loop naturally quiesces (no more pieces to request). Connections can be closed externally.
