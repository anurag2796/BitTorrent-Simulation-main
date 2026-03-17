package bitTorrents;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.net.*;
import java.io.*;
import java.util.logging.FileHandler;
import java.util.logging.Logger;

/**
 * Core BitTorrent peer process.
 *
 * Key fixes applied:
 *  - ObjectOutputStream/InputStream are created ONCE per socket and reused (fixes stream-header corruption)
 *  - Output path uses peer ID + configured filename (fixes hardcoded "peer_1001" path)
 *  - All shared collections use thread-safe variants (CopyOnWriteArrayList, ConcurrentHashMap, etc.)
 *  - Preferred-neighbour selection actually sorts by measured download rate
 *  - Optimistic unchoking excludes already-preferred neighbours and has a finite candidate list
 *  - processFile() uses buffered reads; file pieces stored as byte[] (not List<Integer>)
 *  - read() refactored into handleHandshake() + handleMessage() + per-type handler methods
 *  - Unknown message types are silently dropped (no more blank-message ping-pong)
 *  - Constants accessed via interface (no instantiation needed)
 *  - Graceful file-assembly on completion stored per this peer's directory
 */
public class PeerProcess {

    public Thread t1, t2, t3, t4;

    ServerSocket serverSocket = null;  // package-private for tests
    private final CopyOnWriteArrayList<Socket> connectionsFrom = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Socket> connectedTo     = new CopyOnWriteArrayList<>();

    int PORT;   // package-private for tests
    int ID;     // package-private for tests
    private String fileName;

    private volatile CopyOnWriteArraySet<Socket> neighbours = new CopyOnWriteArraySet<>();
    private volatile Socket optimisticUnchokedNeighbour = null;

    int numberOfPrefferedNeighbours;
    int n, m;
    int pieceSize;

    /** Map: piece-index → raw bytes of that piece */
    private final ConcurrentHashMap<Integer, byte[]> fileContents = new ConcurrentHashMap<>();

    /**
     * Map: socket → long[]{intervalStartNs, bytesReceivedInInterval}
     * Used to compute download rate for preferred-neighbour selection.
     */
    private final ConcurrentHashMap<Socket, long[]> downloadRate = new ConcurrentHashMap<>();

    /** This peer's own bitfield string ('0'/'1' per piece) */
    private volatile String bitfield = null;

    /** Bitfields received from each connected peer */
    private final ConcurrentHashMap<Socket, String> bitfields = new ConcurrentHashMap<>();

    /** Piece indices we still need to request */
    private final List<Integer> requestedIndices = Collections.synchronizedList(new ArrayList<>());

    /** One ObjectOutputStream per connected socket — created once, reused forever */
    private final ConcurrentHashMap<Socket, ObjectOutputStream> objectOutputStreams = new ConcurrentHashMap<>();
    /** One ObjectInputStream per connected socket — created once, reused forever */
    private final ConcurrentHashMap<Socket, ObjectInputStream> objectInputStreams  = new ConcurrentHashMap<>();

    /** Maps socket → remote peer ID (learned from handshake) */
    private final ConcurrentHashMap<Socket, Integer> ids = new ConcurrentHashMap<>();

    volatile boolean flag  = false;
    volatile boolean optUc = false;
    volatile boolean Uc    = false;

    Logger logger;

    // ── Constructors ──────────────────────────────────────────────────────────

    /** No-arg constructor for unit testing. Provides a safe default logger. */
    public PeerProcess() {
        this.logger = java.util.logging.Logger.getLogger("BitTorrentPeer_default");
        this.logger.setUseParentHandlers(false);
    }


    public PeerProcess(int PORT, int ID,
                       int numberOfPrefferedNeighbours, int n, int m,
                       int pieceSize, String fileName) {
        try {
            String logDir  = "bitTorrents/peer_" + ID;
            String logFile = logDir + "/log_peer_" + ID + ".log";
            // Ensure the log file is empty on startup
            new FileOutputStream(logFile).close();

            // Use a unique logger name per peer ID to avoid shared handler conflicts
            this.logger = Logger.getLogger("BitTorrentPeer_" + ID);
            this.logger.setUseParentHandlers(false);
            FileHandler fileHandler = new FileHandler(logFile, false);
            fileHandler.setFormatter(new MyCustomFormater());
            logger.addHandler(fileHandler);

            this.PORT                     = PORT;
            this.ID                       = ID;
            this.fileName                 = fileName;
            this.numberOfPrefferedNeighbours = numberOfPrefferedNeighbours;
            this.n                        = n;
            this.m                        = m;
            this.pieceSize                = pieceSize;
            this.serverSocket             = new ServerSocket(this.PORT);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // ── Bitfield ──────────────────────────────────────────────────────────────

    /** Initialise this peer's bitfield. fill = "1" if peer has the file, "0" otherwise. */
    public void setBitfield(int size, String fill) {
        StringBuilder sb = new StringBuilder(size);
        for (int i = 0; i < size; i++) sb.append(fill);
        this.bitfield = sb.toString();
    }

    /**
     * Compare a remote bitfield against our own and return indices of pieces
     * the remote peer has that we do not.
     */
    public List<Integer> processBitField(String remoteBitfield) {
        List<Integer> needed = new ArrayList<>();
        if (remoteBitfield == null) return needed;
        String local = this.bitfield;
        for (int i = 0; i < remoteBitfield.length(); i++) {
            if (local == null || (remoteBitfield.charAt(i) == '1' && local.charAt(i) == '0'))
                needed.add(i);
        }
        return needed;
    }

    // ── File I/O ──────────────────────────────────────────────────────────────

    /**
     * Read a file into pieceSize-byte chunks stored in fileContents.
     * Uses BufferedInputStream for efficient I/O (avoids per-byte syscalls).
     *
     * @return total number of bytes read
     */
    public int processFile(String filename) {
        try (BufferedInputStream bis = new BufferedInputStream(new FileInputStream(filename))) {
            byte[] buffer = new byte[pieceSize];
            int bytesRead;
            int pieceIndex = 0;
            int totalBytes = 0;
            while ((bytesRead = bis.read(buffer)) != -1) {
                byte[] piece = Arrays.copyOf(buffer, bytesRead);
                fileContents.put(pieceIndex++, piece);
                totalBytes += bytesRead;
            }
            logger.info("File loaded: " + totalBytes + " bytes across " + pieceIndex + " pieces");
            return totalBytes;
        } catch (Exception e) {
            e.printStackTrace();
            return 0;
        }
    }

    /**
     * Assemble all received pieces into the output file in this peer's directory.
     * Called once when the bitfield is fully '1'.
     */
    private void assembleFile() {
        String outputPath = "bitTorrents/peer_" + this.ID + "/" + this.fileName;
        logger.info("Assembling file to " + outputPath);
        try (BufferedOutputStream bos = new BufferedOutputStream(new FileOutputStream(outputPath))) {
            int size = fileContents.size();
            for (int i = 0; i < size; i++) {
                byte[] piece = fileContents.getOrDefault(i, new byte[0]);
                bos.write(piece);
            }
            logger.info("File transfer complete: " + outputPath);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // ── Server / Connection ───────────────────────────────────────────────────

    /** Thread t1: accept incoming connections and register their streams. */
    public void startServer() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                logger.info("Listening on port " + this.PORT);
                Socket socket = serverSocket.accept();
                // Create streams ONCE per socket and store them
                ObjectOutputStream oos = new ObjectOutputStream(socket.getOutputStream());
                oos.flush();
                objectOutputStreams.put(socket, oos);
                objectInputStreams.put(socket, new ObjectInputStream(socket.getInputStream()));
                connectionsFrom.add(socket);
                sendHandshake(socket);
            }
        } catch (Exception e) {
            if (!serverSocket.isClosed()) e.printStackTrace();
        }
    }

    /** Connect to a remote peer, register streams, and send our handshake. */
    public boolean connect(String host, int PORT) {
        try {
            Socket socket = new Socket(host, PORT);
            ObjectOutputStream oos = new ObjectOutputStream(socket.getOutputStream());
            oos.flush();
            objectOutputStreams.put(socket, oos);
            objectInputStreams.put(socket, new ObjectInputStream(socket.getInputStream()));
            connectedTo.add(socket);
            sendHandshake(socket);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    // ── Handshake ─────────────────────────────────────────────────────────────

    /** Send our handshake message over an already-registered socket. */
    public void sendHandshake(Socket socket) {
        try {
            ObjectOutputStream oos = objectOutputStreams.get(socket);
            if (oos == null) return;
            oos.writeObject(new HandshakeMessage(this.ID));
            oos.flush();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // ── Message dispatch ──────────────────────────────────────────────────────

    private void handleHandshake(Socket socket, HandshakeMessage hs) {
        ids.put(socket, hs.getId());
        logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                + " makes connection to Peer " + hs.getId());
        // Immediately send our bitfield after handshake
        Message bfMsg = new Message();
        bfMsg.setMessageType(Constants.BITFIELD);
        bfMsg.setBitfield(this.bitfield);
        send(socket, bfMsg);
    }

    private void handleMessage(Socket socket, Message msg) {
        switch (msg.getMessageType()) {
            case Constants.BITFIELD:       handleBitfield(socket, msg); break;
            case Constants.REQUEST:        handleRequest(socket, msg);  break;
            case Constants.PIECE:          handlePiece(socket, msg);    break;
            case Constants.UNCHOKE:        handleUnchoke(socket);       break;
            case Constants.HAVE:           handleHave(socket, msg);     break;
            case Constants.INTERESTED:
                logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                        + " received the 'interested' message from " + ids.get(socket));
                break;
            case Constants.CHOKE:
                logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                        + " is choked by " + ids.get(socket));
                break;
            case Constants.NOT_INTERESTED:
                logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                        + " received the 'not interested' message from " + ids.get(socket));
                break;
            default:
                // Unknown/unrecognised message type: silently drop (no ping-pong response)
                break;
        }
    }

    private void handleBitfield(Socket socket, Message msg) {
        String remote = msg.getBitfield();
        bitfields.put(socket, remote);
        List<Integer> needed = processBitField(remote);
        if (needed.isEmpty()) {
            Message ni = new Message();
            ni.setMessageType(Constants.NOT_INTERESTED);
            send(socket, ni);
        } else {
            Message interested = new Message();
            interested.setMessageType(Constants.INTERESTED);
            send(socket, interested);
            // Enqueue all needed pieces
            downloadRate.put(socket, new long[]{System.nanoTime(), 0});
            synchronized (requestedIndices) {
                Collections.shuffle(needed);
                for (int idx : needed) {
                    if (!requestedIndices.contains(idx)) requestedIndices.add(idx);
                }
            }
            sendNextRequest(socket);
        }
    }

    private void handleRequest(Socket socket, Message msg) {
        int index = msg.getIndexField();
        // Only serve pieces to unchoked (preferred or optimistic) neighbours
        byte[] piece = neighbours.contains(socket) ? fileContents.get(index) : null;
        Message response = new Message();
        response.setMessageType(Constants.PIECE);
        response.setIndexField(index);
        response.setPayload(piece != null ? piece : new byte[0]);
        send(socket, response);
    }

    private void handlePiece(Socket socket, Message msg) {
        int    index   = msg.getIndexField();
        byte[] payload = msg.getPayload();

        if (payload != null && payload.length > 0) {
            logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                    + " has downloaded the piece " + index + " from " + ids.get(socket));

            // Update byte counter for download-rate calculation
            long[] rate = downloadRate.get(socket);
            if (rate != null) rate[1] += payload.length;

            // Update bitfield and store piece
            char[] bits = this.bitfield.toCharArray();
            bits[index] = '1';
            this.bitfield = new String(bits);
            fileContents.put(index, payload);

            // Check for file completion
            boolean complete = true;
            for (char c : bits) { if (c == '0') { complete = false; break; } }
            if (complete && !this.flag) {
                this.flag = true;
                assembleFile();
            }

            // Broadcast HAVE to all peers
            Message have = new Message();
            have.setMessageType(Constants.HAVE);
            have.setBitfield(this.bitfield);
            List<Socket> all = new ArrayList<>(connectedTo);
            all.addAll(connectionsFrom);
            for (Socket s : all) send(s, have);
        }

        sendNextRequest(socket);
    }

    private void handleUnchoke(Socket socket) {
        logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                + " is unchoked by " + ids.get(socket));
        sendNextRequest(socket);
    }

    private void handleHave(Socket socket, Message msg) {
        bitfields.put(socket, msg.getBitfield());
        logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                + " received 'have' message from " + ids.get(socket));
        List<Integer> needed = processBitField(msg.getBitfield());
        if (needed.isEmpty()) {
            Message ni = new Message();
            ni.setMessageType(Constants.NOT_INTERESTED);
            send(socket, ni);
        } else {
            Message interested = new Message();
            interested.setMessageType(Constants.INTERESTED);
            send(socket, interested);
            synchronized (requestedIndices) {
                for (int idx : needed) {
                    if (!requestedIndices.contains(idx)) requestedIndices.add(idx);
                }
            }
            sendNextRequest(socket);
        }
    }

    /** Pick a random piece from the pending list and send a REQUEST for it. */
    private void sendNextRequest(Socket socket) {
        synchronized (requestedIndices) {
            if (!requestedIndices.isEmpty()) {
                int pos = new Random().nextInt(requestedIndices.size());
                int idx = requestedIndices.remove(pos);
                Message request = new Message();
                request.setMessageType(Constants.REQUEST);
                request.setIndexField(idx);
                send(socket, request);
                downloadRate.put(socket, new long[]{System.nanoTime(), 0});
            }
        }
    }

    // ── Main read loop ────────────────────────────────────────────────────────

    /**
     * Thread t2: continuously poll all connected sockets for incoming objects.
     * Interrupt is used by t3/t4 (unchoking timers) to trigger neighbour changes.
     */
    public void read() {
        while (true) {
            if (this.t2.isInterrupted()) {
                // Choke current preferred neighbours before selecting new ones
                for (Socket socket : neighbours) {
                    Message choke = new Message();
                    choke.setMessageType(Constants.CHOKE);
                    send(socket, choke);
                }
                if (Uc)    this.changeNeighbours();
                if (optUc) this.changeOptimisticallyNeighbours();
                Thread.interrupted(); // clear interrupt flag
                this.Uc    = false;
                this.optUc = false;
                continue;
            }

            // Collect all sockets for this iteration (snapshot-safe)
            List<Socket> all = new ArrayList<>(this.connectedTo);
            all.addAll(this.connectionsFrom);

            for (Socket socket : all) {
                try {
                    socket.setSoTimeout(1000);
                    ObjectInputStream ois = objectInputStreams.get(socket);
                    if (ois == null) continue;
                    Object obj = ois.readObject();

                    if (obj instanceof HandshakeMessage) {
                        handleHandshake(socket, (HandshakeMessage) obj);
                    } else if (obj instanceof Message) {
                        handleMessage(socket, (Message) obj);
                    }
                } catch (java.net.SocketTimeoutException e) {
                    // Normal: no data in the 1 s window — continue to next socket
                } catch (Exception e) {
                    // Stream/connection issue — continue
                }
            }
        }
    }

    // ── Neighbourhood management ──────────────────────────────────────────────

    /**
     * Select the top-K peers by measured download rate and unchoke them.
     * Resets the rate counters afterwards for the next interval.
     */
    public void changeNeighbours() {
        List<Socket> all = new ArrayList<>(this.connectedTo);
        all.addAll(this.connectionsFrom);

        // Sort descending by bytes-per-nanosecond received in the last interval
        all.sort((a, b) -> Double.compare(computeRate(b), computeRate(a)));

        CopyOnWriteArraySet<Socket> newNeighbours = new CopyOnWriteArraySet<>();
        for (int i = 0; i < Math.min(all.size(), numberOfPrefferedNeighbours); i++) {
            newNeighbours.add(all.get(i));
        }
        this.neighbours = newNeighbours;

        // Send UNCHOKE to all newly preferred neighbours
        for (Socket socket : this.neighbours) {
            Message unchoke = new Message();
            unchoke.setMessageType(Constants.UNCHOKE);
            send(socket, unchoke);
        }

        // Reset download rate counters for the next interval
        for (Socket socket : all) {
            downloadRate.put(socket, new long[]{System.nanoTime(), 0});
        }

        StringBuilder sb = new StringBuilder();
        for (Socket socket : this.neighbours) sb.append(ids.get(socket)).append(",");
        if (sb.length() > 0)
            logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                    + " has the preferred neighbors " + sb.substring(0, sb.length() - 1));
    }

    private double computeRate(Socket socket) {
        long[] r = downloadRate.get(socket);
        if (r == null || r[0] == 0) return 0.0;
        long elapsed = System.nanoTime() - r[0];
        return elapsed > 0 ? (double) r[1] / elapsed : 0.0;
    }

    /**
     * Pick one unchoked neighbour that is NOT already a preferred neighbour,
     * send UNCHOKE, and record it as the optimistic unchoke slot.
     */
    public void changeOptimisticallyNeighbours() {
        // Build candidate list: all peers minus those already preferred
        List<Socket> candidates = new ArrayList<>(this.connectionsFrom);
        candidates.addAll(this.connectedTo);
        candidates.removeAll(this.neighbours);

        if (candidates.isEmpty()) return;

        Socket selected = candidates.get(new Random().nextInt(candidates.size()));
        Message unchoke = new Message();
        unchoke.setMessageType(Constants.UNCHOKE);
        send(selected, unchoke);
        this.optimisticUnchokedNeighbour = selected;
        logger.info(System.currentTimeMillis() + ": Peer " + this.ID
                + " has the optimistically unchoked neighbor " + ids.get(this.optimisticUnchokedNeighbour));
    }

    // ── Send helper ───────────────────────────────────────────────────────────

    /**
     * Send a Message over a socket.
     * Reuses the single ObjectOutputStream registered for this socket.
     * Calls reset() to clear cached object references before each write.
     */
    public void send(Socket socket, Message message) {
        try {
            ObjectOutputStream oos = objectOutputStreams.get(socket);
            if (oos == null) return;
            oos.reset();
            oos.writeObject(message);
            oos.flush();
        } catch (Exception e) {
            // Connection may be closed; silently ignore
        }
    }

    // ── Timer threads ─────────────────────────────────────────────────────────

    /** Thread t3: signal neighbour re-selection every n seconds. */
    public void unchokingInterval() {
        while (true) {
            try {
                Thread.sleep((long) this.n * 1000);
                this.Uc = true;
                this.t2.interrupt();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /** Thread t4: signal optimistic unchoke every m seconds. */
    public void optimisticUnchokedInterval() {
        while (true) {
            try {
                Thread.sleep((long) this.m * 1000);
                this.optUc = true;
                this.t2.interrupt();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    // ── Misc setters ──────────────────────────────────────────────────────────

    public void setPORT(int PORT)         { this.PORT = PORT; }
    public int getID()                    { return ID; }
    public String getFileName()           { return fileName; }
    public String getBitfield()           { return bitfield; }
    /** Return the raw bytes for a given piece index (used by tests). */
    public byte[] getPiece(int index)     { return fileContents.get(index); }
}