package bitTorrents;

import java.io.*;
import java.util.*;

/**
 * Unified entry point for any BitTorrent peer.
 *
 * Usage:
 *   java bitTorrents.StartPeer <peerID>
 *
 * Reads Common.cfg and PeerInfo.cfg from the current working directory,
 * then spins up all four peer threads. This replaces the five copy-paste
 * PeerProcess1001–1005 classes with one reusable class.
 */
public class StartPeer {

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: java bitTorrents.StartPeer <peerID>");
            System.exit(1);
        }

        int id = Integer.parseInt(args[0]);

        // ── Load Common.cfg ───────────────────────────────────────────────────
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream("bitTorrents/Common.cfg")) {
            props.load(fis);
        }
        int    numPreferred = Integer.parseInt(props.getProperty("NumberOfPreferredNeighbors"));
        int    n            = Integer.parseInt(props.getProperty("UnchokingInterval"));
        int    m            = Integer.parseInt(props.getProperty("OptimisticUnchokingInterval"));
        int    pieceSize    = Integer.parseInt(props.getProperty("PieceSize"));
        int    fileSize     = Integer.parseInt(props.getProperty("FileSize"));
        String fileName     = props.getProperty("FileName");

        // ── Parse PeerInfo.cfg ────────────────────────────────────────────────
        int      port         = 6008;
        boolean  hasFile      = false;
        List<String[]> previousPeers = new ArrayList<>();

        try (BufferedReader reader = new BufferedReader(new FileReader("bitTorrents/PeerInfo.cfg"))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                String[] parts = line.split("\\s+");
                int peerId = Integer.parseInt(parts[0]);
                if (peerId == id) {
                    port    = Integer.parseInt(parts[2]);
                    hasFile = parts[parts.length - 1].equals("1");
                    break;
                }
                // Collect peers that started before this one
                previousPeers.add(parts);
            }
        }

        // ── Initialise PeerProcess ────────────────────────────────────────────
        PeerProcess peer = new PeerProcess(port, id, numPreferred, n, m, pieceSize, fileName);

        if (hasFile) {
            int size = peer.processFile("bitTorrents/peer_" + id + "/" + fileName);
            peer.setBitfield((int) Math.ceil((double) size / pieceSize), "1");
        } else {
            peer.setBitfield((int) Math.ceil((double) fileSize / pieceSize), "0");
        }

        // ── Connect to all previously-started peers ───────────────────────────
        for (String[] p : previousPeers) {
            peer.connect(p[1], Integer.parseInt(p[2]));
        }

        peer.changeNeighbours();
        peer.changeOptimisticallyNeighbours();

        // ── Start all four threads ────────────────────────────────────────────
        peer.t1 = new Thread(peer::startServer,               "peer-" + id + "-server");
        peer.t2 = new Thread(peer::read,                      "peer-" + id + "-reader");
        peer.t3 = new Thread(peer::unchokingInterval,         "peer-" + id + "-unchoke");
        peer.t4 = new Thread(peer::optimisticUnchokedInterval,"peer-" + id + "-optUnchoke");

        peer.t1.setDaemon(true);
        peer.t3.setDaemon(true);
        peer.t4.setDaemon(true);

        peer.t1.start();
        peer.t2.start();
        peer.t3.start();
        peer.t4.start();

        // Wait for the main read thread to terminate
        peer.t2.join();
    }
}
