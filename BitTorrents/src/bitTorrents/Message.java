package bitTorrents;

import java.io.Serializable;

/**
 * Represents a BitTorrent protocol message.
 * Payload is stored as byte[] instead of List<Integer> to avoid
 * boxing overhead (4x memory usage per byte on heap).
 */
public class Message implements Serializable {

    private static final long serialVersionUID = 1L;

    private int messageLength;
    private byte messageType;
    private int indexField;
    private byte[] payload;
    private String bitfield = null;

    /** Default constructor — messageType = -1 (sentinel for "empty/no-op") */
    public Message() {
        this.messageType = -1;
    }

    public Message(int messageLength, byte messageType, byte[] payload) {
        this.messageLength = messageLength;
        this.messageType   = messageType;
        this.payload       = payload;
    }

    // ── Getters & Setters ─────────────────────────────────────────────────────

    public int getMessageLength()              { return messageLength; }
    public void setMessageLength(int len)      { this.messageLength = len; }

    public byte getMessageType()               { return messageType; }
    public void setMessageType(byte type)      { this.messageType = type; }

    public int getIndexField()                 { return indexField; }
    public void setIndexField(int index)       { this.indexField = index; }

    public byte[] getPayload()                 { return payload; }
    public void setPayload(byte[] payload)     { this.payload = payload; }

    public String getBitfield()                { return bitfield; }
    public void setBitfield(String bitfield)   { this.bitfield = bitfield; }
}
