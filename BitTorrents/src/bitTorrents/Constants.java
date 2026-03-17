package bitTorrents;

/**
 * BitTorrent message type constants.
 * Using an interface with static final fields so they can be used in switch-case
 * statements as compile-time constants, without needing to instantiate a Constants object.
 */
public interface Constants {
    byte CHOKE         = 0;
    byte UNCHOKE       = 1;
    byte INTERESTED    = 2;
    byte NOT_INTERESTED = 3;
    byte HAVE          = 4;
    byte BITFIELD      = 5;
    byte REQUEST       = 6;
    byte PIECE         = 7;
}
