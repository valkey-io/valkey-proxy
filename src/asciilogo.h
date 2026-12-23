#ifndef ASCIILOGO_H
#define ASCIILOGO_H

/* The startup banner (see show_banner() in valkey-proxy.c): a client on the
 * left, the proxy as a big box in the middle and a three-shard
 * valkey-cluster on the right. Every array has LOGO_ROWS rows;
 * show_banner() pads each column to its width, so the art here needs no
 * trailing spaces. The box rows between
 * the top and bottom border hold LOGO_BOX_INNER columns of text. */
#define LOGO_ROWS       10
#define LOGO_LEFT_WIDTH 15
#define LOGO_LINK_WIDTH 10
#define LOGO_BOX_INNER  44

// clang-format off
static const char *const logo_client[LOGO_ROWS] = {
    "",
    "",
    " .-----------.",
    " | >_        |",
    " |           |",
    " '-----------'",
    "   /_______\\",
    "     client",
    "",
    "",
};

static const char *const logo_server[LOGO_ROWS] = {
    "",
    "         valkey-cluster",
    "   ______    ______    ______",
    "  (______)  (______)  (______)",
    "  |      |  |      |  |      |",
    "  |valkey|  |valkey|  |valkey|",
    "  |server|  |server|  |server|",
    "  (______)  (______)  (______)",
    "   shard1    shard2    shard3",
    "",
};

/* The two links, client - proxy and proxy - cluster, each LOGO_LINK_WIDTH
 * wide: an arrow in plaintext, a padlock on it over TLS. */
static const char *const logo_link_plain[LOGO_ROWS] = {
    "", "", "", "",
    "  <---->",
    "", "", "", "", "",
};
#ifdef USE_TLS
static const char *const logo_link_tls[LOGO_ROWS] = {
    "", "",
    "   .--.",
    "  _|__|_",
    "<=| TLS|=>",
    "  |____|",
    "", "", "", "",
};
/* Both ends show a certificate. */
static const char *const logo_link_mtls[LOGO_ROWS] = {
    "", "",
    "   .--.",
    "  _|__|_",
    "<=|mTLS|=>",
    "  |____|",
    "", "", "", "",
};
#endif
// clang-format on

#endif
