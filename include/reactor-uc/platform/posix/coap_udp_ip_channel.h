#ifndef REACTOR_UC_POSIX_COAP_UDP_IP_CHANNEL_H
#define REACTOR_UC_POSIX_COAP_UDP_IP_CHANNEL_H

/**
 * CoAP-over-UDP federated network channel for POSIX systems (Linux, macOS, BSD, ...) built on libcoap.
 *
 * It speaks the same protocol as the Zephyr and RIOT CoAP channels, so POSIX, Zephyr and RIOT federates can be
 * connected with CoAP channels: every federate runs a CoAP server on UDP port COAP_UDP_IP_CHANNEL_PORT with the
 * resources /connect, /disconnect and /message and talks to its peers with POST requests. Peers are identified by
 * their IP address. The semantics are the ones of the Zephyr channel (see src/platform/zephyr/coap_udp_ip_channel.c):
 * every message is a confirmable (CON) request, except the ones sent with send_unreliable (the tagged messages of
 * @lossy connections and the timing messages of clock-sync rounds), which are non-confirmable (NON).
 *
 * Design (see src/platform/posix/coap_udp_ip_channel.c for details):
 *  - Server: one libcoap context with one UDP endpoint and the three resources, shared by all channels.
 *  - Client: our own, on ONE UDP socket shared by all channels. The requests are encoded with libcoap's option
 *    encoder and the ACKs are parsed with libcoap's PDU parser; the retransmissions are ours. libcoap's client
 *    sessions are not used: their ACK timeout cannot be set below 1 s (the Zephyr boards use 100 ms on a LAN), and
 *    a request that the channel gives up cannot be cancelled without closing the session.
 *  - One I/O thread runs the libcoap server, receives the ACKs and sends the retransmissions and /connect requests.
 *    The runtime thread sends new requests itself, so a message leaves the federate without a thread switch.
 *  - Every channel has a send queue of COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE serialized messages. The oldest one is
 *    in flight as a confirmable request, so at most one message per channel is unacknowledged (keeps the order and
 *    makes duplicate detection by message ID sufficient). Requests to different peers are in flight at the same time,
 *    so a fan-out to many peers is sent at once. send_blocking only waits if the queue of the channel is full.
 *
 * TODO (before upstreaming): reactor-uc allocates statically, but libcoap allocates with malloc on POSIX (static pools
 * exist only for RIOT, Contiki and lwIP): at startup (context, endpoint, resources, the PDU the client parses the
 * ACKs into), per peer (server session, freed after 300 s idle) and for every incoming request (request and response
 * PDU). Replace the libcoap server with our own on a second socket: parse the requests with coap_pdu_parse into one
 * PDU reused like the one of the client and encode the piggybacked ACKs (2.04, 4.00, 4.01, 5.03) by hand. libcoap
 * then only provides the PDU parser and option encoder, and the only allocation left is that PDU at startup (to be
 * removed too, e.g. with a static coap_pdu_t from libcoap's internal header or our own parser).
 */

#include "reactor-uc/network_channel.h"
#include "reactor-uc/environment.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/socket.h>

/** Expected time until a connection is established after calling open_connection. */
#ifndef COAP_UDP_IP_CHANNEL_EXPECTED_CONNECT_DURATION
#define COAP_UDP_IP_CHANNEL_EXPECTED_CONNECT_DURATION MSEC(10)
#endif

/** UDP port of the CoAP server on every federate. */
#ifndef COAP_UDP_IP_CHANNEL_PORT
#define COAP_UDP_IP_CHANNEL_PORT 5683
#endif

/**
 * Local address the CoAP server and the client socket bind to. NULL (default): any address of the family of the
 * first channel (0.0.0.0 or ::). Federates on the same host need different addresses (e.g. 127.0.0.1 and
 * 127.0.0.2), because their peers identify them by IP address and every server uses the same port. The environment
 * variable named by COAP_UDP_IP_CHANNEL_HOST_ENV overrides it at runtime.
 */
#ifndef COAP_UDP_IP_CHANNEL_SERVER_HOST
#define COAP_UDP_IP_CHANNEL_SERVER_HOST NULL
#endif
#ifndef COAP_UDP_IP_CHANNEL_HOST_ENV
#define COAP_UDP_IP_CHANNEL_HOST_ENV "LF_COAP_HOST"
#endif

/**
 * Largest serialized message the channel can send and receive. Defaults to the largest possible FederateMessage
 * (+ 2 bytes length prefix). Zephyr federates usually accept less (CONFIG_COAP_SERVER_MESSAGE_SIZE): a peer rejects a
 * larger message, which the sender reports as a lost connection.
 */
#ifndef COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE
#define COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE (FederateMessage_size + 2)
#endif

/** CoAP header and options of a request (4 bytes header, Uri-Path "disconnect", Content-Format, payload marker). */
#define COAP_UDP_IP_CHANNEL_HEADER_SIZE 20

/**
 * Number of messages per channel that send_blocking can hand over without waiting for an ACK. The oldest message is
 * in flight, the others wait for its ACK. Costs COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE + 2 bytes per slot and channel.
 */
#ifndef COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE
#define COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE 8
#endif

#if COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE < 1 || COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE > 255
#error "COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE must be in 1..255"
#endif

/** Maximum number of /connect requests in flight at the same time (over all channels). */
#ifndef COAP_UDP_IP_CHANNEL_CONNECT_WINDOW
#define COAP_UDP_IP_CHANNEL_CONNECT_WINDOW 16
#endif

/**
 * Transmission parameters of confirmable requests (RFC 7252, 4.8): the first retransmission happens after a random
 * time in [ACK_TIMEOUT, ACK_TIMEOUT * ACK_RANDOM_PERCENT / 100], every further one after BACKOFF_PERCENT / 100 times
 * the previous timeout, and a request fails after MAX_RETRANSMIT retransmissions. The defaults are the ones of RFC
 * 7252 (and of Zephyr). On a LAN, use the ACK timeout of the Zephyr federates (e.g. 100 ms).
 */
#ifndef COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS
#define COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS 2000
#endif
#ifndef COAP_UDP_IP_CHANNEL_ACK_RANDOM_PERCENT
#define COAP_UDP_IP_CHANNEL_ACK_RANDOM_PERCENT 150
#endif
#ifndef COAP_UDP_IP_CHANNEL_BACKOFF_PERCENT
#define COAP_UDP_IP_CHANNEL_BACKOFF_PERCENT 200
#endif
#ifndef COAP_UDP_IP_CHANNEL_MAX_RETRANSMIT
#define COAP_UDP_IP_CHANNEL_MAX_RETRANSMIT 4
#endif

/**
 * Transmission parameters for /connect and /disconnect: the same ACK timeout as /message (define
 * COAP_UDP_IP_CHANNEL_CONNECT_ACK_TIMEOUT_MS to override it), but only COAP_UDP_IP_CHANNEL_CONNECT_MAX_RETRANSMIT
 * retransmissions: a failed connect is retried by the channel anyway, so a peer that is not up yet should free its
 * place in the connect window quickly.
 */
#ifndef COAP_UDP_IP_CHANNEL_CONNECT_ACK_TIMEOUT_MS
#define COAP_UDP_IP_CHANNEL_CONNECT_ACK_TIMEOUT_MS COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS
#endif
#ifndef COAP_UDP_IP_CHANNEL_CONNECT_MAX_RETRANSMIT
#define COAP_UDP_IP_CHANNEL_CONNECT_MAX_RETRANSMIT 1
#endif

/**
 * Delay before the next connect attempt of a channel after a failed connect or a lost connection: starts at
 * COAP_UDP_IP_CHANNEL_RECONNECT_DELAY_MS, doubles with every failed attempt up to
 * COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS and is randomized to [delay / 2, delay].
 */
#ifndef COAP_UDP_IP_CHANNEL_RECONNECT_DELAY_MS
#define COAP_UDP_IP_CHANNEL_RECONNECT_DELAY_MS 100
#endif
#ifndef COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS
#define COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS 5000
#endif

/**
 * 1: send_blocking waits until all messages of the channel are acknowledged (or failed) by the remote federate.
 * 0: send_blocking returns as soon as the message is in the send queue (see COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE).
 *    A failed message is reported by the channel switching to NETWORK_CHANNEL_STATE_LOST_CONNECTION; the messages
 *    still in the queue are dropped.
 */
#ifndef COAP_UDP_IP_CHANNEL_SEND_WAIT_FOR_ACK
#define COAP_UDP_IP_CHANNEL_SEND_WAIT_FOR_ACK 0
#endif

/** Upper bound close_connection and free wait until the send queue is acknowledged. */
#ifndef COAP_UDP_IP_CHANNEL_CLOSE_TIMEOUT_MS
#define COAP_UDP_IP_CHANNEL_CLOSE_TIMEOUT_MS 5000
#endif

typedef struct CoapUdpIpChannel CoapUdpIpChannel;
typedef struct FederatedConnectionBundle FederatedConnectionBundle;

/** A serialized FederateMessage in the send queue of a channel. */
typedef struct {
  uint16_t len;
  uint8_t data[COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE];
} CoapUdpIpChannelQueuedMessage;

/** All fields are protected by the global channel lock. */
struct CoapUdpIpChannel {
  NetworkChannel super;

  NetworkChannelState state;
  struct sockaddr_storage remote; // remote federate (IP + COAP_UDP_IP_CHANNEL_PORT)
  socklen_t remote_len;

  // The confirmable request in flight (at most one per channel): /connect, /disconnect or the head of the queue.
  uint8_t tx_kind;          // CoapUdpIpChannelRequestKind (none if nothing is in flight)
  uint8_t tx_transmissions; // transmissions so far
  uint16_t tx_mid;          // CoAP message ID of the request in flight
  uint32_t tx_timeout_ms;   // current ACK timeout (grows with every retransmission)
  int64_t tx_deadline_ms;   // time of the next retransmission, or of the next connect attempt
  uint8_t connect_failures; // failed connect attempts since the last successful connect (reconnect backoff)

  uint8_t queue_head;     // index of the oldest message
  uint8_t queue_count;    // number of queued messages, incl. the one in flight
  bool last_rx_mid_valid; // duplicate detection of incoming /message requests
  uint16_t last_rx_mid;
  CoapUdpIpChannelQueuedMessage queue[COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE];

  FederatedConnectionBundle* federated_connection;
  void (*receive_callback)(FederatedConnectionBundle* conn, const FederateMessage* message);
};

/**
 * @brief Constructor of the CoapUdpIpChannel.
 *
 * @param self The channel.
 * @param remote_address IP address of the remote federate, e.g. "192.168.1.13" or "::1".
 * @param remote_protocol_family AF_INET or AF_INET6.
 */
void CoapUdpIpChannel_ctor(CoapUdpIpChannel* self, const char* remote_address, int remote_protocol_family);

#endif // REACTOR_UC_POSIX_COAP_UDP_IP_CHANNEL_H
