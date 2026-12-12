/**
 * CoAP-over-UDP federated network channel for POSIX systems, built on libcoap.
 *
 * Port of src/platform/zephyr/coap_udp_ip_channel.c (which is a port of src/platform/riot/coap_udp_ip_channel.c).
 * The protocol on the wire is identical: every federate runs a CoAP server with the resources /connect, /disconnect
 * and /message and talks to its peers with POST requests. Peers are identified by their IP address. Every request is
 * confirmable (CON), except the timing messages of clock-sync rounds (non-confirmable, NON, see send_blocking).
 *
 * Threads:
 *  - Runtime thread: open_connection, send_blocking, close_connection, ... It sends new requests itself.
 *  - I/O thread (ours): runs the libcoap server (resource handlers incl. the receive callback), receives the ACKs,
 *    retransmits and sends the /connect requests.
 *
 * Server: one libcoap context with one UDP endpoint (port COAP_UDP_IP_CHANNEL_PORT) and the three resources. libcoap
 * answers a CON request with a piggybacked ACK that carries the code set by the handler, and a NON request with
 * nothing (the handler sets no code), like the Zephyr server.
 *
 * Client: requests are sent on ONE UDP socket shared by all channels and retransmitted by the I/O thread, which waits
 * in libcoap's select() (coap_io_process_with_fds) for the server endpoint, the client socket and a wake-up pipe at
 * the same time, with the time until the next retransmission as timeout. libcoap's client sessions are not used (see
 * the header). The requests carry no token, like the ones of the Zephyr channel: an ACK is matched by its message ID
 * and the address of the peer.
 *
 * Send queue: every channel queues up to COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE serialized messages. Only the oldest
 * one is in flight (confirmable /message request); the next one is sent when its ACK arrives. One message in flight
 * per channel keeps the order per peer and makes duplicate detection by message ID sufficient. Different channels
 * have their requests in flight at the same time. /connect and /disconnect use the same in-flight slot: a channel
 * connects while its queue is empty (not connected) and disconnects after its queue was acknowledged or dropped.
 *
 * Channels are found through the bundles of the federated environment (by remote address for incoming requests and
 * ACKs, round-robin for retransmissions and connect attempts).
 *
 * Locking: `coap_lock` protects all channel fields that change at runtime. It is never held while sending a packet,
 * while calling the receive callback or while calling into libcoap.
 */
#include "reactor-uc/platform/posix/coap_udp_ip_channel.h"
#include "reactor-uc/logging.h"
#include "reactor-uc/environments/federated_environment.h"
#include "reactor-uc/serialization.h"

#include <arpa/inet.h>
#include <assert.h>
#include <coap3/coap.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <time.h>
#include <unistd.h>

#define COAP_UDP_IP_CHANNEL_ERR(fmt, ...) LF_ERR(NET, "CoapUdpIpChannel: " fmt, ##__VA_ARGS__)
#define COAP_UDP_IP_CHANNEL_WARN(fmt, ...) LF_WARN(NET, "CoapUdpIpChannel: " fmt, ##__VA_ARGS__)
#define COAP_UDP_IP_CHANNEL_INFO(fmt, ...) LF_INFO(NET, "CoapUdpIpChannel: " fmt, ##__VA_ARGS__)
#define COAP_UDP_IP_CHANNEL_DEBUG(fmt, ...) LF_DEBUG(NET, "CoapUdpIpChannel: " fmt, ##__VA_ARGS__)

#define COAP_PATH_CONNECT "connect"
#define COAP_PATH_DISCONNECT "disconnect"
#define COAP_PATH_MESSAGE "message"

#define COAP_IS_SUCCESS(code) (((code) >> 5) == 2) // response class 2.xx

// Largest request on the wire
#define COAP_UDP_IP_CHANNEL_PACKET_SIZE (COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE + COAP_UDP_IP_CHANNEL_HEADER_SIZE)

// Datagrams on the client socket are ACKs and resets (4 bytes, we use no token). Longer ones are truncated.
#define COAP_UDP_IP_CHANNEL_RX_SIZE 64

/** The confirmable request a channel has in flight (CoapUdpIpChannel.tx_kind). */
typedef enum {
  COAP_REQUEST_NONE,
  COAP_REQUEST_CONNECT,
  COAP_REQUEST_DISCONNECT,
  COAP_REQUEST_MESSAGE,
} CoapUdpIpChannelRequestKind;

/** Transmission parameters of a confirmable request (see the header). */
typedef struct {
  uint32_t ack_timeout_ms;
  uint8_t max_retransmit;
} CoapUdpIpChannelTxParams;

/* ------------------------------------------------------------------------------------------------- */
/* Global state                                                                                       */
/* ------------------------------------------------------------------------------------------------- */

static coap_context_t* coap_ctx = NULL; // libcoap server (only used by the I/O thread after the initialization)
static coap_pdu_t* coap_rx_pdu = NULL;  // parses the ACKs (I/O thread)
static int coap_sock = -1;              // client socket of all channels
static int coap_family = AF_UNSPEC;     // address family of coap_sock and the server endpoint
static int coap_wake_fds[2] = {-1, -1}; // pipe: wakes up the I/O thread when another thread started a request
static size_t coap_connects_in_flight = 0;
static size_t coap_cursor = 0;       // bundle index where the I/O thread's round-robin search starts
static uint16_t coap_next_mid = 0;   // message IDs of all requests (the client socket is shared)
static uint32_t coap_rand_state = 1; // xorshift32 state
static int64_t coap_io_wake_ms = 0;  // time until which the I/O thread sleeps (INT64_MAX: no deadline)
static bool coap_globals_initialized = false;
static bool coap_globals_init_ok = false;

static pthread_mutex_t coap_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t coap_cond; // signalled whenever a queue slot becomes free or a channel changes its state
static pthread_t coap_io_thread;
// Only used by the I/O thread (retransmissions, connect requests and the next queued message after an ACK).
static uint8_t coap_io_tx_buf[COAP_UDP_IP_CHANNEL_PACKET_SIZE];

/* ------------------------------------------------------------------------------------------------- */
/* Helpers                                                                                            */
/* ------------------------------------------------------------------------------------------------- */

/** Monotonic time in milliseconds. */
static int64_t _CoapUdpIpChannel_now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/** Must be called with coap_lock held. A pseudo-random number (xorshift32): jitter of timeouts and reconnects. */
static uint32_t _CoapUdpIpChannel_rand_locked(void) {
  uint32_t x = coap_rand_state;
  x ^= x << 13;
  x ^= x >> 17;
  x ^= x << 5;
  coap_rand_state = x;
  return x;
}

/** The IPv4 address of @p addr if it is IPv4 or an IPv4-mapped IPv6 address, else NULL. */
static const struct in_addr* _CoapUdpIpChannel_ipv4_of(const struct sockaddr* addr, struct in_addr* buf) {
  if (addr->sa_family == AF_INET) {
    return &((const struct sockaddr_in*)addr)->sin_addr;
  }
  if (addr->sa_family == AF_INET6) {
    const struct in6_addr* a6 = &((const struct sockaddr_in6*)addr)->sin6_addr;
    if (IN6_IS_ADDR_V4MAPPED(a6)) {
      memcpy(buf, &a6->s6_addr[12], sizeof(*buf));
      return buf;
    }
  }
  return NULL;
}

/** Compares the IP addresses (not the ports). An IPv4 address equals its IPv4-mapped IPv6 address. */
static bool _CoapUdpIpChannel_addr_equal(const struct sockaddr* a, const struct sockaddr* b) {
  struct in_addr a4_buf, b4_buf;
  const struct in_addr* a4 = _CoapUdpIpChannel_ipv4_of(a, &a4_buf);
  const struct in_addr* b4 = _CoapUdpIpChannel_ipv4_of(b, &b4_buf);
  if (a4 != NULL || b4 != NULL) {
    return a4 != NULL && b4 != NULL && a4->s_addr == b4->s_addr;
  }
  if (a->sa_family == AF_INET6 && b->sa_family == AF_INET6) {
    return memcmp(&((const struct sockaddr_in6*)a)->sin6_addr, &((const struct sockaddr_in6*)b)->sin6_addr,
                  sizeof(struct in6_addr)) == 0;
  }
  return false;
}

/** Fills @p addr with @p host (NULL: any address) and @p port. Returns its length or 0 if @p host is invalid. */
static socklen_t _CoapUdpIpChannel_make_addr(struct sockaddr_storage* addr, int family, const char* host,
                                             uint16_t port) {
  memset(addr, 0, sizeof(*addr));
  if (family == AF_INET) {
    struct sockaddr_in* a4 = (struct sockaddr_in*)addr;
    a4->sin_family = AF_INET;
    a4->sin_port = htons(port);
    a4->sin_addr.s_addr = htonl(INADDR_ANY);
    if (host != NULL && inet_pton(AF_INET, host, &a4->sin_addr) != 1) {
      return 0;
    }
    return sizeof(*a4);
  }
  if (family == AF_INET6) {
    struct sockaddr_in6* a6 = (struct sockaddr_in6*)addr;
    a6->sin6_family = AF_INET6;
    a6->sin6_port = htons(port);
    a6->sin6_addr = in6addr_any;
    if (host != NULL && inet_pton(AF_INET6, host, &a6->sin6_addr) != 1) {
      return 0;
    }
    return sizeof(*a6);
  }
  return 0;
}

static size_t _CoapUdpIpChannel_num_bundles(void) {
  FederatedEnvironment* env = (FederatedEnvironment*)_lf_environment;
  return env != NULL && env->net_bundles != NULL ? env->net_bundles_size : 0;
}

/** Returns the CoAP channel of bundle @p i, or NULL if the bundle is not constructed yet or uses another channel. */
static CoapUdpIpChannel* _CoapUdpIpChannel_of_bundle(size_t i) {
  FederatedConnectionBundle* bundle = ((FederatedEnvironment*)_lf_environment)->net_bundles[i];
  if (bundle == NULL || bundle->net_channel == NULL || bundle->net_channel->type != NETWORK_CHANNEL_TYPE_COAP_UDP_IP) {
    return NULL;
  }
  return (CoapUdpIpChannel*)bundle->net_channel;
}

/** Must be called with coap_lock held. */
static CoapUdpIpChannel* _CoapUdpIpChannel_find_by_addr_locked(const struct sockaddr* addr) {
  for (size_t i = 0; i < _CoapUdpIpChannel_num_bundles(); i++) {
    CoapUdpIpChannel* ch = _CoapUdpIpChannel_of_bundle(i);
    if (ch != NULL && _CoapUdpIpChannel_addr_equal((const struct sockaddr*)&ch->remote, addr)) {
      return ch;
    }
  }
  return NULL;
}

/** Wake up the I/O thread, so that it takes a request or state change of another thread into account. */
static void _CoapUdpIpChannel_wake_io(void) {
  uint8_t one = 1;
  if (write(coap_wake_fds[1], &one, 1) < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to wake up the I/O thread (%d)", errno);
  }
}

/**
 * Must be called with coap_lock held. Whether the I/O thread must be woken up because @p self got a new deadline
 * before the time the I/O thread sleeps until. Wake-ups are needed rarely: while requests are in flight, the I/O
 * thread wakes up for the earliest retransmission anyway, and a request started later is due later.
 */
static bool _CoapUdpIpChannel_needs_wake_locked(const CoapUdpIpChannel* self) {
  return self->tx_deadline_ms < coap_io_wake_ms;
}

/**
 * Must be called with coap_lock held. Drops the queued messages (incl. the one in flight) and wakes up senders
 * waiting for a queue slot. A /connect or /disconnect in flight is kept.
 */
static void _CoapUdpIpChannel_flush_queue_locked(CoapUdpIpChannel* self) {
  if (self->tx_kind == COAP_REQUEST_MESSAGE) {
    self->tx_kind = COAP_REQUEST_NONE;
  }
  self->queue_count = 0;
  pthread_cond_broadcast(&coap_cond);
}

/**
 * Update the state of a channel. Must be called with coap_lock held.
 * Informs the runtime if the channel became connected or disconnected. A channel that is not connected drops its
 * queued messages (they were meant for the previous connection).
 */
static void _CoapUdpIpChannel_set_state_locked(CoapUdpIpChannel* self, NetworkChannelState new_state) {
  NetworkChannelState old_state = self->state;
  if (old_state == new_state) {
    return;
  }
  COAP_UDP_IP_CHANNEL_DEBUG("Update state: %s => %s", NetworkChannel_state_to_string(old_state),
                            NetworkChannel_state_to_string(new_state));
  self->state = new_state;
  if (new_state != NETWORK_CHANNEL_STATE_CONNECTED) {
    _CoapUdpIpChannel_flush_queue_locked(self);
  }
  pthread_cond_broadcast(&coap_cond);

  // The platform's notify only takes its own (leaf) lock, so calling it with coap_lock held cannot deadlock.
  if ((old_state == NETWORK_CHANNEL_STATE_CONNECTED) != (new_state == NETWORK_CHANNEL_STATE_CONNECTED)) {
    _lf_environment->platform->notify(_lf_environment->platform);
  }
}

/**
 * Must be called with coap_lock held. Delay before the next connect attempt of @p self after a failed connect or a
 * lost connection: COAP_UDP_IP_CHANNEL_RECONNECT_DELAY_MS, doubled with every failed attempt since the last successful
 * connect, at most COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS, randomized to [delay / 2, delay] so that the peers of a
 * hub do not reconnect in lock-step.
 */
static uint32_t _CoapUdpIpChannel_reconnect_delay_locked(CoapUdpIpChannel* self) {
  uint32_t delay = COAP_UDP_IP_CHANNEL_RECONNECT_DELAY_MS;
  for (uint8_t i = 0; i < self->connect_failures && delay < COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS; i++) {
    delay *= 2;
  }
  if (delay > COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS) {
    delay = COAP_UDP_IP_CHANNEL_RECONNECT_MAX_DELAY_MS;
  }
  if (self->connect_failures < UINT8_MAX) {
    self->connect_failures++;
  }
  return delay / 2 + _CoapUdpIpChannel_rand_locked() % (delay / 2 + 1);
}

static bool _CoapUdpIpChannel_needs_connect_locked(const CoapUdpIpChannel* self) {
  if (self->tx_kind != COAP_REQUEST_NONE) {
    return false;
  }
  switch (self->state) {
  case NETWORK_CHANNEL_STATE_OPEN:
  case NETWORK_CHANNEL_STATE_CONNECTION_FAILED:
  case NETWORK_CHANNEL_STATE_LOST_CONNECTION:
    return true;
  default:
    return false;
  }
}

/** Transmission parameters of a request: /connect and /disconnect retransmit less often (see the header). */
static CoapUdpIpChannelTxParams _CoapUdpIpChannel_tx_params(uint8_t kind) {
  CoapUdpIpChannelTxParams params;
  if (kind == COAP_REQUEST_MESSAGE) {
    params.ack_timeout_ms = COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS;
    params.max_retransmit = COAP_UDP_IP_CHANNEL_MAX_RETRANSMIT;
  } else {
    params.ack_timeout_ms = COAP_UDP_IP_CHANNEL_CONNECT_ACK_TIMEOUT_MS;
    params.max_retransmit = COAP_UDP_IP_CHANNEL_CONNECT_MAX_RETRANSMIT;
  }
  return params;
}

/** Must be called with coap_lock held. Initial ACK timeout: random in [t, t * ACK_RANDOM_PERCENT / 100] (RFC 7252). */
static uint32_t _CoapUdpIpChannel_initial_timeout_locked(const CoapUdpIpChannelTxParams* params) {
  uint32_t timeout = params->ack_timeout_ms;
  uint32_t max_timeout = (uint32_t)((uint64_t)timeout * COAP_UDP_IP_CHANNEL_ACK_RANDOM_PERCENT / 100U);
  if (max_timeout > timeout) {
    timeout += _CoapUdpIpChannel_rand_locked() % (max_timeout - timeout + 1);
  }
  return timeout;
}

/**
 * Encode a POST request into @p buf (COAP_UDP_IP_CHANNEL_PACKET_SIZE bytes): the 4-byte header (version 1, no token)
 * and the options Uri-Path and Content-Format (encoded by libcoap), then the payload. We use no token: the ACK is
 * matched by its message ID and the peer address, and every response is piggybacked.
 * Returns the length of the packet or -1.
 */
static int _CoapUdpIpChannel_build_request(uint8_t* buf, uint8_t type, uint16_t mid, const char* path,
                                           const uint8_t* payload, size_t payload_len) {
  const size_t size = COAP_UDP_IP_CHANNEL_PACKET_SIZE;
  size_t offset = 0;
  buf[offset++] = (uint8_t)((1U << 6) | ((type & 0x3U) << 4)); // version 1, type, token length 0
  buf[offset++] = COAP_REQUEST_CODE_POST;
  buf[offset++] = (uint8_t)(mid >> 8);
  buf[offset++] = (uint8_t)(mid & 0xFFU);

  size_t len = coap_opt_encode(buf + offset, size - offset, COAP_OPTION_URI_PATH, (const uint8_t*)path, strlen(path));
  if (len == 0) {
    goto fail;
  }
  offset += len;

  if (payload_len > 0) {
    uint8_t format[4];
    unsigned int format_len =
        coap_encode_var_safe(format, sizeof(format), COAP_MEDIATYPE_APPLICATION_OCTET_STREAM);
    len = coap_opt_encode(buf + offset, size - offset, COAP_OPTION_CONTENT_FORMAT - COAP_OPTION_URI_PATH, format,
                          format_len);
    if (len == 0 || offset + len + 1 + payload_len > size) {
      goto fail;
    }
    offset += len;
    buf[offset++] = 0xFF; // payload marker
    memcpy(buf + offset, payload, payload_len);
    offset += payload_len;
  }
  return (int)offset;

fail:
  COAP_UDP_IP_CHANNEL_ERR("Failed to build CoAP request /%s (payload of %zu bytes)", path, payload_len);
  return -1;
}

/** Must be called with coap_lock held. Build the request in flight of @p self into @p buf (see build_request). */
static int _CoapUdpIpChannel_build_in_flight_locked(const CoapUdpIpChannel* self, uint8_t* buf) {
  switch (self->tx_kind) {
  case COAP_REQUEST_CONNECT:
    return _CoapUdpIpChannel_build_request(buf, COAP_MESSAGE_CON, self->tx_mid, COAP_PATH_CONNECT, NULL, 0);
  case COAP_REQUEST_DISCONNECT:
    return _CoapUdpIpChannel_build_request(buf, COAP_MESSAGE_CON, self->tx_mid, COAP_PATH_DISCONNECT, NULL, 0);
  case COAP_REQUEST_MESSAGE: {
    const CoapUdpIpChannelQueuedMessage* msg = &self->queue[self->queue_head];
    return _CoapUdpIpChannel_build_request(buf, COAP_MESSAGE_CON, self->tx_mid, COAP_PATH_MESSAGE, msg->data,
                                           msg->len);
  }
  default:
    return -1;
  }
}

/**
 * Must be called with coap_lock held. Start the confirmable request @p kind (for COAP_REQUEST_MESSAGE: the head of
 * the queue) and build its first transmission into @p buf. The caller sends it after releasing the lock.
 * Returns the length of the packet or -1.
 */
static int _CoapUdpIpChannel_start_request_locked(CoapUdpIpChannel* self, uint8_t kind, uint8_t* buf) {
  CoapUdpIpChannelTxParams params = _CoapUdpIpChannel_tx_params(kind);
  self->tx_kind = kind;
  self->tx_mid = coap_next_mid++;
  self->tx_transmissions = 1;
  self->tx_timeout_ms = _CoapUdpIpChannel_initial_timeout_locked(&params);
  self->tx_deadline_ms = _CoapUdpIpChannel_now_ms() + self->tx_timeout_ms;
  if (kind == COAP_REQUEST_CONNECT) {
    coap_connects_in_flight++;
  }
  return _CoapUdpIpChannel_build_in_flight_locked(self, buf);
}

/** Must be called with coap_lock held. The request in flight is finished (answered, failed or replaced). */
static void _CoapUdpIpChannel_end_request_locked(CoapUdpIpChannel* self) {
  if (self->tx_kind == COAP_REQUEST_CONNECT) {
    coap_connects_in_flight--;
  }
  self->tx_kind = COAP_REQUEST_NONE;
}

/** Send a packet on the client socket. Must be called WITHOUT coap_lock held. */
static int _CoapUdpIpChannel_send_packet(const uint8_t* buf, int len, const struct sockaddr_storage* remote,
                                         socklen_t remote_len) {
  if (sendto(coap_sock, buf, (size_t)len, 0, (const struct sockaddr*)remote, remote_len) < 0) {
    int err = errno;
    COAP_UDP_IP_CHANNEL_ERR("Failed to send CoAP packet (%s)", strerror(err));
    return -err;
  }
  return 0;
}

/* ------------------------------------------------------------------------------------------------- */
/* Client side (I/O thread)                                                                           */
/* ------------------------------------------------------------------------------------------------- */

/**
 * Must be called with coap_lock held. The request in flight of @p self was answered with an ACK (code @p code) or a
 * reset (@p reset). Returns the length of the next request it built into coap_io_tx_buf (the next queued message),
 * or 0.
 */
static int _CoapUdpIpChannel_handle_answer_locked(CoapUdpIpChannel* self, bool reset, uint8_t code) {
  bool success = !reset && COAP_IS_SUCCESS(code);
  uint8_t kind = self->tx_kind;
  _CoapUdpIpChannel_end_request_locked(self);

  switch (kind) {
  case COAP_REQUEST_CONNECT:
    COAP_UDP_IP_CHANNEL_DEBUG("Connect response: %d", reset ? -1 : code);
    if (self->state == NETWORK_CHANNEL_STATE_CONNECTION_IN_PROGRESS) {
      if (success) {
        self->connect_failures = 0;
        _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CONNECTED);
      } else {
        COAP_UDP_IP_CHANNEL_WARN("Connect failed (%d) => try again", reset ? -1 : code);
        _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CONNECTION_FAILED);
        self->tx_deadline_ms = _CoapUdpIpChannel_now_ms() + _CoapUdpIpChannel_reconnect_delay_locked(self);
      }
    }
    return 0;

  case COAP_REQUEST_DISCONNECT:
    COAP_UDP_IP_CHANNEL_DEBUG("Disconnect response: %d", reset ? -1 : code);
    return 0;

  case COAP_REQUEST_MESSAGE:
    if (!success) {
      COAP_UDP_IP_CHANNEL_ERR("Message was rejected (%d) => lost connection", reset ? -1 : code);
      if (self->state == NETWORK_CHANNEL_STATE_CONNECTED) {
        _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_LOST_CONNECTION);
        self->tx_deadline_ms = _CoapUdpIpChannel_now_ms() + _CoapUdpIpChannel_reconnect_delay_locked(self);
      }
      return 0;
    }
    self->queue_head = (uint8_t)((self->queue_head + 1) % COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE);
    self->queue_count--;
    pthread_cond_broadcast(&coap_cond);
    if (self->queue_count > 0) {
      return _CoapUdpIpChannel_start_request_locked(self, COAP_REQUEST_MESSAGE, coap_io_tx_buf);
    }
    return 0;

  default:
    return 0;
  }
}

/** A datagram arrived on the client socket: match ACKs and resets with the request in flight of the sender. */
static void _CoapUdpIpChannel_handle_datagram(const uint8_t* buf, size_t len, const struct sockaddr* from) {
  if (!coap_pdu_parse(COAP_PROTO_UDP, buf, len, coap_rx_pdu)) {
    return;
  }
  coap_pdu_type_t type = coap_pdu_get_type(coap_rx_pdu);
  if (type != COAP_MESSAGE_ACK && type != COAP_MESSAGE_RST) {
    return; // nobody sends requests to the client socket, and NON responses (e.g. of a RIOT peer) are not needed
  }
  uint16_t mid = (uint16_t)coap_pdu_get_mid(coap_rx_pdu);
  uint8_t code = (uint8_t)coap_pdu_get_code(coap_rx_pdu);

  struct sockaddr_storage remote;
  socklen_t remote_len = 0;
  int next_len = 0;
  pthread_mutex_lock(&coap_lock);
  CoapUdpIpChannel* self = _CoapUdpIpChannel_find_by_addr_locked(from);
  if (self != NULL && self->tx_kind != COAP_REQUEST_NONE && self->tx_mid == mid) {
    next_len = _CoapUdpIpChannel_handle_answer_locked(self, type == COAP_MESSAGE_RST, code);
    remote = self->remote;
    remote_len = self->remote_len;
  }
  pthread_mutex_unlock(&coap_lock);

  if (next_len > 0) {
    (void)_CoapUdpIpChannel_send_packet(coap_io_tx_buf, next_len, &remote, remote_len);
  }
}

/** Must be called with coap_lock held. The request in flight of @p self got no ACK after its last retransmission. */
static void _CoapUdpIpChannel_handle_timeout_locked(CoapUdpIpChannel* self, int64_t now) {
  uint8_t kind = self->tx_kind;
  _CoapUdpIpChannel_end_request_locked(self);
  switch (kind) {
  case COAP_REQUEST_CONNECT:
    COAP_UDP_IP_CHANNEL_DEBUG("Connect timed out");
    if (self->state == NETWORK_CHANNEL_STATE_CONNECTION_IN_PROGRESS) {
      _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CONNECTION_FAILED);
      self->tx_deadline_ms = now + _CoapUdpIpChannel_reconnect_delay_locked(self);
    }
    break;
  case COAP_REQUEST_DISCONNECT:
    COAP_UDP_IP_CHANNEL_DEBUG("Disconnect timed out");
    break;
  case COAP_REQUEST_MESSAGE:
    COAP_UDP_IP_CHANNEL_ERR("Message was not acknowledged => lost connection");
    if (self->state == NETWORK_CHANNEL_STATE_CONNECTED) {
      _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_LOST_CONNECTION);
      self->tx_deadline_ms = now + _CoapUdpIpChannel_reconnect_delay_locked(self);
    }
    break;
  default:
    break;
  }
}

/**
 * Must be called with coap_lock held. Find the next due transmission (round-robin over all channels): a
 * retransmission or a connect attempt. Builds it into coap_io_tx_buf, copies the receiver to @p remote and returns its
 * length. Returns 0 if nothing is due; then @p wait_ms is the time until the next deadline (-1: none, 0: look again).
 */
static int _CoapUdpIpChannel_next_due_locked(struct sockaddr_storage* remote, socklen_t* remote_len,
                                             int64_t* wait_ms) {
  int64_t now = _CoapUdpIpChannel_now_ms();
  int64_t wait = -1;
  size_t num_bundles = _CoapUdpIpChannel_num_bundles();

  for (size_t k = 0; k < num_bundles; k++) {
    size_t i = (coap_cursor + k) % num_bundles;
    CoapUdpIpChannel* self = _CoapUdpIpChannel_of_bundle(i);
    if (self == NULL) {
      continue;
    }
    int len = 0;
    int64_t left = self->tx_deadline_ms - now;

    if (self->tx_kind != COAP_REQUEST_NONE) {
      if (left > 0) {
        wait = wait < 0 || left < wait ? left : wait;
        continue;
      }
      CoapUdpIpChannelTxParams params = _CoapUdpIpChannel_tx_params(self->tx_kind);
      if (self->tx_transmissions > params.max_retransmit) {
        _CoapUdpIpChannel_handle_timeout_locked(self, now);
        left = self->tx_deadline_ms - now; // a failed connection may reconnect now
      } else {
        self->tx_transmissions++;
        self->tx_timeout_ms = (uint32_t)((uint64_t)self->tx_timeout_ms * COAP_UDP_IP_CHANNEL_BACKOFF_PERCENT / 100U);
        self->tx_deadline_ms = now + self->tx_timeout_ms;
        len = _CoapUdpIpChannel_build_in_flight_locked(self, coap_io_tx_buf);
      }
    }

    if (len == 0 && _CoapUdpIpChannel_needs_connect_locked(self)) {
      if (left > 0) {
        wait = wait < 0 || left < wait ? left : wait;
        continue;
      }
      if (coap_connects_in_flight >= COAP_UDP_IP_CHANNEL_CONNECT_WINDOW) {
        continue; // a finished connect request frees a place (handled in this thread, which then scans again)
      }
      COAP_UDP_IP_CHANNEL_DEBUG("Sending connect request");
      _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CONNECTION_IN_PROGRESS);
      len = _CoapUdpIpChannel_start_request_locked(self, COAP_REQUEST_CONNECT, coap_io_tx_buf);
    }

    if (len != 0) {
      coap_cursor = i + 1;
      if (len < 0) {
        // Cannot be built (does not happen with valid sizes): give up on this request.
        _CoapUdpIpChannel_handle_timeout_locked(self, now);
        *wait_ms = 0;
        return 0;
      }
      *remote = self->remote;
      *remote_len = self->remote_len;
      return len;
    }
  }
  *wait_ms = wait;
  return 0;
}

/**
 * Handle every datagram that is waiting in the client socket (ACKs and resets), without blocking. Also called between
 * the sends of the I/O thread: with many requests in flight (a hub with ~100 peers), the ACKs must not wait in the
 * socket until everything that is due was sent (see the Zephyr channel).
 */
static void _CoapUdpIpChannel_drain_client_socket(void) {
  uint8_t rx[COAP_UDP_IP_CHANNEL_RX_SIZE];
  struct sockaddr_storage from;
  socklen_t from_len = sizeof(from);
  ssize_t len;
  while ((len = recvfrom(coap_sock, rx, sizeof(rx), MSG_DONTWAIT, (struct sockaddr*)&from, &from_len)) > 0) {
    _CoapUdpIpChannel_handle_datagram(rx, (size_t)len, (const struct sockaddr*)&from);
    from_len = sizeof(from);
  }
}

static void _CoapUdpIpChannel_drain_wake_pipe(void) {
  uint8_t buf[64];
  while (read(coap_wake_fds[0], buf, sizeof(buf)) > 0) {
  }
}

static void* _CoapUdpIpChannel_io_thread(void* arg) {
  (void)arg;

  while (true) {
    // Send everything that is due, and handle the ACKs that arrived in between
    int64_t wait_ms;
    while (true) {
      struct sockaddr_storage remote;
      socklen_t remote_len;
      pthread_mutex_lock(&coap_lock);
      int len = _CoapUdpIpChannel_next_due_locked(&remote, &remote_len, &wait_ms);
      if (len <= 0) {
        // Requests started by other threads after this point wake us up if they are due earlier.
        coap_io_wake_ms = wait_ms < 0 ? INT64_MAX : _CoapUdpIpChannel_now_ms() + wait_ms;
      }
      pthread_mutex_unlock(&coap_lock);
      if (len <= 0) {
        if (wait_ms != 0) {
          break;
        }
        continue;
      }
      (void)_CoapUdpIpChannel_send_packet(coap_io_tx_buf, len, &remote, remote_len);
      _CoapUdpIpChannel_drain_client_socket();
    }

    // Wait for requests (server), ACKs (client socket), a wake-up or the next deadline. The libcoap server handles
    // the requests (resource handlers) inside coap_io_process_with_fds.
    fd_set readfds;
    FD_ZERO(&readfds);
    FD_SET(coap_sock, &readfds);
    FD_SET(coap_wake_fds[0], &readfds);
    int nfds = (coap_sock > coap_wake_fds[0] ? coap_sock : coap_wake_fds[0]) + 1;
    uint32_t timeout_ms;
    if (wait_ms < 0) {
      timeout_ms = COAP_IO_WAIT; // until something happens
    } else if (wait_ms == 0) {
      timeout_ms = COAP_IO_NO_WAIT;
    } else {
      timeout_ms = wait_ms > UINT32_MAX - 1 ? UINT32_MAX - 1 : (uint32_t)wait_ms;
    }
    if (coap_io_process_with_fds(coap_ctx, timeout_ms, nfds, &readfds, NULL, NULL) < 0) {
      COAP_UDP_IP_CHANNEL_ERR("I/O thread: coap_io_process failed");
      usleep(10000);
      continue;
    }

    pthread_mutex_lock(&coap_lock);
    coap_io_wake_ms = 0; // awake: no wake-ups needed until the next wait
    pthread_mutex_unlock(&coap_lock);
    if (FD_ISSET(coap_wake_fds[0], &readfds)) {
      _CoapUdpIpChannel_drain_wake_pipe();
    }
    if (FD_ISSET(coap_sock, &readfds)) {
      _CoapUdpIpChannel_drain_client_socket();
    }
  }
  return NULL;
}

/* ------------------------------------------------------------------------------------------------- */
/* Server side (I/O thread, called by libcoap)                                                        */
/* A response code makes libcoap send a piggybacked ACK with that code. NON requests get no response   */
/* (no code set), like on Zephyr.                                                                     */
/* ------------------------------------------------------------------------------------------------- */

static const struct sockaddr* _CoapUdpIpChannel_session_addr(coap_session_t* session) {
  return &coap_session_get_addr_remote(session)->addr.sa;
}

static void _CoapUdpIpChannel_respond(const coap_pdu_t* request, coap_pdu_t* response, coap_pdu_code_t code) {
  if (coap_pdu_get_type(request) == COAP_MESSAGE_CON) {
    coap_pdu_set_code(response, code);
  }
}

static void _CoapUdpIpChannel_server_connect_handler(coap_resource_t* resource, coap_session_t* session,
                                                     const coap_pdu_t* request, const coap_string_t* query,
                                                     coap_pdu_t* response) {
  (void)resource;
  (void)query;
  COAP_UDP_IP_CHANNEL_DEBUG("Server connect handler");
  coap_pdu_code_t code;

  pthread_mutex_lock(&coap_lock);
  CoapUdpIpChannel* self = _CoapUdpIpChannel_find_by_addr_locked(_CoapUdpIpChannel_session_addr(session));
  if (self == NULL) {
    COAP_UDP_IP_CHANNEL_ERR("Server connect handler: Client has unknown IP address");
    code = COAP_RESPONSE_CODE_UNAUTHORIZED;
  } else if (self->state == NETWORK_CHANNEL_STATE_CLOSED) {
    COAP_UDP_IP_CHANNEL_ERR("Server connect handler: Channel is closed");
    code = COAP_RESPONSE_CODE_SERVICE_UNAVAILABLE;
  } else {
    // Do not update the state here (same as the RIOT and Zephyr channels): the connected state is only determined by
    // our client successfully connecting to the server of the other federate.
    // The peer (re)starts a session => its message IDs start from a new value.
    self->last_rx_mid_valid = false;
    code = COAP_RESPONSE_CODE_CHANGED;
  }
  pthread_mutex_unlock(&coap_lock);
  _CoapUdpIpChannel_respond(request, response, code);
}

static void _CoapUdpIpChannel_server_disconnect_handler(coap_resource_t* resource, coap_session_t* session,
                                                        const coap_pdu_t* request, const coap_string_t* query,
                                                        coap_pdu_t* response) {
  (void)resource;
  (void)query;
  COAP_UDP_IP_CHANNEL_DEBUG("Server disconnect handler");
  coap_pdu_code_t code;

  pthread_mutex_lock(&coap_lock);
  CoapUdpIpChannel* self = _CoapUdpIpChannel_find_by_addr_locked(_CoapUdpIpChannel_session_addr(session));
  if (self == NULL) {
    COAP_UDP_IP_CHANNEL_ERR("Server disconnect handler: Client has unknown IP address");
    code = COAP_RESPONSE_CODE_UNAUTHORIZED;
  } else {
    // It does not make sense to send data to a closed connection.
    if (self->state != NETWORK_CHANNEL_STATE_UNINITIALIZED) {
      _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CLOSED);
    }
    code = COAP_RESPONSE_CODE_CHANGED;
  }
  pthread_mutex_unlock(&coap_lock);
  _CoapUdpIpChannel_respond(request, response, code);
}

static void _CoapUdpIpChannel_server_message_handler(coap_resource_t* resource, coap_session_t* session,
                                                     const coap_pdu_t* request, const coap_string_t* query,
                                                     coap_pdu_t* response) {
  (void)resource;
  (void)query;
  COAP_UDP_IP_CHANNEL_DEBUG("Server message handler");

  pthread_mutex_lock(&coap_lock);
  CoapUdpIpChannel* self = _CoapUdpIpChannel_find_by_addr_locked(_CoapUdpIpChannel_session_addr(session));
  if (self == NULL) {
    pthread_mutex_unlock(&coap_lock);
    COAP_UDP_IP_CHANNEL_ERR("Server message handler: Client has unknown IP address");
    _CoapUdpIpChannel_respond(request, response, COAP_RESPONSE_CODE_UNAUTHORIZED);
    return;
  }
  if (self->state == NETWORK_CHANNEL_STATE_CLOSED) {
    pthread_mutex_unlock(&coap_lock);
    COAP_UDP_IP_CHANNEL_WARN("Server message handler: Channel is closed");
    _CoapUdpIpChannel_respond(request, response, COAP_RESPONSE_CODE_SERVICE_UNAVAILABLE);
    return;
  }

  // CoAP retransmits a CON request if our ACK got lost => do not deliver the message twice.
  // The sender has at most one CON message in flight per channel, so remembering the last ID is sufficient.
  // NON messages are never retransmitted and may arrive while a CON message is retransmitted, so they neither are
  // checked nor replace the remembered ID.
  uint16_t mid = (uint16_t)coap_pdu_get_mid(request);
  bool confirmable = coap_pdu_get_type(request) == COAP_MESSAGE_CON;
  if (confirmable && self->last_rx_mid_valid && self->last_rx_mid == mid) {
    pthread_mutex_unlock(&coap_lock);
    COAP_UDP_IP_CHANNEL_DEBUG("Server message handler: Duplicate message %u => only ACK", mid);
    _CoapUdpIpChannel_respond(request, response, COAP_RESPONSE_CODE_CHANGED);
    return;
  }
  void (*receive_callback)(FederatedConnectionBundle*, const FederateMessage*) = self->receive_callback;
  FederatedConnectionBundle* conn = self->federated_connection;
  pthread_mutex_unlock(&coap_lock);

  // Only needed during this handler: the receive callback copies the message into the runtime's event queue.
  FederateMessage msg;
  size_t payload_len = 0;
  const uint8_t* payload = NULL;
  if (!coap_get_data(request, &payload_len, &payload) || deserialize_from_protobuf(&msg, payload, payload_len) < 0) {
    COAP_UDP_IP_CHANNEL_ERR("Server message handler: Could not decode message");
    _CoapUdpIpChannel_respond(request, response, COAP_RESPONSE_CODE_BAD_REQUEST);
    return;
  }

  if (confirmable) {
    pthread_mutex_lock(&coap_lock);
    self->last_rx_mid = mid;
    self->last_rx_mid_valid = true;
    pthread_mutex_unlock(&coap_lock);
  }

  // Inform the runtime about the new message. Called without holding coap_lock.
  if (receive_callback != NULL) {
    receive_callback(conn, &msg);
  } else {
    COAP_UDP_IP_CHANNEL_WARN("Server message handler: No receive callback registered => dropping message");
  }
  _CoapUdpIpChannel_respond(request, response, COAP_RESPONSE_CODE_CHANGED);
}

/* ------------------------------------------------------------------------------------------------- */
/* Global initialization                                                                              */
/* ------------------------------------------------------------------------------------------------- */

/** Routes libcoap's log messages to the NET log module of reactor-uc. */
static void _CoapUdpIpChannel_coap_log_handler(coap_log_t level, const char* message) {
  size_t len = strlen(message);
  while (len > 0 && (message[len - 1] == '\n' || message[len - 1] == '\r')) {
    len--;
  }
  if (level <= COAP_LOG_ERR) {
    LF_ERR(NET, "libcoap: %.*s", (int)len, message);
  } else if (level <= COAP_LOG_WARN) {
    LF_WARN(NET, "libcoap: %.*s", (int)len, message);
  } else if (level <= COAP_LOG_INFO) {
    LF_INFO(NET, "libcoap: %.*s", (int)len, message);
  } else {
    LF_DEBUG(NET, "libcoap: %.*s", (int)len, message);
  }
}

static bool _CoapUdpIpChannel_set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  return flags >= 0 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0 && fcntl(fd, F_SETFD, FD_CLOEXEC) == 0;
}

static void _CoapUdpIpChannel_add_resource(const char* path, coap_method_handler_t handler) {
  coap_resource_t* resource = coap_resource_init(coap_make_str_const(path), 0);
  coap_register_request_handler(resource, COAP_REQUEST_POST, handler);
  coap_add_resource(coap_ctx, resource);
}

static bool _CoapUdpIpChannel_init_globals(int family) {
  const char* host = getenv(COAP_UDP_IP_CHANNEL_HOST_ENV);
  if (host == NULL || host[0] == '\0') {
    host = COAP_UDP_IP_CHANNEL_SERVER_HOST;
  }
  // The family of the local address decides (e.g. LF_COAP_HOST=::1 with IPv6 peers).
  if (host != NULL) {
    family = strchr(host, ':') != NULL ? AF_INET6 : AF_INET;
  }
  coap_family = family;

  struct sockaddr_storage local;
  socklen_t local_len = _CoapUdpIpChannel_make_addr(&local, family, host, COAP_UDP_IP_CHANNEL_PORT);
  if (local_len == 0) {
    COAP_UDP_IP_CHANNEL_ERR("Invalid local address %s", host);
    return false;
  }

  pthread_condattr_t cond_attr;
  pthread_condattr_init(&cond_attr);
#if !defined(__APPLE__)
  pthread_condattr_setclock(&cond_attr, CLOCK_MONOTONIC); // timed waits use _CoapUdpIpChannel_now_ms
#endif
  pthread_cond_init(&coap_cond, &cond_attr);
  pthread_condattr_destroy(&cond_attr);

  coap_rand_state = (uint32_t)_CoapUdpIpChannel_now_ms() ^ ((uint32_t)getpid() << 16) ^ 0x9E3779B9U;
  if (coap_rand_state == 0) {
    coap_rand_state = 1;
  }
  coap_next_mid = (uint16_t)_CoapUdpIpChannel_rand_locked();

  // Server: libcoap context with one UDP endpoint and the resources
  coap_startup();
  coap_set_log_handler(_CoapUdpIpChannel_coap_log_handler);
  coap_set_log_level(COAP_LOG_WARN);
  coap_ctx = coap_new_context(NULL);
  coap_rx_pdu = coap_pdu_init(COAP_MESSAGE_ACK, COAP_EMPTY_CODE, 0, COAP_UDP_IP_CHANNEL_RX_SIZE);
  if (coap_ctx == NULL || coap_rx_pdu == NULL) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to create the libcoap context");
    return false;
  }
  coap_address_t endpoint_addr;
  coap_address_init(&endpoint_addr);
  memcpy(&endpoint_addr.addr, &local, local_len);
  endpoint_addr.size = local_len;
  if (coap_new_endpoint(coap_ctx, &endpoint_addr, COAP_PROTO_UDP) == NULL) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to start the CoAP server on %s port %d", host != NULL ? host : "any",
                            COAP_UDP_IP_CHANNEL_PORT);
    return false;
  }
  _CoapUdpIpChannel_add_resource(COAP_PATH_CONNECT, _CoapUdpIpChannel_server_connect_handler);
  _CoapUdpIpChannel_add_resource(COAP_PATH_DISCONNECT, _CoapUdpIpChannel_server_disconnect_handler);
  _CoapUdpIpChannel_add_resource(COAP_PATH_MESSAGE, _CoapUdpIpChannel_server_message_handler);

  // Client socket: bound to the local address (ephemeral port), so that the peers see our address as the source
  coap_sock = socket(family, SOCK_DGRAM, IPPROTO_UDP);
  if (coap_sock < 0 || !_CoapUdpIpChannel_set_nonblocking(coap_sock)) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to create the client socket (%s)", strerror(errno));
    return false;
  }
  if (host != NULL) {
    struct sockaddr_storage client;
    socklen_t client_len = _CoapUdpIpChannel_make_addr(&client, family, host, 0);
    if (bind(coap_sock, (struct sockaddr*)&client, client_len) < 0) {
      COAP_UDP_IP_CHANNEL_ERR("Failed to bind the client socket to %s (%s)", host, strerror(errno));
      return false;
    }
  }

  if (pipe(coap_wake_fds) < 0 || !_CoapUdpIpChannel_set_nonblocking(coap_wake_fds[0]) ||
      !_CoapUdpIpChannel_set_nonblocking(coap_wake_fds[1])) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to create the wake-up pipe (%s)", strerror(errno));
    return false;
  }
  if (coap_sock >= FD_SETSIZE || coap_wake_fds[0] >= FD_SETSIZE) {
    COAP_UDP_IP_CHANNEL_ERR("File descriptors above FD_SETSIZE cannot be used with select()");
    return false;
  }

  if (pthread_create(&coap_io_thread, NULL, _CoapUdpIpChannel_io_thread, NULL) != 0) {
    COAP_UDP_IP_CHANNEL_ERR("Failed to create the I/O thread");
    return false;
  }

  COAP_UDP_IP_CHANNEL_INFO("Initialized: server on %s port %d, send queue of %d messages per channel, ACK timeout %d "
                           "ms",
                           host != NULL ? host : "any", COAP_UDP_IP_CHANNEL_PORT, COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE,
                           COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS);
  return true;
}

/* ------------------------------------------------------------------------------------------------- */
/* NetworkChannel interface (runtime thread)                                                          */
/* ------------------------------------------------------------------------------------------------- */

static lf_ret_t CoapUdpIpChannel_open_connection(NetworkChannel* untyped_self) {
  COAP_UDP_IP_CHANNEL_DEBUG("Open connection");
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;

  if (!coap_globals_init_ok || self->remote_len == 0) {
    return LF_ERR;
  }

  // Server: nothing to do. Every federate is a CoAP server. The connection is considered established
  // once our client successfully connected to the server of the other federate.
  // Client: the I/O thread connects asynchronously.
  pthread_mutex_lock(&coap_lock);
  _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_OPEN);
  self->tx_deadline_ms = _CoapUdpIpChannel_now_ms(); // connect right away
  pthread_mutex_unlock(&coap_lock);

  _CoapUdpIpChannel_wake_io();
  return LF_OK;
}

/**
 * Must be called with coap_lock held. Wait until the queued messages are acknowledged (or dropped because the
 * connection was lost), at most until @p deadline (_CoapUdpIpChannel_now_ms).
 */
static void _CoapUdpIpChannel_wait_queue_acked_locked(CoapUdpIpChannel* self, int64_t deadline) {
  while (self->state == NETWORK_CHANNEL_STATE_CONNECTED && self->queue_count > 0) {
    int64_t now = _CoapUdpIpChannel_now_ms();
    if (now >= deadline) {
      COAP_UDP_IP_CHANNEL_WARN("%d queued messages not acknowledged in time", self->queue_count);
      return;
    }
#if defined(__APPLE__)
    // macOS has no pthread_condattr_setclock: wait relative to now
    struct timespec rel = {.tv_sec = (deadline - now) / 1000, .tv_nsec = ((deadline - now) % 1000) * 1000000};
    pthread_cond_timedwait_relative_np(&coap_cond, &coap_lock, &rel);
#else
    struct timespec abs;
    clock_gettime(CLOCK_MONOTONIC, &abs);
    int64_t ns = (int64_t)abs.tv_nsec + (deadline - now) * 1000000;
    abs.tv_sec += (time_t)(ns / 1000000000);
    abs.tv_nsec = (long)(ns % 1000000000);
    pthread_cond_timedwait(&coap_cond, &coap_lock, &abs);
#endif
  }
}

static void CoapUdpIpChannel_close_connection(NetworkChannel* untyped_self) {
  COAP_UDP_IP_CHANNEL_DEBUG("Close connection");
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;
  int64_t deadline = _CoapUdpIpChannel_now_ms() + COAP_UDP_IP_CHANNEL_CLOSE_TIMEOUT_MS;
  uint8_t buf[COAP_UDP_IP_CHANNEL_PACKET_SIZE];
  struct sockaddr_storage remote;
  socklen_t remote_len = 0;
  int len = 0;
  bool wake = false;

  pthread_mutex_lock(&coap_lock);
  _CoapUdpIpChannel_wait_queue_acked_locked(self, deadline);

  // Immediately close the channel (drops what is still queued)
  bool was_open = self->state != NETWORK_CHANNEL_STATE_UNINITIALIZED && self->state != NETWORK_CHANNEL_STATE_CLOSED;
  _CoapUdpIpChannel_set_state_locked(self, NETWORK_CHANNEL_STATE_CLOSED);

  // Inform the other federate that the channel is closed (best effort, replaces a /connect in flight)
  if (was_open && coap_globals_init_ok && self->tx_kind != COAP_REQUEST_DISCONNECT) {
    _CoapUdpIpChannel_end_request_locked(self);
    len = _CoapUdpIpChannel_start_request_locked(self, COAP_REQUEST_DISCONNECT, buf);
    remote = self->remote;
    remote_len = self->remote_len;
    wake = _CoapUdpIpChannel_needs_wake_locked(self);
  }
  pthread_mutex_unlock(&coap_lock);

  if (len > 0) {
    (void)_CoapUdpIpChannel_send_packet(buf, len, &remote, remote_len);
    if (wake) {
      _CoapUdpIpChannel_wake_io(); // retransmissions
    }
  }
}

/**
 * The timing messages of a clock-sync round are sent non-confirmable (NON). They carry the physical time at which
 * they were sent, so a delayed delivery is wrong rather than late: a retransmitted SyncResponse (or a message that
 * waited for the ACK of the previous one) arrives with an old timestamp and yields a wrong clock offset. A lost
 * message only loses the round (sequence numbers), and the next round starts one period later.
 * Priority messages build the clock-sync tree and stay confirmable.
 */
static bool _CoapUdpIpChannel_is_non_confirmable(const FederateMessage* message) {
  if (message->which_message != FederateMessage_clock_sync_msg_tag) {
    return false;
  }
  switch (message->message.clock_sync_msg.which_message) {
  case ClockSyncMessage_request_sync_tag:
  case ClockSyncMessage_sync_response_tag:
  case ClockSyncMessage_delay_request_tag:
  case ClockSyncMessage_delay_response_tag:
    return true;
  default:
    return false;
  }
}

/** Send a NON message right away: it bypasses the send queue. The server does not answer it. */
static lf_ret_t _CoapUdpIpChannel_send_non_confirmable(CoapUdpIpChannel* self, const FederateMessage* message) {
  uint8_t payload[COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE];
  int payload_len = serialize_to_protobuf(message, payload, sizeof(payload));
  if (payload_len < 0) {
    COAP_UDP_IP_CHANNEL_ERR("Could not encode protobuf (larger than COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE = %d?)",
                            (int)COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE);
    return LF_ERR;
  }

  pthread_mutex_lock(&coap_lock);
  bool connected = self->state == NETWORK_CHANNEL_STATE_CONNECTED;
  uint16_t mid = coap_next_mid++;
  struct sockaddr_storage remote = self->remote;
  socklen_t remote_len = self->remote_len;
  pthread_mutex_unlock(&coap_lock);
  if (!connected) {
    return LF_ERR;
  }

  uint8_t buf[COAP_UDP_IP_CHANNEL_PACKET_SIZE];
  int len = _CoapUdpIpChannel_build_request(buf, COAP_MESSAGE_NON, mid, COAP_PATH_MESSAGE, payload, (size_t)payload_len);
  if (len < 0 || _CoapUdpIpChannel_send_packet(buf, len, &remote, remote_len) < 0) {
    return LF_ERR;
  }
  return LF_OK;
}

static lf_ret_t CoapUdpIpChannel_send_blocking(NetworkChannel* untyped_self, const FederateMessage* message) {
  COAP_UDP_IP_CHANNEL_DEBUG("Send blocking");
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;

  if (_CoapUdpIpChannel_is_non_confirmable(message)) {
    return _CoapUdpIpChannel_send_non_confirmable(self, message);
  }

  uint8_t buf[COAP_UDP_IP_CHANNEL_PACKET_SIZE];
  struct sockaddr_storage remote;
  socklen_t remote_len = 0;
  int len = 0;
  bool wake = false;
  pthread_mutex_lock(&coap_lock);
  // Wait for a free slot in the send queue (woken up when a message is acknowledged or the queue is dropped).
  while (true) {
    if (self->state != NETWORK_CHANNEL_STATE_CONNECTED) {
      pthread_mutex_unlock(&coap_lock);
      return LF_ERR;
    }
    if (self->queue_count < COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE) {
      break;
    }
    pthread_cond_wait(&coap_cond, &coap_lock);
  }

  // Serialize directly into the queue slot. The I/O thread retransmits from there until the ACK arrives.
  CoapUdpIpChannelQueuedMessage* slot =
      &self->queue[(self->queue_head + self->queue_count) % COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE];
  int payload_len = serialize_to_protobuf(message, slot->data, sizeof(slot->data));
  if (payload_len < 0) {
    pthread_mutex_unlock(&coap_lock);
    COAP_UDP_IP_CHANNEL_ERR("Could not encode protobuf (larger than COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE = %d?)",
                            (int)COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE);
    return LF_ERR;
  }
  slot->len = (uint16_t)payload_len;
  self->queue_count++;

  // The queue was empty => this message goes out right away (from this thread, without waking up the I/O thread
  // unless its retransmission is due before the I/O thread wakes up anyway). Otherwise the ACK of the previous one
  // sends it.
  if (self->tx_kind == COAP_REQUEST_NONE) {
    len = _CoapUdpIpChannel_start_request_locked(self, COAP_REQUEST_MESSAGE, buf);
    remote = self->remote;
    remote_len = self->remote_len;
    wake = _CoapUdpIpChannel_needs_wake_locked(self);
  }
  pthread_mutex_unlock(&coap_lock);

  if (len > 0) {
    // A failed send is like a lost packet: the I/O thread retransmits.
    (void)_CoapUdpIpChannel_send_packet(buf, len, &remote, remote_len);
    if (wake) {
      _CoapUdpIpChannel_wake_io(); // new retransmission deadline
    }
  }

#if COAP_UDP_IP_CHANNEL_SEND_WAIT_FOR_ACK
  // Wait until the queue is acknowledged or dropped. This is bounded by the CoAP retransmission timeout.
  pthread_mutex_lock(&coap_lock);
  while (self->state == NETWORK_CHANNEL_STATE_CONNECTED && self->queue_count > 0) {
    pthread_cond_wait(&coap_cond, &coap_lock);
  }
  bool success = self->state == NETWORK_CHANNEL_STATE_CONNECTED;
  pthread_mutex_unlock(&coap_lock);
  return success ? LF_OK : LF_ERR;
#else
  return LF_OK;
#endif
}

static void CoapUdpIpChannel_register_receive_callback(NetworkChannel* untyped_self,
                                                       void (*receive_callback)(FederatedConnectionBundle* conn,
                                                                                const FederateMessage* msg),
                                                       FederatedConnectionBundle* conn) {
  COAP_UDP_IP_CHANNEL_INFO("Register receive callback");
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;

  pthread_mutex_lock(&coap_lock);
  self->receive_callback = receive_callback;
  self->federated_connection = conn;
  pthread_mutex_unlock(&coap_lock);
}

static bool CoapUdpIpChannel_is_connected(NetworkChannel* untyped_self) {
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;
  pthread_mutex_lock(&coap_lock);
  bool connected = self->state == NETWORK_CHANNEL_STATE_CONNECTED;
  pthread_mutex_unlock(&coap_lock);
  return connected;
}

static void CoapUdpIpChannel_free(NetworkChannel* untyped_self) {
  COAP_UDP_IP_CHANNEL_DEBUG("Free");
  CoapUdpIpChannel* self = (CoapUdpIpChannel*)untyped_self;

  pthread_mutex_lock(&coap_lock);
  // The runtime frees the channels right after its last messages (e.g. FederateStopped, which tells the peer not to
  // wait for our inputs anymore) without closing them first. Deliver what is still queued (bounded).
  _CoapUdpIpChannel_wait_queue_acked_locked(self, _CoapUdpIpChannel_now_ms() + COAP_UDP_IP_CHANNEL_CLOSE_TIMEOUT_MS);
  // The channel stays reachable through its bundle => reject requests of the peer and do not connect anymore.
  // A /disconnect in flight is still retransmitted by the I/O thread.
  _CoapUdpIpChannel_flush_queue_locked(self);
  if (self->tx_kind == COAP_REQUEST_CONNECT) {
    _CoapUdpIpChannel_end_request_locked(self);
  }
  self->state = NETWORK_CHANNEL_STATE_CLOSED;
  self->receive_callback = NULL;
  pthread_mutex_unlock(&coap_lock);
}

void CoapUdpIpChannel_ctor(CoapUdpIpChannel* self, const char* remote_address, int remote_protocol_family) {
  assert(self != NULL);
  assert(remote_address != NULL);

  // Super fields
  self->super.expected_connect_duration = COAP_UDP_IP_CHANNEL_EXPECTED_CONNECT_DURATION;
  self->super.type = NETWORK_CHANNEL_TYPE_COAP_UDP_IP;
  self->super.mode = NETWORK_CHANNEL_MODE_ASYNC;
  self->super.is_connected = CoapUdpIpChannel_is_connected;
  self->super.open_connection = CoapUdpIpChannel_open_connection;
  self->super.close_connection = CoapUdpIpChannel_close_connection;
  self->super.send_blocking = CoapUdpIpChannel_send_blocking;
  self->super.register_receive_callback = CoapUdpIpChannel_register_receive_callback;
  self->super.free = CoapUdpIpChannel_free;

  // Initialize the global CoAP server and client if not already done
  pthread_mutex_lock(&coap_lock);
  bool init = !coap_globals_initialized;
  coap_globals_initialized = true;
  pthread_mutex_unlock(&coap_lock);
  if (init) {
    coap_globals_init_ok = _CoapUdpIpChannel_init_globals(remote_protocol_family);
  }

  // Concrete fields (with coap_lock held: the I/O thread may already look at this channel through its bundle, e.g.
  // when a test constructs a freed channel again)
  pthread_mutex_lock(&coap_lock);
  self->state = NETWORK_CHANNEL_STATE_UNINITIALIZED;
  self->tx_kind = COAP_REQUEST_NONE;
  self->tx_transmissions = 0;
  self->tx_mid = 0;
  self->tx_timeout_ms = 0;
  self->tx_deadline_ms = 0;
  self->connect_failures = 0;
  self->queue_head = 0;
  self->queue_count = 0;
  self->last_rx_mid_valid = false;
  self->last_rx_mid = 0;
  self->receive_callback = NULL;
  self->federated_connection = NULL;

  // Convert the remote address. An IPv4 peer of an IPv6 socket is addressed by its IPv4-mapped IPv6 address.
  struct sockaddr_storage remote;
  socklen_t remote_len =
      _CoapUdpIpChannel_make_addr(&remote, remote_protocol_family, remote_address, COAP_UDP_IP_CHANNEL_PORT);
  if (remote_len != 0 && coap_family == AF_INET6 && remote_protocol_family == AF_INET) {
    struct sockaddr_in6 mapped = {.sin6_family = AF_INET6, .sin6_port = htons(COAP_UDP_IP_CHANNEL_PORT)};
    mapped.sin6_addr.s6_addr[10] = 0xFF;
    mapped.sin6_addr.s6_addr[11] = 0xFF;
    memcpy(&mapped.sin6_addr.s6_addr[12], &((struct sockaddr_in*)&remote)->sin_addr, 4);
    memset(&remote, 0, sizeof(remote));
    memcpy(&remote, &mapped, sizeof(mapped));
    remote_len = sizeof(mapped);
  } else if (remote_len != 0 && coap_family == AF_INET && remote_protocol_family != AF_INET) {
    COAP_UDP_IP_CHANNEL_ERR("IPv6 peer %s, but the CoAP channel uses IPv4 (set %s to an IPv6 address)",
                            remote_address, COAP_UDP_IP_CHANNEL_HOST_ENV);
    remote_len = 0;
  }
  if (remote_len == 0) {
    COAP_UDP_IP_CHANNEL_ERR("Error parsing IP-Address %s (family %d)", remote_address, remote_protocol_family);
  }
  self->remote = remote;
  self->remote_len = remote_len;
  pthread_mutex_unlock(&coap_lock);
}
