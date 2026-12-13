/**
 * Platform test of the POSIX (libcoap) CoAP network channel (see test/platform/zephyr/coap_channel_test and
 * test/platform/riot/coap_channel_test for the other platforms).
 *
 * The channel connects to the CoAP server of its own federate over the loopback interface, i.e. the same channel is
 * client and server: /connect and /message requests sent by the channel are handled by the server handlers of the
 * very same channel. The wire-format tests send hand-made requests (as the Zephyr channel encodes them: no token,
 * POST, Uri-Path, Content-Format octet-stream) from a raw UDP socket on 127.0.0.1, which the server also identifies as
 * the peer of the channel.
 */
#include "reactor-uc/platform/posix/coap_udp_ip_channel.h"
#include "reactor-uc/reactor-uc.h"
#include "reactor-uc/serialization.h"
#include "unity.h"
#include "../../../unit/test_util.h"
#include <arpa/inet.h>
#include <inttypes.h>
#include <poll.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MESSAGE_CONTENT "Hello World1234"
#define MESSAGE_CONNECTION_ID 42
#define REMOTE_ADDRESS "127.0.0.1"
#define REMOTE_PROTOCOL_FAMILY AF_INET
#define UNREACHABLE_ADDRESS "127.0.0.3" // no CoAP server
#define CONNECT_TIMEOUT_MS 2000
#define NUM_MESSAGES 10
#define NUM_MANY_MESSAGES (4 * COAP_UDP_IP_CHANNEL_SEND_QUEUE_SIZE + 3)

Reactor parent;
FederatedEnvironment env;
Environment* _lf_environment = &env.super;
FederatedConnectionBundle bundle;
FederatedConnectionBundle* net_bundles[] = {&bundle};
StartupCoordinator startup_coordinator;
ShutdownCoordinator shutdown_coordinator;

CoapUdpIpChannel _coap_channel;
NetworkChannel* channel = &_coap_channel.super;

/* Filled by the receive callback, which runs in the I/O thread of the channel. The assertions are done in the test
 * thread (Unity must not fail from another thread). */
static atomic_int received_count = 0;
static int32_t received_conn_ids[NUM_MANY_MESSAGES];
static int received_which[NUM_MANY_MESSAGES];
static char received_payload[sizeof(MESSAGE_CONTENT)];
static FederatedConnectionBundle* received_bundle = NULL;

static void sleep_ms(int ms) {
  struct timespec ts = {.tv_sec = ms / 1000, .tv_nsec = (long)(ms % 1000) * 1000000};
  nanosleep(&ts, NULL);
}

void setUp(void) {
  /* init environment */
  FederatedEnvironment_ctor(&env, NULL, NULL, false, net_bundles, 1, &startup_coordinator, &shutdown_coordinator, NULL);

  /* init channel */
  CoapUdpIpChannel_ctor(&_coap_channel, REMOTE_ADDRESS, REMOTE_PROTOCOL_FAMILY);

  /* init bundle */
  FederatedConnectionBundle_ctor(&bundle, &parent, channel, NULL, NULL, 0, NULL, NULL, 0, 0);

  received_count = 0;
  received_bundle = NULL;
  memset(received_conn_ids, 0, sizeof(received_conn_ids));
  memset(received_which, 0, sizeof(received_which));
  memset(received_payload, 0, sizeof(received_payload));
}

void tearDown(void) {
  channel->free(channel);
  /* Let outstanding requests (e.g. /disconnect) of this test complete, so they do not reach the channel of the next
   * test, which has the same remote address. */
  sleep_ms(50);
}

/* HELPERS */
static bool wait_until_connected(void) {
  for (int i = 0; i < CONNECT_TIMEOUT_MS / 10; i++) {
    if (channel->is_connected(channel)) {
      return true;
    }
    sleep_ms(10);
  }
  return channel->is_connected(channel);
}

static void wait_for_messages(int count) {
  for (int i = 0; i < 300 && received_count < count; i++) {
    sleep_ms(10);
  }
}

static void build_message(FederateMessage* msg, int32_t conn_id) {
  memset(msg, 0, sizeof(*msg));
  msg->which_message = FederateMessage_tagged_message_tag;

  TaggedMessage* port_message = &msg->message.tagged_message;
  port_message->conn_id = conn_id;
  memcpy(port_message->payload.bytes, MESSAGE_CONTENT, sizeof(MESSAGE_CONTENT)); // NOLINT
  port_message->payload.size = sizeof(MESSAGE_CONTENT);
}

void server_callback_handler(FederatedConnectionBundle* self, const FederateMessage* _msg) {
  int i = received_count;
  if (i < NUM_MANY_MESSAGES) {
    received_which[i] = (int)_msg->which_message;
    if (_msg->which_message == FederateMessage_tagged_message_tag) {
      const TaggedMessage* msg = &_msg->message.tagged_message;
      received_conn_ids[i] = msg->conn_id;
      memcpy(received_payload, msg->payload.bytes, sizeof(received_payload));
      received_payload[sizeof(received_payload) - 1] = '\0';
    }
  }
  received_bundle = self;
  received_count++;
}

/** A UDP socket bound to 127.0.0.1 (the address of the channel's peer) that talks to the CoAP server directly. */
static int open_raw_peer_socket(void) {
  int sock = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
  TEST_ASSERT_TRUE(sock >= 0);
  struct sockaddr_in local = {.sin_family = AF_INET, .sin_port = 0};
  inet_pton(AF_INET, REMOTE_ADDRESS, &local.sin_addr);
  TEST_ASSERT_EQUAL(0, bind(sock, (struct sockaddr*)&local, sizeof(local)));
  return sock;
}

/** A request as the Zephyr channel encodes it: no token, POST, Uri-Path, Content-Format octet-stream, payload. */
static size_t build_raw_request(uint8_t* buf, uint8_t type, uint16_t mid, const char* path, const uint8_t* payload,
                                size_t payload_len) {
  size_t len = 0;
  buf[len++] = (uint8_t)(0x40 | (type << 4)); // version 1, token length 0
  buf[len++] = 0x02;                          // POST
  buf[len++] = (uint8_t)(mid >> 8);
  buf[len++] = (uint8_t)mid;
  size_t path_len = strlen(path);
  buf[len++] = (uint8_t)((11 << 4) | path_len); // Uri-Path (option 11), length < 13
  memcpy(buf + len, path, path_len);
  len += path_len;
  if (payload_len > 0) {
    buf[len++] = (uint8_t)((1 << 4) | 1); // Content-Format (option 12 = 11 + 1), 1 byte
    buf[len++] = 42;                      // application/octet-stream
    buf[len++] = 0xFF;
    memcpy(buf + len, payload, payload_len);
    len += payload_len;
  }
  return len;
}

/** Send @p len bytes to the server and return the length of the response (0 if none within @p timeout_ms). */
static ssize_t raw_exchange(int sock, const uint8_t* req, size_t len, uint8_t* resp, size_t resp_size,
                            int timeout_ms) {
  struct sockaddr_in server = {.sin_family = AF_INET, .sin_port = htons(COAP_UDP_IP_CHANNEL_PORT)};
  inet_pton(AF_INET, REMOTE_ADDRESS, &server.sin_addr);
  TEST_ASSERT_EQUAL((ssize_t)len, sendto(sock, req, len, 0, (struct sockaddr*)&server, sizeof(server)));
  struct pollfd pfd = {.fd = sock, .events = POLLIN};
  if (poll(&pfd, 1, timeout_ms) <= 0) {
    return 0;
  }
  return recv(sock, resp, resp_size, 0);
}

/* TESTS */
void test_open_connection_non_blocking(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));

  TEST_ASSERT_TRUE(wait_until_connected());
}

void test_send_fails_if_not_connected(void) {
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);

  TEST_ASSERT_FALSE(channel->is_connected(channel));
  TEST_ASSERT_EQUAL(LF_ERR, channel->send_blocking(channel, &msg));
  TEST_ASSERT_EQUAL(0, received_count);
}

void test_client_send_and_server_recv(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);

  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);
  TEST_ASSERT_OK(channel->send_blocking(channel, &msg));

  wait_for_messages(1);
  TEST_ASSERT_EQUAL(1, received_count);
  TEST_ASSERT_EQUAL(MESSAGE_CONNECTION_ID, received_conn_ids[0]);
  TEST_ASSERT_EQUAL_STRING(MESSAGE_CONTENT, received_payload);
  TEST_ASSERT_EQUAL_PTR(&bundle, received_bundle);
}

void test_send_multiple_messages_in_order(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);

  // More messages than the send queue holds: send_blocking waits for free slots.
  FederateMessage msg;
  for (int32_t i = 0; i < NUM_MANY_MESSAGES; i++) {
    build_message(&msg, i);
    TEST_ASSERT_OK(channel->send_blocking(channel, &msg));
  }

  wait_for_messages(NUM_MANY_MESSAGES);

  // Every message is delivered exactly once and in order.
  TEST_ASSERT_EQUAL(NUM_MANY_MESSAGES, received_count);
  for (int32_t i = 0; i < NUM_MANY_MESSAGES; i++) {
    TEST_ASSERT_EQUAL(i, received_conn_ids[i]);
  }
}

void test_send_unreliable_fails_if_not_connected(void) {
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);

  TEST_ASSERT_NOT_NULL(channel->send_unreliable);
  TEST_ASSERT_FALSE(channel->is_connected(channel));
  TEST_ASSERT_EQUAL(LF_ERR, channel->send_unreliable(channel, &msg));
  TEST_ASSERT_EQUAL(0, received_count);
}

void test_send_unreliable_delivers_tagged_message(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);

  // A tagged message of a @lossy connection is sent non-confirmable and bypasses the send queue.
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);
  TEST_ASSERT_OK(channel->send_unreliable(channel, &msg));

  wait_for_messages(1);
  TEST_ASSERT_EQUAL(1, received_count);
  TEST_ASSERT_EQUAL(MESSAGE_CONNECTION_ID, received_conn_ids[0]);
  TEST_ASSERT_EQUAL_STRING(MESSAGE_CONTENT, received_payload);
}

void test_clock_sync_message_is_delivered(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);

  // The runtime sends the clock-sync timing messages with send_unreliable (non-confirmable).
  FederateMessage msg;
  memset(&msg, 0, sizeof(msg));
  msg.which_message = FederateMessage_clock_sync_msg_tag;
  msg.message.clock_sync_msg.which_message = ClockSyncMessage_sync_response_tag;
  TEST_ASSERT_OK(channel->send_unreliable(channel, &msg));

  wait_for_messages(1);
  TEST_ASSERT_EQUAL(1, received_count);
  TEST_ASSERT_EQUAL(FederateMessage_clock_sync_msg_tag, received_which[0]);
}

void test_close_connection(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);

  channel->close_connection(channel);
  TEST_ASSERT_FALSE(channel->is_connected(channel));

  // Sending on a closed channel fails and nothing is delivered.
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);
  TEST_ASSERT_EQUAL(LF_ERR, channel->send_blocking(channel, &msg));
  sleep_ms(100);
  TEST_ASSERT_EQUAL(0, received_count);
}

void test_reopen_connection_after_close(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->close_connection(channel);
  TEST_ASSERT_FALSE(channel->is_connected(channel));

  // Let the /disconnect request complete before reconnecting.
  sleep_ms(100);

  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());

  channel->register_receive_callback(channel, server_callback_handler, &bundle);
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);
  TEST_ASSERT_OK(channel->send_blocking(channel, &msg));
  wait_for_messages(1);
  TEST_ASSERT_EQUAL(1, received_count);
}

void test_unreachable_peer_does_not_connect(void) {
  // A channel to an address without a CoAP server keeps trying, but never connects.
  channel->free(channel);
  CoapUdpIpChannel_ctor(&_coap_channel, UNREACHABLE_ADDRESS, REMOTE_PROTOCOL_FAMILY);
  TEST_ASSERT_OK(channel->open_connection(channel));
  sleep_ms(3 * COAP_UDP_IP_CHANNEL_ACK_TIMEOUT_MS);
  TEST_ASSERT_FALSE(channel->is_connected(channel));
  channel->free(channel);

  // The connect window is free again: the channel to the real peer connects.
  CoapUdpIpChannel_ctor(&_coap_channel, REMOTE_ADDRESS, REMOTE_PROTOCOL_FAMILY);
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
}

/* Wire format, as a Zephyr or RIOT peer sees it */

void test_wire_connect_and_duplicate_message(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  channel->register_receive_callback(channel, server_callback_handler, &bundle);
  int sock = open_raw_peer_socket();
  uint8_t req[COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE + COAP_UDP_IP_CHANNEL_HEADER_SIZE];
  uint8_t resp[64];

  // /connect: piggybacked ACK 2.04 with the same message ID and no token
  size_t len = build_raw_request(req, 0 /* CON */, 0x1234, "connect", NULL, 0);
  ssize_t resp_len = raw_exchange(sock, req, len, resp, sizeof(resp), 1000);
  TEST_ASSERT_EQUAL(4, resp_len);
  TEST_ASSERT_EQUAL_HEX8(0x60, resp[0]); // version 1, ACK, token length 0
  TEST_ASSERT_EQUAL_HEX8(0x44, resp[1]); // 2.04 Changed
  TEST_ASSERT_EQUAL_HEX8(0x12, resp[2]);
  TEST_ASSERT_EQUAL_HEX8(0x34, resp[3]);

  // /message (CON), sent twice with the same message ID (our ACK got lost): ACKed twice, delivered once
  FederateMessage msg;
  build_message(&msg, MESSAGE_CONNECTION_ID);
  uint8_t payload[COAP_UDP_IP_CHANNEL_MAX_MESSAGE_SIZE];
  int payload_len = serialize_to_protobuf(&msg, payload, sizeof(payload));
  TEST_ASSERT_TRUE(payload_len > 0);
  len = build_raw_request(req, 0 /* CON */, 0x1235, "message", payload, (size_t)payload_len);
  for (int i = 0; i < 2; i++) {
    resp_len = raw_exchange(sock, req, len, resp, sizeof(resp), 1000);
    TEST_ASSERT_EQUAL(4, resp_len);
    TEST_ASSERT_EQUAL_HEX8(0x60, resp[0]);
    TEST_ASSERT_EQUAL_HEX8(0x44, resp[1]);
    TEST_ASSERT_EQUAL_HEX8(0x35, resp[3]);
  }
  wait_for_messages(1);
  sleep_ms(50);
  TEST_ASSERT_EQUAL(1, received_count);
  TEST_ASSERT_EQUAL(MESSAGE_CONNECTION_ID, received_conn_ids[0]);

  // /message (NON): delivered, but not answered
  len = build_raw_request(req, 1 /* NON */, 0x1236, "message", payload, (size_t)payload_len);
  resp_len = raw_exchange(sock, req, len, resp, sizeof(resp), 200);
  TEST_ASSERT_EQUAL(0, resp_len);
  wait_for_messages(2);
  TEST_ASSERT_EQUAL(2, received_count);
  close(sock);
}

void test_wire_unknown_peer_is_rejected(void) {
  TEST_ASSERT_OK(channel->open_connection(channel));
  TEST_ASSERT_TRUE(wait_until_connected());
  // A client on another address than the peer of the channel gets 4.01 Unauthorized.
  int sock = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
  struct sockaddr_in local = {.sin_family = AF_INET, .sin_port = 0};
  inet_pton(AF_INET, "127.0.0.2", &local.sin_addr);
  TEST_ASSERT_EQUAL(0, bind(sock, (struct sockaddr*)&local, sizeof(local)));
  uint8_t req[32];
  uint8_t resp[64];
  size_t len = build_raw_request(req, 0 /* CON */, 0x2000, "connect", NULL, 0);
  ssize_t resp_len = raw_exchange(sock, req, len, resp, sizeof(resp), 1000);
  TEST_ASSERT_EQUAL(4, resp_len);
  TEST_ASSERT_EQUAL_HEX8(0x60, resp[0]);
  TEST_ASSERT_EQUAL_HEX8(0x81, resp[1]); // 4.01 Unauthorized
  close(sock);
}

int main(void) {
  UNITY_BEGIN();
  RUN_TEST(test_open_connection_non_blocking);
  RUN_TEST(test_send_fails_if_not_connected);
  RUN_TEST(test_client_send_and_server_recv);
  RUN_TEST(test_send_multiple_messages_in_order);
  RUN_TEST(test_send_unreliable_fails_if_not_connected);
  RUN_TEST(test_send_unreliable_delivers_tagged_message);
  RUN_TEST(test_clock_sync_message_is_delivered);
  RUN_TEST(test_close_connection);
  RUN_TEST(test_reopen_connection_after_close);
  RUN_TEST(test_unreachable_peer_does_not_connect);
  RUN_TEST(test_wire_connect_and_duplicate_message);
  RUN_TEST(test_wire_unknown_peer_is_rejected);
  return UNITY_END();
}
