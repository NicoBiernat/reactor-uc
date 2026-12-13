#include "reactor-uc/reactor-uc.h"
#include "reactor-uc/schedulers/dynamic/scheduler.h"
#include "unity.h"

#include <string.h>

// Tests the sender side of @lossy connections: their tagged messages go through NetworkChannel::send_unreliable,
// the tagged messages of all other connections and the startup/shutdown coordination always go through
// send_blocking, and the timing messages of clock synchronization use send_unreliable if the channel has it.
//
// The federate is built with the same macros as generated code, on a mock channel that records which send function
// was called. The environment is not started: the tests drive the flush reactions and the coordinators' system
// event handlers directly.

typedef struct {
  NetworkChannel super;
  int blocking_calls;
  int unreliable_calls;
  FederateMessage last_blocking;
  FederateMessage last_unreliable;
} MockChannel;

static bool MockChannel_is_connected(NetworkChannel* self) {
  (void)self;
  return true;
}
static lf_ret_t MockChannel_open_connection(NetworkChannel* self) {
  (void)self;
  return LF_OK;
}
static void MockChannel_close_connection(NetworkChannel* self) { (void)self; }
static lf_ret_t MockChannel_send_blocking(NetworkChannel* untyped_self, const FederateMessage* message) {
  MockChannel* self = (MockChannel*)untyped_self;
  self->blocking_calls++;
  self->last_blocking = *message;
  return LF_OK;
}
static lf_ret_t MockChannel_send_unreliable(NetworkChannel* untyped_self, const FederateMessage* message) {
  MockChannel* self = (MockChannel*)untyped_self;
  self->unreliable_calls++;
  self->last_unreliable = *message;
  return LF_OK;
}
static void MockChannel_register_receive_callback(NetworkChannel* self,
                                                  void (*receive_callback)(FederatedConnectionBundle* conn,
                                                                           const FederateMessage* message),
                                                  FederatedConnectionBundle* conn) {
  (void)self;
  (void)receive_callback;
  (void)conn;
}
static void MockChannel_free(NetworkChannel* self) { (void)self; }

static void MockChannel_ctor(MockChannel* self, bool can_send_unreliably) {
  memset(self, 0, sizeof(*self));
  self->super.mode = NETWORK_CHANNEL_MODE_ASYNC;
  self->super.type = NETWORK_CHANNEL_TYPE_COAP_UDP_IP;
  self->super.expected_connect_duration = MSEC(10);
  self->super.is_connected = MockChannel_is_connected;
  self->super.open_connection = MockChannel_open_connection;
  self->super.close_connection = MockChannel_close_connection;
  self->super.send_blocking = MockChannel_send_blocking;
  self->super.send_unreliable = can_send_unreliably ? MockChannel_send_unreliable : NULL;
  self->super.register_receive_callback = MockChannel_register_receive_callback;
  self->super.free = MockChannel_free;
}

static void MockChannel_reset(MockChannel* self) {
  self->blocking_calls = 0;
  self->unreliable_calls = 0;
}

// Whether the next federate's channel gets a send_unreliable function.
static bool channel_can_send_unreliably = true;

// Two outputs to the same neighbor: one @lossy, one reliable.
LF_DEFINE_FEDERATED_OUTPUT_CONNECTION_STRUCT(Fed, lossy_out, int)
LF_DEFINE_FEDERATED_OUTPUT_CONNECTION_CTOR(Fed, lossy_out, int, 0, true)
LF_DEFINE_FEDERATED_OUTPUT_CONNECTION_STRUCT(Fed, reliable_out, int)
LF_DEFINE_FEDERATED_OUTPUT_CONNECTION_CTOR(Fed, reliable_out, int, 1, false)

typedef struct {
  FederatedConnectionBundle super;
  MockChannel channel;
  LF_FEDERATED_OUTPUT_CONNECTION_INSTANCE(Fed, lossy_out);
  LF_FEDERATED_OUTPUT_CONNECTION_INSTANCE(Fed, reliable_out);
  LF_FEDERATED_CONNECTION_BUNDLE_BOOKKEEPING_INSTANCES(0, 2);
} LF_FEDERATED_CONNECTION_BUNDLE_TYPE(Fed, Other);

static int serialize_int(const void* user_struct, size_t user_struct_size, unsigned char* msg_buf) {
  memcpy(msg_buf, user_struct, user_struct_size);
  return (int)user_struct_size;
}

LF_FEDERATED_CONNECTION_BUNDLE_CTOR_SIGNATURE(Fed, Other) {
  LF_FEDERATED_CONNECTION_BUNDLE_CTOR_PREAMBLE();
  MockChannel_ctor(&self->channel, channel_can_send_unreliably);
  LF_FEDERATED_CONNECTION_BUNDLE_CALL_CTOR();
  LF_INITIALIZE_FEDERATED_OUTPUT_CONNECTION(Fed, lossy_out, serialize_int);
  LF_INITIALIZE_FEDERATED_OUTPUT_CONNECTION(Fed, reliable_out, serialize_int);
}

LF_DEFINE_STARTUP_COORDINATOR_STRUCT(Fed, 1, 8);
LF_DEFINE_STARTUP_COORDINATOR_CTOR(Fed, 1, 1, 8, 5, JOIN_IMMEDIATELY);
LF_DEFINE_SHUTDOWN_COORDINATOR_STRUCT(Fed, 6);
LF_DEFINE_SHUTDOWN_COORDINATOR_CTOR(Fed, 1, 6);
LF_DEFINE_CLOCK_SYNC_STRUCT(Fed, 1, 4);
LF_DEFINE_CLOCK_SYNC_DEFAULTS_CTOR(Fed, 1, 4, false);

typedef struct {
  Reactor super;
  LF_FEDERATED_CONNECTION_BUNDLE_INSTANCE(Fed, Other);
  LF_FEDERATE_BOOKKEEPING_INSTANCES(1, 2);
  LF_DEFINE_STARTUP_COORDINATOR(Fed);
  LF_DEFINE_SHUTDOWN_COORDINATOR(Fed);
  LF_DEFINE_CLOCK_SYNC(Fed);
} MainFed;

LF_REACTOR_CTOR_SIGNATURE(MainFed) {
  LF_REACTOR_CTOR(MainFed);
  LF_FEDERATE_CTOR_PREAMBLE();
  LF_INITIALIZE_FEDERATED_CONNECTION_BUNDLE(Fed, Other);
  LF_INITIALIZE_STARTUP_COORDINATOR(Fed);
  LF_INITIALIZE_SHUTDOWN_COORDINATOR(Fed);
  LF_INITIALIZE_CLOCK_SYNC(Fed);
}

// Like LF_ENTRY_POINT_FEDERATED, but without assembling and starting the environment.
static MainFed main_reactor;
static FederatedEnvironment env;
Environment* _lf_environment = &env.super;
static DynamicScheduler scheduler;
static ArbitraryEvent events[8];
static EventQueue event_queue;
static ArbitraryEvent system_events[16];
static EventQueue system_event_queue;
static Reaction* level_tail[8];
static lf_level_word_t level_occupied[LF_LEVEL_WORDS(8)];
static ReactionQueue reaction_queue;

static MockChannel* channel;

void setUp(void) {
  memset(&main_reactor, 0, sizeof(main_reactor));
  EventQueue_ctor(&event_queue, events, 8);
  EventQueue_ctor(&system_event_queue, system_events, 16);
  ReactionQueue_ctor(&reaction_queue, level_tail, level_occupied, 8);
  DynamicScheduler_ctor(&scheduler, _lf_environment, &event_queue, &system_event_queue, &reaction_queue, FOREVER,
                        false);
  FederatedEnvironment_ctor(&env, (Reactor*)&main_reactor, &scheduler.super, false,
                            (FederatedConnectionBundle**)&main_reactor._bundles, 1,
                            &main_reactor.startup_coordinator.super, &main_reactor.shutdown_coordinator.super,
                            &main_reactor.clock_sync.super);
  MainFed_ctor(&main_reactor, NULL, _lf_environment);
  env.net_bundles_size = 1;
  env.net_bundles = (FederatedConnectionBundle**)&main_reactor._bundles;
  channel = &main_reactor.Fed_Other_bundle.channel;
  MockChannel_reset(channel);
}

void tearDown(void) { Environment_free(&env.super); }

/** Stage a value on a federated output (as lf_set does at the end of a tag) and run its flush reaction. */
static void flush_output(FederatedOutputConnection* conn, int value) {
  Port* port = &conn->flush_reactor.input_port;
  memcpy(port->value_ptr, &value, sizeof(value));
  port->super.is_present = true;
  conn->super.super.is_registered_for_cleanup = true;
  conn->flush_reactor.flush_reaction.body(&conn->flush_reactor.flush_reaction);
  port->super.is_present = false;
  conn->super.super.is_registered_for_cleanup = false;
}

void test_lossy_output_sends_unreliably(void) {
  flush_output(&main_reactor.Fed_Other_bundle.lossy_out.super, 42);
  TEST_ASSERT_EQUAL_INT(1, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(0, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(FederateMessage_tagged_message_tag, channel->last_unreliable.which_message);
  TEST_ASSERT_EQUAL_INT(0, channel->last_unreliable.message.tagged_message.conn_id);
  int received = 0;
  memcpy(&received, channel->last_unreliable.message.tagged_message.payload.bytes, sizeof(received));
  TEST_ASSERT_EQUAL_INT(42, received);
}

void test_reliable_output_sends_blocking(void) {
  flush_output(&main_reactor.Fed_Other_bundle.reliable_out.super, 7);
  TEST_ASSERT_EQUAL_INT(0, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(1, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(FederateMessage_tagged_message_tag, channel->last_blocking.which_message);
  TEST_ASSERT_EQUAL_INT(1, channel->last_blocking.message.tagged_message.conn_id);
}

void test_bundle_with_lossy_output_validates(void) {
  // Passes because the mock channel has send_unreliable. Without it, validate() would abort.
  FederatedConnectionBundle_validate(&main_reactor.Fed_Other_bundle.super);
}

/** Hand a startup coordination message from neighbor 0 to the startup coordinator, as the runtime does. */
static void handle_startup_msg(pb_size_t which_message) {
  StartupCoordinator* coordinator = &main_reactor.startup_coordinator.super;
  StartupEvent* payload = NULL;
  TEST_ASSERT_EQUAL(LF_OK,
                    coordinator->super.payload_pool.allocate(&coordinator->super.payload_pool, (void**)&payload));
  memset(payload, 0, sizeof(*payload));
  payload->neighbor_index = 0;
  payload->msg.which_message = which_message;
  SystemEvent event = SYSTEM_EVENT_INIT(NEVER_TAG, &coordinator->super, payload);
  coordinator->super.handle(&coordinator->super, &event);
}

void test_startup_coordination_stays_reliable(void) {
  handle_startup_msg(StartupCoordination_startup_handshake_request_tag);
  TEST_ASSERT_EQUAL_INT(1, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(0, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(FederateMessage_startup_coordination_tag, channel->last_blocking.which_message);
}

void test_shutdown_coordination_stays_reliable(void) {
  // A shutdown request of this federate is forwarded to every neighbor.
  ShutdownCoordinator* coordinator = &main_reactor.shutdown_coordinator.super;
  ShutdownEvent* payload = NULL;
  TEST_ASSERT_EQUAL(LF_OK,
                    coordinator->super.payload_pool.allocate(&coordinator->super.payload_pool, (void**)&payload));
  memset(payload, 0, sizeof(*payload));
  payload->neighbor_index = -1;
  payload->msg.which_message = ShutdownCoordination_shutdown_time_announcement_tag;
  payload->msg.message.shutdown_time_announcement.current_tag.time = 0;
  payload->msg.message.shutdown_time_announcement.shutdown_tag.time = SEC(1);
  SystemEvent event = SYSTEM_EVENT_INIT(NEVER_TAG, &coordinator->super, payload);
  coordinator->super.handle(&coordinator->super, &event);
  TEST_ASSERT_EQUAL_INT(1, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(0, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(FederateMessage_shutdown_coordination_tag, channel->last_blocking.which_message);
}

/** Hand a clock-sync message from neighbor 0 to clock synchronization, as the runtime does. */
static void handle_clock_sync_msg(pb_size_t which_message) {
  ClockSynchronization* clock_sync = &main_reactor.clock_sync.super;
  ClockSyncEvent* payload = NULL;
  TEST_ASSERT_EQUAL(LF_OK, clock_sync->super.payload_pool.allocate(&clock_sync->super.payload_pool, (void**)&payload));
  memset(payload, 0, sizeof(*payload));
  payload->neighbor_index = 0;
  payload->msg.which_message = which_message;
  tag_t tag = {.time = MSEC(5), .microstep = 0};
  SystemEvent event = SYSTEM_EVENT_INIT(tag, &clock_sync->super, payload);
  clock_sync->super.handle(&clock_sync->super, &event);
}

void test_clock_sync_timing_message_sent_unreliably(void) {
  // A DelayRequest is answered with a DelayResponse: a timing message.
  handle_clock_sync_msg(ClockSyncMessage_delay_request_tag);
  TEST_ASSERT_EQUAL_INT(1, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(0, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(ClockSyncMessage_delay_response_tag,
                        channel->last_unreliable.message.clock_sync_msg.which_message);
}

void test_clock_sync_priority_message_stays_reliable(void) {
  // A PriorityRequest is answered with our priority: it builds the clock-sync tree.
  handle_clock_sync_msg(ClockSyncMessage_priority_request_tag);
  TEST_ASSERT_EQUAL_INT(0, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(1, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(ClockSyncMessage_priority_tag, channel->last_blocking.message.clock_sync_msg.which_message);
}

void test_clock_sync_timing_message_falls_back_to_blocking(void) {
  // On a channel that cannot send unreliably, timing messages are sent reliably.
  channel->super.send_unreliable = NULL;
  handle_clock_sync_msg(ClockSyncMessage_delay_request_tag);
  TEST_ASSERT_EQUAL_INT(0, channel->unreliable_calls);
  TEST_ASSERT_EQUAL_INT(1, channel->blocking_calls);
  TEST_ASSERT_EQUAL_INT(ClockSyncMessage_delay_response_tag,
                        channel->last_blocking.message.clock_sync_msg.which_message);
}

int main(void) {
  UNITY_BEGIN();
  RUN_TEST(test_lossy_output_sends_unreliably);
  RUN_TEST(test_reliable_output_sends_blocking);
  RUN_TEST(test_bundle_with_lossy_output_validates);
  RUN_TEST(test_startup_coordination_stays_reliable);
  RUN_TEST(test_shutdown_coordination_stays_reliable);
  RUN_TEST(test_clock_sync_timing_message_sent_unreliably);
  RUN_TEST(test_clock_sync_priority_message_stays_reliable);
  RUN_TEST(test_clock_sync_timing_message_falls_back_to_blocking);
  return UNITY_END();
}
