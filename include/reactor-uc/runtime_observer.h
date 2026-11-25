#ifndef REACTOR_UC_RUNTIME_OBSERVER_H
#define REACTOR_UC_RUNTIME_OBSERVER_H

/**
 * @file runtime_observer.h
 * @brief Hook for observing runtime events that are otherwise only visible in the log.
 *
 * The runtime reports dropped messages and events, and the milestones of the federated startup, to
 * lf_runtime_event_observed. An application can count them, e.g. to check after a benchmark run that nothing was
 * dropped, also when logging is disabled. Clock-sync rounds have their own hook with the round's measurements, see
 * lf_clock_sync_round_observed in clock_synchronization.h.
 */

typedef struct Environment Environment;

/** A runtime event reported to lf_runtime_event_observed. */
typedef enum {
  // A message from another federate was dropped because the input's buffer (payload pool) was full.
  RUNTIME_EVENT_FED_INPUT_BUFFER_FULL = 0,
  // A message from another federate arrived for a tag that is already in the past (safe-to-process violation), and
  // it could not be scheduled at the current tag either, so it was dropped.
  RUNTIME_EVENT_FED_INPUT_PAST_TAG_DROPPED = 1,
  // A message from another federate was dropped because its tag is after the stop tag.
  RUNTIME_EVENT_FED_INPUT_AFTER_STOP_TAG = 2,
  // A message from another federate was dropped for another reason: an invalid tag, a full event queue, a payload
  // that could not be deserialized, an unknown connection or an unknown message type.
  RUNTIME_EVENT_FED_INPUT_DROPPED_OTHER = 3,
  // A message for another federate was dropped because its channel was not connected.
  RUNTIME_EVENT_FED_OUTPUT_NOT_CONNECTED = 4,
  // A local event (an action, a delayed connection) was dropped: its buffer was full, or the scheduler rejected it.
  RUNTIME_EVENT_EVENT_DROPPED = 5,
  // An incoming clock-sync message was dropped because the clock-sync event pool was full.
  RUNTIME_EVENT_CLOCK_SYNC_MSG_DROPPED = 6,
  // A clock-sync response did not belong to the current round (out of order) and was ignored.
  RUNTIME_EVENT_CLOCK_SYNC_OUT_OF_ORDER = 7,
  // An incoming startup or shutdown coordination message was dropped (event pool full), or a handshake response
  // could not be sent. The protocol retries handshakes; a dropped shutdown announcement is not retried.
  RUNTIME_EVENT_COORDINATION_MSG_DROPPED = 8,
  // Startup milestones of a federate, reported once each: connected to all neighbors, startup handshake with all
  // neighbors completed, start time negotiated (just before the start tag is scheduled).
  RUNTIME_EVENT_STARTUP_CONNECTED = 9,
  RUNTIME_EVENT_STARTUP_HANDSHAKE_COMPLETED = 10,
  RUNTIME_EVENT_STARTUP_NEGOTIATION_COMPLETED = 11,
  RUNTIME_EVENT_COUNT = 12, // Number of event kinds, e.g. for an array of counters.
} RuntimeEvent;

/**
 * @brief Called by the runtime for every RuntimeEvent.
 *
 * The runtime provides an empty weak default. An application can define this function to count the events or to
 * record the time of the startup milestones.
 *
 * It is called from the context in which the event happens: from the scheduler, but also from the threads of the
 * network channels while they deliver a message, possibly inside the runtime's critical section. It must therefore
 * return quickly, must not block, log, allocate or call into the runtime; incrementing a counter (atomically, if the
 * application reads it concurrently) or reading a clock is fine.
 */
void lf_runtime_event_observed(Environment* env, RuntimeEvent event);

#endif
