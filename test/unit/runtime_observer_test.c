#include "unity.h"

#define ACTION_LIB_POLICY ACTION_POLICY_DROP
#define ACTION_LIB_MAX_PENDING 1
#include "action_lib.h"

// Checks that a dropped action event is reported to lf_runtime_event_observed.
static int observed[RUNTIME_EVENT_COUNT];

void lf_runtime_event_observed(Environment* env, RuntimeEvent event) {
  (void)env;
  TEST_ASSERT_TRUE(event < RUNTIME_EVENT_COUNT);
  observed[event]++;
}

LF_DEFINE_REACTION_BODY(ActionLib, reaction) {
  LF_SCOPE_SELF(ActionLib);
  LF_SCOPE_ACTION(ActionLib, act);

  if (self->cnt == 0) {
    // Fill the single-slot buffer, then schedule a second event, which is dropped (DROP policy).
    TEST_ASSERT_EQUAL(LF_OK, lf_schedule(act, MSEC(2), 41));
    TEST_ASSERT_EQUAL(0, observed[RUNTIME_EVENT_EVENT_DROPPED]);
    TEST_ASSERT_EQUAL(LF_OK, lf_schedule(act, MSEC(4), 42));
    TEST_ASSERT_EQUAL(1, observed[RUNTIME_EVENT_EVENT_DROPPED]);
  }
  self->cnt++;
}

LF_DEFINE_REACTION_BODY(ActionLib, r_shutdown) {
  LF_SCOPE_SELF(ActionLib);
  TEST_ASSERT_EQUAL(2, self->cnt);
  for (int i = 0; i < RUNTIME_EVENT_COUNT; i++) {
    TEST_ASSERT_EQUAL(i == RUNTIME_EVENT_EVENT_DROPPED ? 1 : 0, observed[i]);
  }
}

void test_run() { lf_start(); }
int main() {
  UNITY_BEGIN();
  RUN_TEST(test_run);
  return UNITY_END();
}
