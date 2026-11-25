#include "reactor-uc/runtime_observer.h"

__attribute__((weak)) void lf_runtime_event_observed(Environment* env, RuntimeEvent event) {
  (void)env;
  (void)event;
}
