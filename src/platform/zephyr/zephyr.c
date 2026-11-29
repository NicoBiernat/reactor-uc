#include "reactor-uc/platform/zephyr/zephyr.h"
#include "reactor-uc/logging.h"
#include <assert.h>
#include <stdbool.h>
#include <string.h>

#include <zephyr/fatal_types.h>

// Make sure k_timeout_t (passed to k_sleep and k_sem_take) stores ticks as uint64 (default: true),
// otherwise the maximum timeout time is too low at high tick rates:
// ~5 days at 10k, ~12 hours at 100k, ~71 minutes at 1M ticks per second
#ifndef CONFIG_TIMEOUT_64BIT
#error "CONFIG_TIMEOUT_64BIT required"
#endif

static PlatformZephyr platform;

void Platform_vprintf(const char* fmt, va_list args) { vprintk(fmt, args); }

// Catch kernel panics from Zephyr
void k_sys_fatal_error_handler(unsigned int reason, const struct arch_esf* esf) {
  (void)esf;
  LF_ERR(PLATFORM, "Zephyr kernel panic reason=%d", reason);
  throw("Zephyr kernel panic");
}

instant_t PlatformZephyr_get_physical_time(Platform* super) {
  (void)super;
#ifdef CONFIG_TIMER_HAS_64BIT_CYCLE_COUNTER
  // use high resolution 64-bit hardware counter if available
  return NSEC(k_cyc_to_ns_floor64(k_cycle_get_64()));
#else
  // fallback to kernel ticks (less resolution)
  return NSEC(k_ticks_to_ns_floor64(k_uptime_ticks()));
#endif
}

// The sleep time resolution depends on the kernel tick rate (CONFIG_SYS_CLOCK_TICKS_PER_SEC).
// A sleep time shorter than the time per tick will be rounded to the next tick.
// It defaults to 10000 for CONFIG_TICKLESS_KERNEL (default: true) -> 100us per tick
// or 100 for non-tickless kernel (or CONFIG_QEMU_TARGET, CONFIG_SOC_POSIX) -> 10ms per tick.
lf_ret_t PlatformZephyr_wait_for(Platform* super, interval_t duration) {
  (void)super;
  if (duration <= 0)
    return LF_OK;
  LF_DEBUG(PLATFORM, "Waiting duration " PRINTF_TIME " nsec", duration);

  int32_t ms_remaining = k_sleep(K_NSEC(duration));
  while (ms_remaining > 0) { // only if awoken early (should not happen)
    ms_remaining = k_sleep(K_MSEC(ms_remaining));
  }
  return LF_OK;
}

#ifdef CONFIG_TIMER_HAS_64BIT_CYCLE_COUNTER
// Lower bound of the cycle count at kernel tick 0 (set in Platform_ctor). Physical time counts from cycle 0, the
// kernel's ticks from the start of the system timer driver; some counters already run before (e.g. since reset).
static uint64_t tick_zero_cycles;
#endif

// ceil(x * num / den) without overflowing for large x (needs num * den < 2^64).
static uint64_t scale_ceil(uint64_t x, uint64_t num, uint64_t den) {
  return (x / den) * num + ((x % den) * num + den - 1) / den;
}

// Absolute kernel timeout at the first tick at or after the physical time `wakeup_time`. A relative timeout is rounded
// up to whole ticks and gets one extra tick (the kernel cannot tell how much of the current tick has passed), so it
// wakes up to 2 ticks late; the absolute one wakes at most 1 tick late and never early: the tick fires at a cycle count
// >= tick_zero_cycles + its offset, and tick_zero_cycles is a lower bound of the real one.
static k_timeout_t wakeup_timeout(instant_t wakeup_time) {
  if (wakeup_time == FOREVER) {
    return K_FOREVER;
  }
#ifdef CONFIG_TIMER_HAS_64BIT_CYCLE_COUNTER
  uint64_t cycles = scale_ceil((uint64_t)wakeup_time, sys_clock_hw_cycles_per_sec(), NSEC_PER_SEC);
  cycles = cycles > tick_zero_cycles ? cycles - tick_zero_cycles : 0;
  uint64_t ticks = scale_ceil(cycles, CONFIG_SYS_CLOCK_TICKS_PER_SEC, sys_clock_hw_cycles_per_sec());
#else
  uint64_t ticks = scale_ceil((uint64_t)wakeup_time, CONFIG_SYS_CLOCK_TICKS_PER_SEC, NSEC_PER_SEC);
#endif
  return K_TIMEOUT_ABS_TICKS(ticks);
}

lf_ret_t PlatformZephyr_wait_until(Platform* super, instant_t wakeup_time) {
  LF_DEBUG(PLATFORM, "Waiting until " PRINTF_TIME, wakeup_time);
  if (wakeup_time <= super->get_physical_time(super)) {
    return LF_OK;
  }
  k_timeout_t timeout = wakeup_timeout(wakeup_time);
  while (k_sleep(timeout) > 0) { // only if awoken early by k_wakeup (should not happen), sleep until the same tick
  }
  return LF_OK;
}

lf_ret_t PlatformZephyr_wait_until_interruptible(Platform* super, instant_t wakeup_time) {
  PlatformZephyr* self = (PlatformZephyr*)super;
  LF_DEBUG(PLATFORM, "Wait until interruptible " PRINTF_TIME, wakeup_time);
  instant_t now = super->get_physical_time(super);
  if (wakeup_time < now) {
    return LF_OK;
  }

  // At the wakeup time itself, only check for a pending event (as a zero relative timeout did before).
  int ret = k_sem_take(&self->sem, wakeup_time == now ? K_NO_WAIT : wakeup_timeout(wakeup_time));

  if (ret == 0) {
    LF_DEBUG(PLATFORM, "Wait until interrupted");
    return LF_SLEEP_INTERRUPTED;
  } else if (ret == -EAGAIN ||
             ret == -EBUSY) { // EAGAIN means that we timed out. EBUSY means we passed in a wait of zero.
    LF_DEBUG(PLATFORM, "Wait until completed");
    return LF_OK;
  } else {
    LF_ERR(PLATFORM, "Wait until failed with %d", ret);
    return LF_ERR;
  }
}

void PlatformZephyr_notify(Platform* super) {
  PlatformZephyr* self = (PlatformZephyr*)super;
  LF_DEBUG(PLATFORM, "New async event");
  k_sem_give(&self->sem);
}

void Platform_ctor(Platform* super) {
  PlatformZephyr* self = (PlatformZephyr*)super;
  super->get_physical_time = PlatformZephyr_get_physical_time;
  super->wait_until = PlatformZephyr_wait_until;
  super->wait_for = PlatformZephyr_wait_for;
  super->wait_until_interruptible = PlatformZephyr_wait_until_interruptible;
  super->notify = PlatformZephyr_notify;
#ifdef CONFIG_TIMER_HAS_64BIT_CYCLE_COUNTER
  // Read the cycles first: a tick that passes before the tick count is read only lowers the bound.
  // cycles - tick_zero < (ticks + 1) * cycles per tick, so tick_zero > cycles - (ticks + 1) * cycles per tick.
  uint64_t cycles_now = k_cycle_get_64();
  uint64_t ticks_now = (uint64_t)k_uptime_ticks();
  uint64_t span = scale_ceil(ticks_now + 1, sys_clock_hw_cycles_per_sec(), CONFIG_SYS_CLOCK_TICKS_PER_SEC);
  tick_zero_cycles = cycles_now > span ? cycles_now - span : 0;
#endif
#if defined(CONFIG_CORTEX_M_SYSTICK) && defined(CONFIG_TICKLESS_KERNEL)
  // The physical time comes from the system timer. In tickless mode, Zephyr's SysTick driver resets the 24-bit
  // counter whenever it reprograms the next timeout, and the cycles between its last read and the reset are not
  // counted. So the clock runs slow, the more the busier the federate is (measured on an RP2040: -40 ppm idle,
  // -660 ppm on a busy clock-sync grandmaster).
  LF_WARN(PLATFORM, "System timer is the 24-bit SysTick (extended in software) in tickless mode: physical time may "
                    "run slow under load. Use a dedicated hardware timer with enough bits as the system timer.");
#endif
  // Initialize semaphore with initial count 0 and limit 1.
  int ret = k_sem_init(&self->sem, 0, 1);
  if (ret != 0) {
    LF_ERR(PLATFORM, "Failed to initialize semaphore");
    validate(false);
  }
}

Platform* Platform_new() { return &platform.super; }

void MutexZephyr_lock(Mutex* super) {
  MutexZephyr* self = (MutexZephyr*)super;
  validaten(k_mutex_lock(&self->mutex, K_FOREVER));
}

void MutexZephyr_unlock(Mutex* super) {
  MutexZephyr* self = (MutexZephyr*)super;
  validaten(k_mutex_unlock(&self->mutex));
}

void Mutex_ctor(Mutex* super) {
  MutexZephyr* self = (MutexZephyr*)super;
  super->lock = MutexZephyr_lock;
  super->unlock = MutexZephyr_unlock;
  validaten(k_mutex_init(&self->mutex));
}