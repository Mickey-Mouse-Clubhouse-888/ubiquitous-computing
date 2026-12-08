/*
 * member2_actuator.c
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 *
 * Member 2: Hard Real-Time Actuator & Safety Lead (Leong Jun Qiang, A24CS5048)
 * Subsystem: Process 1 (edge_control_node)
 *   - tau_1 (actuator_ctrl_thread):   SCHED_FIFO Priority 28, D1 = 10.0 ms, WCET C1 = 1.5 ms
 *       * Main Submersible Water Pump Relay (A1): Hard RT emergency cutoff (< 10 ms)
 *         on soil over-saturation (S1 > 75%) or tank dry-run (S3 < 10%).
 *       * Zone Solenoid Drip Valves (A2): Modulates irrigation flow based on filtered
 *         moisture and heat-spike context; transitions to CLOSED on cutoff.
 *   - tau_2 (safety_watchdog_thread): SCHED_FIFO Priority 26, T2 = 20.0 ms, WCET C2 = 1.0 ms
 *       * System Liveness Watchdog (W1): Monitors periodic heartbeats from both
 *         sensor_sampler (tau_3) and actuator_ctrl (tau_1), forcing a fail-closed
 *         state (Pump A1 OFF, Valves A2 CLOSED) if any critical task stalls.
 *   - Synchronization & Timing Verification:
 *       * Condition variables (pthread_cond_timedwait / pthread_cond_wait semantics)
 *       * Priority Inheritance mutex (PTHREAD_PRIO_INHERIT in fixed mode)
 *       * High-resolution CLOCK_MONOTONIC WCET, blocking time, and response time logging
 */

#include "edge_control.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <float.h>
#include <sched.h>
#include <unistd.h>
#include <sys/neutrino.h>

/* =========================================================================
 * Shared Process 1 State & Synchronization Objects
 * ========================================================================= */
irrigation_state_t g_state;
pthread_mutex_t    g_state_mutex;
static sem_t       g_state_sem; /* Baseline binary semaphore (no ownership -> no Priority Inheritance) */
pthread_cond_t     g_anomaly_cond;
int                g_pulse_chid = -1;
int                g_pulse_coid = -1;
struct timespec    g_pulse_trigger_ts;
anomaly_reason_t   g_pulse_reason = ANOMALY_NONE;
double             g_pulse_moisture = 0.0;
double             g_pulse_tank = 0.0;
sem_t              g_med_trigger_sem;
volatile bool      g_running    = true;
bool               g_fixed_mode = false;

/* Private WCET & timing statistics for Member 2 tasks */
static wcet_stats_t g_act_stats;
static wcet_stats_t g_wd_stats;
static uint32_t     g_wd_fail_closed_events = 0;

/* =========================================================================
 * Timing & Formatting Helpers
 * ========================================================================= */
double timespec_diff_ms(const struct timespec *start, const struct timespec *end) {
    return (end->tv_sec - start->tv_sec) * 1000.0 +
           (end->tv_nsec - start->tv_nsec) / 1e6;
}

void pin_thread_cpu0(void) {
    ThreadCtl(_NTO_TCTL_RUNMASK, (void *)0x1);
}

/* Busy-wait helper using wall clock */
void burn_cpu_ms(double ms) {
    struct timespec start, now;
    clock_gettime(CLOCK_MONOTONIC, &start);
    while (1) {
        clock_gettime(CLOCK_MONOTONIC, &now);
        if (timespec_diff_ms(&start, &now) >= ms) {
            break;
        }
    }
}

/* Busy-wait helper using per-thread CPU time (does not advance while preempted) */
void burn_thread_cpu_ms(double ms) {
    struct timespec start, now;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &start);
    while (1) {
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now);
        if (timespec_diff_ms(&start, &now) >= ms) {
            break;
        }
    }
}

const char *anomaly_reason_str(anomaly_reason_t reason) {
    switch (reason) {
        case ANOMALY_OVER_SATURATION: return "OVER_SATURATION (S1 > 75%)";
        case ANOMALY_TANK_DRY_RUN:    return "TANK_DRY_RUN (S3 < 10%)";
        case ANOMALY_WATCHDOG_STALL:  return "WATCHDOG_STALL (W1 Fail-Closed)";
        case ANOMALY_NONE:
        default:                      return "NONE";
    }
}

static void init_wcet_stats(wcet_stats_t *stats) {
    memset(stats, 0, sizeof(*stats));
    stats->min_exec_ms = DBL_MAX;
}

static void record_wcet_sample(wcet_stats_t *stats,
                               double exec_ms,
                               double resp_ms,
                               double block_ms,
                               double deadline_ms) {
    stats->count++;
    stats->sum_exec_ms += exec_ms;
    if (exec_ms < stats->min_exec_ms) stats->min_exec_ms = exec_ms;
    if (exec_ms > stats->max_exec_ms) stats->max_exec_ms = exec_ms;
    if (resp_ms > stats->max_resp_ms) stats->max_resp_ms = resp_ms;
    if (block_ms > stats->max_block_ms) stats->max_block_ms = block_ms;
    if (resp_ms > deadline_ms) {
        stats->deadline_misses++;
    }
}

static void add_ms_to_timespec(struct timespec *ts, long ms) {
    ts->tv_sec  += ms / 1000;
    ts->tv_nsec += (ms % 1000) * 1000000L;
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec  += 1;
        ts->tv_nsec -= 1000000000L;
    }
}

/* =========================================================================
 * Synchronization Initialization (PTHREAD_PRIO_INHERIT vs PTHREAD_PRIO_NONE)
 * ========================================================================= */
int member2_init_sync(bool enable_prio_inherit) {
    g_fixed_mode = enable_prio_inherit;

    memset(&g_state, 0, sizeof(g_state));
    g_state.soil_moisture    = 40.0;
    g_state.temperature      = 28.5;
    g_state.humidity         = 65.0;
    g_state.tank_level       = 80.0;
    g_state.flow_rate_lpm    = 2.5;
    g_state.pump_active      = true;
    g_state.zone_valves_open = true;
    g_state.valve_duty_pct   = 50.0;
    g_state.safety_lockout   = false;
    g_state.anomaly_detected = false;
    g_state.anomaly_reason   = ANOMALY_NONE;

    init_wcet_stats(&g_act_stats);
    init_wcet_stats(&g_wd_stats);
    g_wd_fail_closed_events = 0;

    pthread_mutexattr_t mattr;
    if (pthread_mutexattr_init(&mattr) != 0) {
        return -1;
    }
    if (enable_prio_inherit) {
        pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_INHERIT);
    } else {
        pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_NONE);
    }
    int rc = pthread_mutex_init(&g_state_mutex, &mattr);
    pthread_mutexattr_destroy(&mattr);
    if (rc != 0) {
        return -1;
    }

    if (sem_init(&g_state_sem, 0, 1) != 0) {
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }
    if (sem_init(&g_med_trigger_sem, 0, 0) != 0) {
        sem_destroy(&g_state_sem);
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }

    pthread_condattr_t cattr;
    if (pthread_condattr_init(&cattr) != 0) {
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }
    pthread_condattr_setclock(&cattr, CLOCK_MONOTONIC);
    rc = pthread_cond_init(&g_anomaly_cond, &cattr);
    pthread_condattr_destroy(&cattr);
    if (rc != 0) {
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }

    g_pulse_chid = ChannelCreate(0);
    if (g_pulse_chid == -1) {
        pthread_cond_destroy(&g_anomaly_cond);
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }
    g_pulse_coid = ConnectAttach(0, 0, g_pulse_chid, _NTO_SIDE_CHANNEL, 0);
    if (g_pulse_coid == -1) {
        ChannelDestroy(g_pulse_chid);
        g_pulse_chid = -1;
        pthread_cond_destroy(&g_anomaly_cond);
        pthread_mutex_destroy(&g_state_mutex);
        return -1;
    }

    return 0;
}

void member2_destroy_sync(void) {
    if (g_pulse_coid != -1) {
        ConnectDetach(g_pulse_coid);
        g_pulse_coid = -1;
    }
    if (g_pulse_chid != -1) {
        ChannelDestroy(g_pulse_chid);
        g_pulse_chid = -1;
    }
    sem_destroy(&g_med_trigger_sem);
    sem_destroy(&g_state_sem);
    pthread_cond_destroy(&g_anomaly_cond);
    pthread_mutex_destroy(&g_state_mutex);
}

/* Baseline uses binary semaphore (no ownership -> Priority Inversion on QNX);
 * Fixed mode uses PTHREAD_PRIO_INHERIT mutex (kernel Priority Inheritance). */
void member2_lock_state(void) {
    if (g_fixed_mode) {
        pthread_mutex_lock(&g_state_mutex);
    } else {
        sem_wait(&g_state_sem);
    }
}

void member2_unlock_state(void) {
    if (g_fixed_mode) {
        pthread_mutex_unlock(&g_state_mutex);
    } else {
        sem_post(&g_state_sem);
    }
}

/* =========================================================================
 * Helper: Zone Solenoid Drip Valve (A2) Modulation (caller holds g_state_mutex)
 * ========================================================================= */
static void modulate_zone_valves_locked(void) {
    if (g_state.safety_lockout) {
        g_state.pump_active      = false;
        g_state.zone_valves_open = false;
        g_state.valve_duty_pct   = 0.0;
        return;
    }

    /* Suppress midday irrigation during extreme heat spikes (Proposal Sec 1.2) */
    if (g_state.temperature > TEMP_HEAT_SPIKE_THRESH) {
        g_state.pump_active      = false;
        g_state.zone_valves_open = false;
        g_state.valve_duty_pct   = 0.0;
        return;
    }

    /* Trigger irrigation below theta_low = 30% with proportional drip modulation */
    if (g_state.soil_moisture < MOISTURE_LOW_THRESH &&
        g_state.tank_level >= TANK_DRYRUN_THRESH) {
        double deficit = MOISTURE_LOW_THRESH - g_state.soil_moisture;
        double duty = 40.0 + deficit * 2.0;
        if (duty > 100.0) duty = 100.0;
        g_state.pump_active      = true;
        g_state.zone_valves_open = true;
        g_state.valve_duty_pct   = duty;
    } else if (g_state.soil_moisture >= 55.0) {
        g_state.pump_active      = false;
        g_state.zone_valves_open = false;
        g_state.valve_duty_pct   = 0.0;
    }
}

/* =========================================================================
 * Member 2 — Task tau_1: Hard Real-Time Actuator Control Thread
 *   Policy/Priority : SCHED_FIFO, Priority 28 (Highest in Process 1)
 *   Timing          : Sporadic T1 >= 10 ms, WCET C1 = 1.5 ms, Deadline D1 = 10 ms
 * ========================================================================= */
void *actuator_ctrl_thread(void *arg) {
    (void)arg;
    pin_thread_cpu0();
    struct sched_param sp = { .sched_priority = PRIO_ACTUATOR_CTRL };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) != 0) {
        perror("[Member2][tau_1] pthread_setschedparam failed");
    }

    int cycles = 0;
    struct _pulse pulse;
    while (g_running && cycles < ACTUATOR_TARGET_CYCLES) {
        /* Wait for asynchronous QNX Pulse (MsgSendPulse) from tau_3 (FR-2) */
        int rcv = MsgReceivePulse(g_pulse_chid, &pulse, sizeof(pulse), NULL);
        if (rcv == -1) {
            continue;
        }
        if (pulse.code == PULSE_CODE_SHUTDOWN || !g_running) {
            break;
        }
        if (pulse.code != PULSE_CODE_ANOMALY) {
            continue;
        }

        struct timespec trig_ts = g_pulse_trigger_ts;
        anomaly_reason_t reason = g_pulse_reason;
        double s1_moist         = g_pulse_moisture;
        double s3_tank          = g_pulse_tank;

        /* Acquire shared state lock — in Baseline mode (sem_t), if tau_5 (prio 16) holds
         * the lock and medium_interference (prio 20) preempts tau_5, tau_1 experiences
         * Unbounded Priority Inversion. In Fixed mode (PTHREAD_PRIO_INHERIT), QNX boosts tau_5. */
        member2_lock_state();

        struct timespec exec_start_ts;
        clock_gettime(CLOCK_MONOTONIC, &exec_start_ts);

        /* Execute deterministic emergency cutoff on A1 (Pump) and A2 (Zone Valves) */
        burn_cpu_ms(1.2); /* Simulated hardware relay + solenoid valve cutoff (< C1 = 1.5 ms) */
        g_state.pump_active      = false;
        g_state.zone_valves_open = false;
        g_state.valve_duty_pct   = 0.0;
        g_state.anomaly_detected = false;
        g_state.anomaly_reason   = ANOMALY_NONE;
        g_state.actuator_heartbeat++;

        struct timespec done_ts;
        clock_gettime(CLOCK_MONOTONIC, &done_ts);

        member2_unlock_state();

        double block_ms = timespec_diff_ms(&trig_ts, &exec_start_ts);
        if (block_ms < 0.0) block_ms = 0.0;
        double exec_ms  = timespec_diff_ms(&exec_start_ts, &done_ts);
        double resp_ms  = timespec_diff_ms(&trig_ts, &done_ts);

        record_wcet_sample(&g_act_stats, exec_ms, resp_ms, block_ms, DEADLINE_ACTUATOR_MS);
        cycles++;

        if (resp_ms > DEADLINE_ACTUATOR_MS) {
            printf("[DEADLINE MISS!] tau_1 Cutoff (%s) | S1=%.1f%% S3=%.1f%% | "
                   "R1=%.2f ms (D1=%.1f ms) [Block=%.2f ms, Exec=%.2f ms] | A1=OFF A2=CLOSED | Cycle %d\n",
                   anomaly_reason_str(reason), s1_moist, s3_tank,
                   resp_ms, DEADLINE_ACTUATOR_MS, block_ms, exec_ms, cycles);
        } else {
            printf("[OK] tau_1 Cutoff (%s) | S1=%.1f%% S3=%.1f%% | "
                   "R1=%.2f ms (D1=%.1f ms) [Block=%.2f ms, Exec=%.2f ms] | A1=OFF A2=CLOSED | Cycle %d\n",
                   anomaly_reason_str(reason), s1_moist, s3_tank,
                   resp_ms, DEADLINE_ACTUATOR_MS, block_ms, exec_ms, cycles);
        }
        fflush(stdout);
    }

    g_running = false;
    return NULL;
}

/* =========================================================================
 * Member 2 — Task tau_2: System Liveness Watchdog Thread (W1)
 *   Policy/Priority : SCHED_FIFO, Priority 26
 *   Timing          : Periodic T2 = 20.0 ms, WCET C2 = 1.0 ms, Deadline D2 = 20.0 ms
 *   Safety Action   : Monitors heartbeats from sensor_sampler (tau_3) and
 *                     actuator_ctrl (tau_1); forces fail-closed (Pump A1 OFF,
 *                     Valves A2 CLOSED, safety_lockout = true) upon stall.
 * ========================================================================= */
void *safety_watchdog_thread(void *arg) {
    (void)arg;
    pin_thread_cpu0();
    struct sched_param sp = { .sched_priority = PRIO_SAFETY_WATCHDOG };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) != 0) {
        perror("[Member2][tau_2] pthread_setschedparam failed");
    }

    uint32_t last_sensor_hb   = 0;
    uint32_t last_actuator_hb = 0;
    uint32_t sensor_stalls    = 0;
    uint32_t actuator_stalls  = 0;

    struct timespec next_release;
    clock_gettime(CLOCK_MONOTONIC, &next_release);
    /* Stagger watchdog phase by 10 ms (half period) so tau_2 (20 ms) and tau_3 (20 ms)
     * do not collide on the exact same millisecond boundary. */
    add_ms_to_timespec(&next_release, 10);

    while (g_running) {
        add_ms_to_timespec(&next_release, (long)PERIOD_WATCHDOG_MS);
        clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &next_release, NULL);

        if (!g_running) break;

        struct timespec wd_start, wd_lock_ts, wd_end;
        clock_gettime(CLOCK_MONOTONIC, &wd_start);

        member2_lock_state();
        clock_gettime(CLOCK_MONOTONIC, &wd_lock_ts);

        uint32_t cur_sensor_hb   = g_state.sensor_heartbeat;
        uint32_t cur_actuator_hb = g_state.actuator_heartbeat;

        /* Check tau_3 (sensor_sampler) liveness */
        if (cur_sensor_hb > 0 && cur_sensor_hb == last_sensor_hb) {
            sensor_stalls++;
        } else {
            sensor_stalls = 0;
        }
        last_sensor_hb = cur_sensor_hb;

        /* Check tau_1 (actuator_ctrl) liveness */
        if (cur_actuator_hb > 0 && cur_actuator_hb == last_actuator_hb) {
            actuator_stalls++;
        } else {
            actuator_stalls = 0;
        }
        last_actuator_hb = cur_actuator_hb;

        bool trigger_fail_closed = false;
        const char *stalled_task = NULL;

        if (sensor_stalls >= WATCHDOG_STALL_LIMIT) {
            trigger_fail_closed = true;
            stalled_task = "tau_3 (sensor_sampler)";
        } else if (actuator_stalls >= (WATCHDOG_STALL_LIMIT * 3)) {
            /* tau_1 wakes on 80 ms anomaly pulses (4x T2), so allow 9x T2 (180 ms) */
            trigger_fail_closed = true;
            stalled_task = "tau_1 (actuator_ctrl)";
        }

        if (trigger_fail_closed) {
            /* Enforce fail-closed safety state (Proposal Section 1.2) */
            g_state.pump_active      = false;
            g_state.zone_valves_open = false;
            g_state.valve_duty_pct   = 0.0;
            g_state.safety_lockout   = true;
            g_state.anomaly_reason   = ANOMALY_WATCHDOG_STALL;
            g_wd_fail_closed_events++;
        } else if (!g_state.anomaly_detected) {
            modulate_zone_valves_locked();
        }

        clock_gettime(CLOCK_MONOTONIC, &wd_end);
        member2_unlock_state();

        double block_ms = timespec_diff_ms(&wd_start, &wd_lock_ts);
        double exec_ms  = timespec_diff_ms(&wd_lock_ts, &wd_end);
        double resp_ms  = timespec_diff_ms(&wd_start, &wd_end);
        record_wcet_sample(&g_wd_stats, exec_ms, resp_ms, block_ms, PERIOD_WATCHDOG_MS);

        if (trigger_fail_closed) {
            printf("[WATCHDOG FAIL-CLOSED] %s stalled! Forced Pump A1=OFF, Valves A2=CLOSED "
                   "(sensor_hb=%u, act_hb=%u, wd_resp=%.2f ms)\n",
                   stalled_task, cur_sensor_hb, cur_actuator_hb, resp_ms);
            fflush(stdout);
        }
    }

    return NULL;
}

/* =========================================================================
 * Member 2 — WCET & Deadline Adherence Verification Summary
 * ========================================================================= */
void member2_print_wcet_report(void) {
    double act_avg = (g_act_stats.count > 0) ? (g_act_stats.sum_exec_ms / g_act_stats.count) : 0.0;
    double act_min = (g_act_stats.count > 0) ? g_act_stats.min_exec_ms : 0.0;
    double act_adherence = (g_act_stats.count > 0)
        ? (100.0 * (double)(g_act_stats.count - g_act_stats.deadline_misses) / (double)g_act_stats.count)
        : 0.0;

    double wd_avg = (g_wd_stats.count > 0) ? (g_wd_stats.sum_exec_ms / g_wd_stats.count) : 0.0;
    double wd_min = (g_wd_stats.count > 0) ? g_wd_stats.min_exec_ms : 0.0;
    double wd_adherence = (g_wd_stats.count > 0)
        ? (100.0 * (double)(g_wd_stats.count - g_wd_stats.deadline_misses) / (double)g_wd_stats.count)
        : 0.0;

    printf("\n=====================================================================\n");
    printf(" Member 2 (Actuator & Watchdog) WCET & Timing Verification Summary\n");
    printf(" Mode: %s\n", g_fixed_mode ? "QNX FIXED (PTHREAD_PRIO_INHERIT Mutex)" : "BASELINE (Binary Semaphore - No Priority Inheritance)");
    printf("=====================================================================\n");
    printf(" [tau_1 actuator_ctrl | SCHED_FIFO Prio=%d | D1=%.1f ms | Budget C1=%.1f ms]\n",
           PRIO_ACTUATOR_CTRL, DEADLINE_ACTUATOR_MS, WCET_BUDGET_ACTUATOR_MS);
    printf("   Cutoff Cycles       : %u\n", g_act_stats.count);
    printf("   Exec Time (C1)      : min=%.3f ms | avg=%.3f ms | WCET(max)=%.3f ms\n",
           act_min, act_avg, g_act_stats.max_exec_ms);
    printf("   Max Mutex Block (B1): %.3f ms\n", g_act_stats.max_block_ms);
    printf("   Max Response (R1)   : %.3f ms (Deadline D1=%.1f ms)\n",
           g_act_stats.max_resp_ms, DEADLINE_ACTUATOR_MS);
    printf("   Deadline Misses     : %u / %u (Adherence: %.1f%%)\n",
           g_act_stats.deadline_misses, g_act_stats.count, act_adherence);
    printf("---------------------------------------------------------------------\n");
    printf(" [tau_2 safety_watchdog | SCHED_FIFO Prio=%d | D2=%.1f ms | Budget C2=%.1f ms]\n",
           PRIO_SAFETY_WATCHDOG, PERIOD_WATCHDOG_MS, WCET_BUDGET_WATCHDOG_MS);
    printf("   Liveness Checks     : %u\n", g_wd_stats.count);
    printf("   Exec Time (C2)      : min=%.3f ms | avg=%.3f ms | WCET(max)=%.3f ms\n",
           wd_min, wd_avg, g_wd_stats.max_exec_ms);
    printf("   Max Mutex Block (B2): %.3f ms\n", g_wd_stats.max_block_ms);
    printf("   Max Response (R2)   : %.3f ms (Deadline D2=%.1f ms)\n",
           g_wd_stats.max_resp_ms, PERIOD_WATCHDOG_MS);
    printf("   Deadline Misses     : %u / %u (Adherence: %.1f%%)\n",
           g_wd_stats.deadline_misses, g_wd_stats.count, wd_adherence);
    printf("   Fail-Closed Actions : %u\n", g_wd_fail_closed_events);
    printf("=====================================================================\n\n");
    fflush(stdout);
}
