/*
 * member1.c (edge_control_node.c)
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 *
 * Member 1: Edge Sensor & Context-Awareness Lead (Clarence Liong Ren Jing, A24CS0062)
 * Subsystem: Process 1 (edge_control_node / SmartIrrigation_SIL_1)
 *   - tau_3 (sensor_sampler_thread):    SCHED_FIFO Priority 24, T3 = 20 ms, C3 = 3.0 ms, D3 = 20 ms
 *       * Periodic POSIX timer (timer_create + CLOCK_MONOTONIC + QNX Pulse delivery)
 *       * Multi-modal sensor simulation: S1 (Soil Moisture), S2 (Temp/Humidity), S3 (Tank/Flow)
 *       * Simulated electromagnetic interference (EMI) noise bursts & corroborated anomaly faults
 *       * Mutex-protected circular ring buffer producer (g_sensor_ring)
 *       * Asynchronous QNX Pulse (MsgSendPulse) to tau_1 (actuator_ctrl) on critical anomalies (FR-2)
 *       * Authenticated synchronous IPC telemetry (MsgSend) to Member 3 (ipc_security_broker)
 *   - tau_5 (context_filter_ml_thread): SCHED_FIFO Priority 16, periodic POSIX CLOCK_MONOTONIC timer
 *       * Mutex-protected circular ring buffer consumer
 *       * Moving-average filter rejecting simulated EMI noise bursts (Proposal Section 1.2)
 *       * Evapotranspiration-adjusted regression crop demand prediction (Morchid et al., 2025)
 *   - main(): Process 1 entry point integrating Member 1 & Member 2 (member2_actuator.c)
 */

#include "edge_control.h"
#include "shared_ipc.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>
#include <float.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <signal.h>
#include <pthread.h>
#include <sched.h>
#include <sys/siginfo.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <sys/netmgr.h>

/* =========================================================================
 * Member 1 Private State: Circular Ring Buffer, Timer Handles & Metrics
 * ========================================================================= */
static long               g_num_med_workers = 1;
static struct timespec    g_start_ts;
static sensor_ring_buf_t  g_sensor_ring;

static volatile int       g_sens_timer_coid = -1;
static volatile int       g_ctx_timer_coid  = -1;

static inline double abs_d(double v) {
    return (v < 0.0) ? -v : v;
}

typedef struct {
    uint32_t ticks;
    double   min_period_ms;
    double   max_period_ms;
    double   sum_period_ms;
    uint32_t filter_cycles;
    uint32_t pulses_sent;
    uint32_t ipc_sent;
    uint32_t ipc_ack_ok;
} member1_stats_t;

static member1_stats_t g_m1_stats;

/* =========================================================================
 * Time & Periodic POSIX Monotonic Timer Helpers (timer_create + CLOCK_MONOTONIC)
 * ========================================================================= */
static struct timespec ts_add_ms(struct timespec base, long ms) {
    base.tv_sec  += ms / 1000;
    base.tv_nsec += (ms % 1000) * 1000000L;
    if (base.tv_nsec >= 1000000000L) {
        base.tv_sec  += 1;
        base.tv_nsec -= 1000000000L;
    }
    return base;
}

static int create_periodic_monotonic_timer(int prio,
                                           struct timespec first_abs,
                                           long interval_ms,
                                           int *out_chid,
                                           int *out_coid,
                                           timer_t *out_tid) {
    int chid = ChannelCreate(0);
    if (chid == -1) {
        perror("[Member1] ChannelCreate failed for POSIX timer");
        return -1;
    }

    int coid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    if (coid == -1) {
        perror("[Member1] ConnectAttach failed for POSIX timer");
        ChannelDestroy(chid);
        return -1;
    }

    struct sigevent sev;
    SIGEV_PULSE_INIT(&sev, coid, prio, PULSE_CODE_TIMER_TICK, 0);

    timer_t tid;
    if (timer_create(CLOCK_MONOTONIC, &sev, &tid) == -1) {
        perror("[Member1] timer_create(CLOCK_MONOTONIC) failed");
        ConnectDetach(coid);
        ChannelDestroy(chid);
        return -1;
    }

    struct itimerspec its;
    its.it_value            = first_abs;
    its.it_interval.tv_sec  = interval_ms / 1000;
    its.it_interval.tv_nsec = (interval_ms % 1000) * 1000000L;

    if (timer_settime(tid, TIMER_ABSTIME, &its, NULL) == -1) {
        perror("[Member1] timer_settime failed");
        timer_delete(tid);
        ConnectDetach(coid);
        ChannelDestroy(chid);
        return -1;
    }

    *out_chid = chid;
    *out_coid = coid;
    *out_tid  = tid;
    return 0;
}

static void destroy_periodic_monotonic_timer(int chid, int coid, timer_t tid) {
    timer_delete(tid);
    if (coid != -1) {
        ConnectDetach(coid);
    }
    if (chid != -1) {
        ChannelDestroy(chid);
    }
}

/* =========================================================================
 * Mutex-Protected Circular Ring Buffer & Moving-Average Noise Filter
 * (Caller must hold g_state_mutex via member2_lock_state())
 * ========================================================================= */
static void ring_buf_init(void) {
    memset(&g_sensor_ring, 0, sizeof(g_sensor_ring));
}

static void ring_buf_push_locked(const sensor_sample_t *sample) {
    g_sensor_ring.entries[g_sensor_ring.head] = *sample;
    g_sensor_ring.head = (g_sensor_ring.head + 1) % RING_BUF_CAPACITY;
    g_sensor_ring.total_produced++;
    if (g_sensor_ring.count < RING_BUF_CAPACITY) {
        g_sensor_ring.count++;
    } else {
        g_sensor_ring.total_overwrites++;
    }
}

/* Computes moving average over the most recent FILTER_WINDOW_SIZE entries in
 * the circular ring buffer, rejecting samples flagged as EMI noise bursts. */
static bool ring_buf_moving_avg_locked(double *avg_moist,
                                       double *avg_temp,
                                       double *avg_hum,
                                       double *avg_tank,
                                       double *avg_flow,
                                       bool reject_emi_flagged) {
    if (g_sensor_ring.count == 0) {
        return false;
    }

    size_t window = g_sensor_ring.count;
    if (window > FILTER_WINDOW_SIZE) {
        window = FILTER_WINDOW_SIZE;
    }

    double sum_m = 0.0, sum_t = 0.0, sum_h = 0.0, sum_tk = 0.0, sum_fl = 0.0;
    size_t used = 0;

    for (size_t i = 0; i < window; i++) {
        size_t idx = (g_sensor_ring.head + RING_BUF_CAPACITY - 1 - i) % RING_BUF_CAPACITY;
        const sensor_sample_t *e = &g_sensor_ring.entries[idx];
        if (reject_emi_flagged && (e->emi_noise_flagged || e->anomaly_flagged)) {
            continue;
        }
        sum_m  += e->soil_moisture;
        sum_t  += e->temperature;
        sum_h  += e->humidity;
        sum_tk += e->tank_level;
        sum_fl += e->flow_rate_lpm;
        used++;
    }

    /* Fallback if every entry in the current window was flagged */
    if (used == 0) {
        for (size_t i = 0; i < window; i++) {
            size_t idx = (g_sensor_ring.head + RING_BUF_CAPACITY - 1 - i) % RING_BUF_CAPACITY;
            const sensor_sample_t *e = &g_sensor_ring.entries[idx];
            sum_m  += e->soil_moisture;
            sum_t  += e->temperature;
            sum_h  += e->humidity;
            sum_tk += e->tank_level;
            sum_fl += e->flow_rate_lpm;
            used++;
        }
    }

    *avg_moist = sum_m  / (double)used;
    *avg_temp  = sum_t  / (double)used;
    *avg_hum   = sum_h  / (double)used;
    *avg_tank  = sum_tk / (double)used;
    *avg_flow  = sum_fl / (double)used;
    return true;
}

/* =========================================================================
 * Medium-Priority Interference Thread (Prio 20)
 * Runs in BOTH Baseline and Fixed modes so Fixed mode genuinely proves
 * QNX PTHREAD_PRIO_INHERIT boosts tau_5 (Prio 16 -> 28) above Prio 20.
 * ========================================================================= */
static void *medium_interference_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = PRIO_MED_INTERFERENCE };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    while (g_running) {
        if (sem_wait(&g_med_trigger_sem) != 0) {
            continue;
        }
        if (!g_running) break;
        /* Occupies CPU at Prio 20 while low-priority tau_5 (Prio 16) holds the state lock.
         * In Baseline (sem_t), tau_5 stays at Prio 16 and blocks tau_1 > 10 ms.
         * In Fixed (PTHREAD_PRIO_INHERIT), QNX boosts tau_5 to Prio 28 so it preempts this thread. */
        burn_thread_cpu_ms(14.0);
    }
    return NULL;
}

/* =========================================================================
 * Member 1 — Task tau_3: Periodic Edge Sensor Sampler & Ring Buffer Producer
 *   Policy/Priority : SCHED_FIFO, Priority 24
 *   Timing          : Periodic T3 = 20 ms via timer_create(CLOCK_MONOTONIC)
 * ========================================================================= */
static void *sensor_sampler_thread(void *arg) {
    (void)arg;
    pin_thread_cpu0();
    struct sched_param sp = { .sched_priority = PRIO_SENSOR_SAMPLER };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) != 0) {
        perror("[Member1][tau_3] pthread_setschedparam failed");
    }

    int timer_chid = -1;
    int timer_coid = -1;
    timer_t timer_id;
    struct timespec first_tick = ts_add_ms(g_start_ts, (long)PERIOD_SENSOR_SAMPLER_MS);
    if (create_periodic_monotonic_timer(PRIO_SENSOR_SAMPLER,
                                        first_tick,
                                        (long)PERIOD_SENSOR_SAMPLER_MS,
                                        &timer_chid,
                                        &timer_coid,
                                        &timer_id) != 0) {
        fprintf(stderr, "[Member1][tau_3] Failed to create CLOCK_MONOTONIC timer\n");
        return NULL;
    }
    g_sens_timer_coid = timer_coid;

    int broker_coid = name_open(BROKER_ATTACH_NAME, 0);
    uint32_t seq = 0;
    struct timespec prev_tick_ts = {0, 0};
    bool has_prev_tick = false;
    struct _pulse pulse;

    while (g_running) {
        if (MsgReceivePulse(timer_chid, &pulse, sizeof(pulse), NULL) == -1) {
            continue;
        }
        if (pulse.code == PULSE_CODE_SHUTDOWN || !g_running) {
            break;
        }
        if (pulse.code != PULSE_CODE_TIMER_TICK) {
            continue;
        }

        struct timespec now_ts;
        clock_gettime(CLOCK_MONOTONIC, &now_ts);
        if (has_prev_tick) {
            double dt_ms = timespec_diff_ms(&prev_tick_ts, &now_ts);
            g_m1_stats.ticks++;
            g_m1_stats.sum_period_ms += dt_ms;
            if (dt_ms < g_m1_stats.min_period_ms) g_m1_stats.min_period_ms = dt_ms;
            if (dt_ms > g_m1_stats.max_period_ms) g_m1_stats.max_period_ms = dt_ms;
        }
        prev_tick_ts = now_ts;
        has_prev_tick = true;

        seq++;

        /* Simulate multi-modal IoT sensors:
         *   S1: Capacitive Soil Moisture (0-100%)
         *   S2: DHT22 Ambient Temperature (deg C) & Relative Humidity (%)
         *   S3: Reservoir Water Level (0-100%) & Pipe Flow Rate (L/min) */
        double raw_moisture = 42.0 - (seq % 10) * 1.5;
        double raw_temp     = 28.5 + (seq % 5) * 0.3;
        double raw_humidity = 65.0 - (seq % 4) * 1.2;
        double raw_tank     = 75.0 - (seq % 6) * 2.0;
        double raw_flow     = 2.4;
        anomaly_reason_t reason = ANOMALY_NONE;
        bool emi_injected = false;

        /* Alternate corroborated critical anomalies every 4th sample (80 ms, FR-2):
         *   - S3 < 10% with pipe flow drop -> Critical dry-run alarm
         *   - S1 > 75% with flood flow surge -> Over-saturation shutoff
         * On intermediate ticks (seq % 8 == 2 or 6), inject transient single-sample
         * electromagnetic noise bursts (uncorroborated spikes) to verify ring-buffer
         * moving-average noise rejection (Proposal Section 1.2). */
        if (seq % 8 == 4) {
            raw_tank = 7.5;  /* Critical dry-run: S3 < 10% */
            raw_flow = 0.1;  /* Corroborating pipe flow loss */
            reason = ANOMALY_TANK_DRY_RUN;
        } else if (seq % 8 == 0) {
            raw_moisture = 82.4; /* Over-saturation: S1 > 75% */
            raw_flow     = 4.8;  /* Corroborating flood flow surge */
            reason = ANOMALY_OVER_SATURATION;
        } else if (seq % 8 == 2) {
            /* Simulated EMI burst on capacitive soil moisture sensor S1 */
            raw_moisture += 38.0; /* Spikes > 75% transiently while flow remains normal */
            emi_injected = true;
        } else if (seq % 8 == 6) {
            /* Simulated EMI burst on DHT22 temperature sensor S2 */
            raw_temp += 16.0; /* Spikes > 38 C transiently */
            emi_injected = true;
        }

        /* Fire emergency QNX Pulse BEFORE locking g_state_mutex so tau_1 (Prio 28)
         * wakes immediately and contends for g_state_mutex if tau_5 (Prio 16) holds it. */
        if (reason != ANOMALY_NONE && g_pulse_coid != -1) {
            g_pulse_trigger_ts = now_ts;
            g_pulse_reason     = reason;
            g_pulse_moisture   = raw_moisture;
            g_pulse_tank       = raw_tank;
            MsgSendPulse(g_pulse_coid, PRIO_ACTUATOR_CTRL, PULSE_CODE_ANOMALY, (int)seq);
            g_m1_stats.pulses_sent++;
        }

        /* Lock shared state & circular ring buffer (mutex-protected producer) */
        member2_lock_state();

        double prev_m = raw_moisture, prev_t = raw_temp, prev_h = raw_humidity;
        double prev_tk = raw_tank, prev_fl = raw_flow;
        bool has_history = ring_buf_moving_avg_locked(&prev_m, &prev_t, &prev_h,
                                                      &prev_tk, &prev_fl, true);

        sensor_sample_t sample;
        sample.soil_moisture     = raw_moisture;
        sample.temperature       = raw_temp;
        sample.humidity          = raw_humidity;
        sample.tank_level        = raw_tank;
        sample.flow_rate_lpm     = raw_flow;
        sample.seq               = seq;
        sample.emi_noise_flagged = false;
        sample.anomaly_flagged   = (reason != ANOMALY_NONE);

        if (emi_injected) {
            g_sensor_ring.emi_bursts_injected++;
        }

        /* Reject isolated single-sample EMI bursts against ring-buffer moving baseline
         * when not corroborated by physical flow anomaly */
        if (has_history && reason == ANOMALY_NONE) {
            if (abs_d(raw_moisture - prev_m) > EMI_SPIKE_DELTA_MOIST ||
                abs_d(raw_temp - prev_t) > EMI_SPIKE_DELTA_TEMP) {
                sample.emi_noise_flagged = true;
                g_sensor_ring.emi_bursts_rejected++;
            }
        }

        ring_buf_push_locked(&sample);

        double filt_m = raw_moisture, filt_t = raw_temp, filt_h = raw_humidity;
        double filt_tk = raw_tank, filt_fl = raw_flow;
        ring_buf_moving_avg_locked(&filt_m, &filt_t, &filt_h, &filt_tk, &filt_fl, true);

        if (reason != ANOMALY_NONE) {
            /* Preserve physical emergency value for immediate actuator/broker visibility */
            g_state.soil_moisture    = raw_moisture;
            g_state.temperature      = filt_t;
            g_state.humidity         = filt_h;
            g_state.tank_level       = raw_tank;
            g_state.flow_rate_lpm    = raw_flow;
            g_state.anomaly_detected = true;
            g_state.anomaly_reason   = reason;
            g_state.trigger_ts       = now_ts;
        } else {
            g_state.soil_moisture    = filt_m;
            g_state.temperature      = filt_t;
            g_state.humidity         = filt_h;
            g_state.tank_level       = filt_tk;
            g_state.flow_rate_lpm    = filt_fl;
        }
        g_state.sample_seq = seq;
        g_state.sensor_heartbeat++;

        double cur_m  = g_state.soil_moisture;
        double cur_t  = g_state.temperature;
        double cur_tk = g_state.tank_level;
        double cur_fl = g_state.flow_rate_lpm;
        bool   was_emi_rejected = sample.emi_noise_flagged;
        member2_unlock_state();

        if (was_emi_rejected) {
            printf("[Member1][Filter] EMI burst rejected (seq=%u) | "
                   "Raw(S1=%.1f%%, S2=%.1fC) -> Filtered(S1=%.1f%%, S2=%.1fC) [No false cutoff]\n",
                   seq, raw_moisture, raw_temp, cur_m, cur_t);
            fflush(stdout);
        }

        /* Forward authenticated telemetry to Member 3 IPC Security Broker (shared_ipc.h) */
        if (broker_coid == -1 && (seq % 25 == 1)) {
            broker_coid = name_open(BROKER_ATTACH_NAME, 0);
        }
        if (broker_coid != -1) {
            broker_msg_t msg;
            broker_reply_t reply;
            memset(&msg, 0, sizeof(msg));
            memset(&reply, 0, sizeof(reply));

            msg.type      = MSG_TYPE_TELEMETRY;
            msg.subtype   = 0;
            msg.sender_id = 1; /* Process 1: sensor_node */
            strncpy(msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
            msg.auth_token[TOKEN_LEN - 1] = '\0';

            if (reason == ANOMALY_TANK_DRY_RUN) {
                msg.payload.sensor_id       = 3; /* S3: Reservoir Tank & Flow */
                msg.payload.primary_value   = (float)cur_tk;
                msg.payload.secondary_value = (float)cur_fl;
                msg.payload.anomaly_flag    = 2U;
            } else {
                msg.payload.sensor_id       = 1; /* S1/S2: Moisture & Temperature */
                msg.payload.primary_value   = (float)cur_m;
                msg.payload.secondary_value = (float)cur_t;
                msg.payload.anomaly_flag    = (reason != ANOMALY_NONE) ? 1U : 0U;
            }
            msg.payload.timestamp_ns = (uint64_t)now_ts.tv_sec * 1000000000ULL +
                                       (uint64_t)now_ts.tv_nsec;
            msg.checksum = compute_telemetry_checksum(msg.sender_id, &msg.payload);

            g_m1_stats.ipc_sent++;
            if (MsgSend(broker_coid, &msg, sizeof(msg), &reply, sizeof(reply)) != -1 &&
                reply.status_code == STATUS_ACK_OK) {
                g_m1_stats.ipc_ack_ok++;
            }

            if (reason != ANOMALY_NONE) {
                MsgSendPulse(broker_coid, PRIO_SENSOR_SAMPLER, PULSE_SENSOR_ANOMALY, (int)seq);
            }
        }
    }

    if (broker_coid != -1) {
        name_close(broker_coid);
    }
    g_sens_timer_coid = -1;
    destroy_periodic_monotonic_timer(timer_chid, timer_coid, timer_id);
    return NULL;
}

/* =========================================================================
 * Member 1 — Task tau_5: Low-Priority Context-Aware Filter & Regression Thread
 *   Policy/Priority : SCHED_FIFO, Priority 16
 *   Timing          : Periodic POSIX CLOCK_MONOTONIC timer aligned 2 ms before
 *                     tau_3's 80 ms anomaly cycles to reliably exercise
 *                     Priority Inversion (Baseline) vs PTHREAD_PRIO_INHERIT (Fixed).
 * ========================================================================= */
static void *context_filter_ml_thread(void *arg) {
    (void)arg;
    pin_thread_cpu0();
    struct sched_param sp = { .sched_priority = PRIO_CONTEXT_FILTER };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) != 0) {
        perror("[Member1][tau_5] pthread_setschedparam failed");
    }

    int timer_chid = -1;
    int timer_coid = -1;
    timer_t timer_id;
    /* Start at +38 ms with 40 ms period (wakes at 38, 78, 118, 158 ms -> 2 ms before
     * tau_3's anomaly pulses at 80, 160, 240 ms) so lock contention is deterministic. */
    struct timespec first_tick = ts_add_ms(g_start_ts, 38L);
    if (create_periodic_monotonic_timer(PRIO_CONTEXT_FILTER,
                                        first_tick,
                                        (long)PERIOD_CONTEXT_FILTER_MS,
                                        &timer_chid,
                                        &timer_coid,
                                        &timer_id) != 0) {
        fprintf(stderr, "[Member1][tau_5] Failed to create CLOCK_MONOTONIC timer\n");
        return NULL;
    }
    g_ctx_timer_coid = timer_coid;

    struct _pulse pulse;
    while (g_running) {
        if (MsgReceivePulse(timer_chid, &pulse, sizeof(pulse), NULL) == -1) {
            continue;
        }
        if (pulse.code == PULSE_CODE_SHUTDOWN || !g_running) {
            break;
        }
        if (pulse.code != PULSE_CODE_TIMER_TICK) {
            continue;
        }

        member2_lock_state();

        /* Wake all medium-priority interference threads right as tau_5 enters its critical section */
        for (long i = 0; i < g_num_med_workers; i++) {
            sem_post(&g_med_trigger_sem);
        }

        /* Compute moving-average filtered sensor context from the circular ring buffer
         * and evaluate evapotranspiration-aware linear regression crop water demand
         * (adapted from Morchid et al., IEEE Access 2025). */
        double avg_m = g_state.soil_moisture;
        double avg_t = g_state.temperature;
        double avg_h = g_state.humidity;
        double avg_tk = g_state.tank_level;
        double avg_fl = g_state.flow_rate_lpm;

        if (ring_buf_moving_avg_locked(&avg_m, &avg_t, &avg_h, &avg_tk, &avg_fl, true)) {
            double demand = 0.65 * (60.0 - avg_m)
                          + 0.80 * (avg_t - 25.0)
                          - 0.15 * (avg_h - 50.0);
            if (demand < 0.0)   demand = 0.0;
            if (demand > 100.0) demand = 100.0;
            g_state.predicted_demand_pct = demand;
        }

        /* Simulate embedded regression inference CPU workload while holding lock */
        burn_thread_cpu_ms(3.5);

        if (!g_state.safety_lockout && !g_state.anomaly_detected) {
            if (avg_t > TEMP_HEAT_SPIKE_THRESH) {
                /* Suppress irrigation during genuine midday heat spikes (Proposal Sec 1.2) */
                g_state.pump_active      = false;
                g_state.zone_valves_open = false;
                g_state.valve_duty_pct   = 0.0;
            } else {
                bool need_water = (avg_m < MOISTURE_LOW_THRESH) && (avg_tk >= TANK_DRYRUN_THRESH);
                g_state.pump_active      = need_water;
                g_state.zone_valves_open = need_water;
                g_state.valve_duty_pct   = need_water ? g_state.predicted_demand_pct : 0.0;
            }
        }
        g_m1_stats.filter_cycles++;

        member2_unlock_state();
    }

    g_ctx_timer_coid = -1;
    destroy_periodic_monotonic_timer(timer_chid, timer_coid, timer_id);
    return NULL;
}

/* =========================================================================
 * Member 1 — Ring Buffer, POSIX Timer & Noise Filter Summary Report
 * ========================================================================= */
static void member1_print_summary(void) {
    double avg_period = (g_m1_stats.ticks > 0)
        ? (g_m1_stats.sum_period_ms / (double)g_m1_stats.ticks) : 0.0;
    double min_period = (g_m1_stats.ticks > 0) ? g_m1_stats.min_period_ms : 0.0;
    double emi_reject_pct = (g_sensor_ring.emi_bursts_injected > 0)
        ? (100.0 * (double)g_sensor_ring.emi_bursts_rejected /
           (double)g_sensor_ring.emi_bursts_injected)
        : 100.0;

    printf("=====================================================================\n");
    printf(" Member 1 (Edge Sensor & Context Filter) Verification Summary\n");
    printf("=====================================================================\n");
    printf(" [tau_3 sensor_sampler | SCHED_FIFO Prio=%d | POSIX timer_create CLOCK_MONOTONIC]\n",
           PRIO_SENSOR_SAMPLER);
    printf("   Measured Period (T3): target=%.1f ms | min=%.3f ms | avg=%.3f ms | max=%.3f ms (%u ticks)\n",
           PERIOD_SENSOR_SAMPLER_MS, min_period, avg_period, g_m1_stats.max_period_ms, g_m1_stats.ticks);
    printf("   Circular Ring Buffer: capacity=%d | produced=%u | overwrites=%u\n",
           RING_BUF_CAPACITY, g_sensor_ring.total_produced, g_sensor_ring.total_overwrites);
    printf("   EMI Noise Rejection : %u / %u bursts rejected (%.1f%%, window=%d)\n",
           g_sensor_ring.emi_bursts_rejected, g_sensor_ring.emi_bursts_injected,
           emi_reject_pct, FILTER_WINDOW_SIZE);
    printf("   Emergency Pulses    : %u sent to tau_1 (MsgSendPulse)\n", g_m1_stats.pulses_sent);
    printf("   Broker IPC Telemetry: %u / %u acknowledged by Member 3\n",
           g_m1_stats.ipc_ack_ok, g_m1_stats.ipc_sent);
    printf(" [tau_5 context_filter_ml | SCHED_FIFO Prio=%d | Moving-Avg + Regression]\n",
           PRIO_CONTEXT_FILTER);
    printf("   Filter/ML Cycles    : %u | Last Predicted Crop Demand: %.1f%%\n",
           g_m1_stats.filter_cycles, g_state.predicted_demand_pct);
    printf("=====================================================================\n\n");
    fflush(stdout);
}

int main(int argc, char *argv[]) {
    /* Pin Process 1 to CPU 0 so single-core Priority Inversion is reproducible
     * even on multi-core QEMU targets (-smp 2+). */
    ThreadCtl(_NTO_TCTL_RUNMASK, (void *)0x1);

    bool fixed_mode = (argc > 1 && strcmp(argv[1], "fixed") == 0);

    printf("=== Smart Irrigation Edge Control Node [%s MODE] ===\n",
           fixed_mode ? "QNX FIXED (PRIO_INHERIT)" : "BASELINE (BROKEN CONCURRENCY)");

    memset(&g_m1_stats, 0, sizeof(g_m1_stats));
    g_m1_stats.min_period_ms = DBL_MAX;
    ring_buf_init();

    if (member2_init_sync(fixed_mode) != 0) {
        fprintf(stderr, "[ERROR] Failed to initialize Process 1 synchronization primitives\n");
        return EXIT_FAILURE;
    }

    clock_gettime(CLOCK_MONOTONIC, &g_start_ts);

    /* Spawn one medium-priority interference thread per online CPU core (up to 4)
     * so Priority Inversion occurs reliably even on multi-core QEMU targets. */
    long ncpus = sysconf(_SC_NPROCESSORS_ONLN);
    if (ncpus < 1) ncpus = 1;
    if (ncpus > 4) ncpus = 4;
    g_num_med_workers = ncpus;

    pthread_t th_act, th_wd, th_sens, th_ctx;
    pthread_t th_med[4];
    pthread_create(&th_act,  NULL, actuator_ctrl_thread,     NULL); /* Member 2 (tau_1) */
    pthread_create(&th_wd,   NULL, safety_watchdog_thread,   NULL); /* Member 2 (tau_2) */
    for (long i = 0; i < ncpus; i++) {
        pthread_create(&th_med[i], NULL, medium_interference_thread, NULL);
    }
    pthread_create(&th_sens, NULL, sensor_sampler_thread,    NULL); /* Member 1 (tau_3) */
    pthread_create(&th_ctx,  NULL, context_filter_ml_thread, NULL); /* Member 1 (tau_5) */

    pthread_join(th_act, NULL);
    g_running = false;
    if (g_pulse_coid != -1) {
        MsgSendPulse(g_pulse_coid, PRIO_ACTUATOR_CTRL, PULSE_CODE_SHUTDOWN, 0);
    }
    if (g_sens_timer_coid != -1) {
        MsgSendPulse(g_sens_timer_coid, PRIO_SENSOR_SAMPLER, PULSE_CODE_SHUTDOWN, 0);
    }
    if (g_ctx_timer_coid != -1) {
        MsgSendPulse(g_ctx_timer_coid, PRIO_CONTEXT_FILTER, PULSE_CODE_SHUTDOWN, 0);
    }
    for (long i = 0; i < ncpus * 2; i++) {
        sem_post(&g_med_trigger_sem);
    }
    pthread_cond_broadcast(&g_anomaly_cond);

    pthread_join(th_wd,   NULL);
    for (long i = 0; i < ncpus; i++) {
        pthread_join(th_med[i], NULL);
    }
    pthread_join(th_sens, NULL);
    pthread_join(th_ctx,  NULL);

    member2_print_wcet_report();
    member1_print_summary();

    member2_destroy_sync();

    printf("=== Edge Control Node Completed ===\n");
    return EXIT_SUCCESS;
}
