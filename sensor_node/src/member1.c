/*
 * member1.c (edge_control_node.c)
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 *
 * Member 1: Edge Sensor & Context-Awareness Lead
 *   - tau_3 (sensor_sampler_thread):    SCHED_FIFO Priority 24, T3 = 20 ms
 *   - tau_5 (context_filter_ml_thread): SCHED_FIFO Priority 16, T5 = 100 ms (or 15 ms stress)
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
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <pthread.h>
#include <sched.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <sys/netmgr.h>

static long g_num_med_workers = 1;

/* Medium-Priority Interference Thread (runs in BOTH Baseline and Fixed modes
 * so Fixed mode genuinely proves PTHREAD_PRIO_INHERIT prevents preemption). */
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

/* Member 1 — Task tau_3: Periodic Edge Sensor Sampler Thread (T3 = 20 ms, Prio 24) */
static void *sensor_sampler_thread(void *arg) {
    (void)arg;
    pin_thread_cpu0();
    struct sched_param sp = { .sched_priority = PRIO_SENSOR_SAMPLER };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    int broker_coid = name_open(BROKER_ATTACH_NAME, 0);
    struct timespec period_ts = { .tv_sec = 0, .tv_nsec = 20000000L }; /* 20 ms (FR-1) */
    uint32_t seq = 0;

    while (g_running) {
        nanosleep(&period_ts, NULL);
        if (!g_running) break;
        seq++;

        /* Simulate S1 (Soil Moisture), S2 (Temp/Humidity), S3 (Tank Level & Flow) */
        double raw_moisture = 42.0 - (seq % 10) * 1.5;
        double raw_tank     = 75.0 - (seq % 6) * 2.0;
        double raw_flow     = 2.4;
        anomaly_reason_t reason = ANOMALY_NONE;

        /* Alternate critical anomalies every 4th sample per Proposal FR-2:
         * S1 > 75% (soil over-saturation) or S3 < 10% (tank dry-run) */
        if (seq % 8 == 4) {
            raw_tank = 7.5; /* Critical dry-run: S3 < 10% */
            raw_flow = 0.1;
            reason = ANOMALY_TANK_DRY_RUN;
        } else if (seq % 8 == 0) {
            raw_moisture = 82.4; /* Over-saturation: S1 > 75% */
            reason = ANOMALY_OVER_SATURATION;
        }

        struct timespec now_ts;
        clock_gettime(CLOCK_MONOTONIC, &now_ts);

        /* Fire emergency QNX Pulse BEFORE locking g_state_mutex so tau_1 (Prio 28)
         * wakes immediately and contends for g_state_mutex if tau_5 (Prio 16) holds it. */
        if (reason != ANOMALY_NONE && g_pulse_coid != -1) {
            g_pulse_trigger_ts = now_ts;
            g_pulse_reason     = reason;
            g_pulse_moisture   = raw_moisture;
            g_pulse_tank       = raw_tank;
            MsgSendPulse(g_pulse_coid, PRIO_ACTUATOR_CTRL, PULSE_CODE_ANOMALY, (int)seq);
        }

        member2_lock_state();
        g_state.soil_moisture = raw_moisture;
        g_state.temperature   = 28.5 + (seq % 5) * 0.3;
        g_state.humidity      = 65.0 - (seq % 4) * 1.2;
        g_state.tank_level    = raw_tank;
        g_state.flow_rate_lpm = raw_flow;
        g_state.sample_seq    = seq;
        g_state.sensor_heartbeat++;

        if (reason != ANOMALY_NONE) {
            g_state.anomaly_detected = true;
            g_state.anomaly_reason   = reason;
            g_state.trigger_ts       = now_ts;
        }

        double cur_m = g_state.soil_moisture;
        double cur_t = g_state.temperature;
        member2_unlock_state();

        /* Forward authenticated telemetry to Member 3 IPC Security Broker (shared_ipc.h) */
        if (broker_coid != -1) {
            broker_msg_t msg;
            broker_reply_t reply;
            memset(&msg, 0, sizeof(msg));
            memset(&reply, 0, sizeof(reply));

            msg.type                    = MSG_TYPE_TELEMETRY;
            msg.subtype                 = 0;
            msg.sender_id               = 1; /* Process 1: sensor_node */
            strncpy(msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
            msg.auth_token[TOKEN_LEN - 1] = '\0';

            msg.payload.sensor_id       = 1;
            msg.payload.primary_value   = (float)cur_m;
            msg.payload.secondary_value = (float)cur_t;
            msg.payload.anomaly_flag    = (reason != ANOMALY_NONE) ? 1U : 0U;
            msg.payload.timestamp_ns    = (uint64_t)now_ts.tv_sec * 1000000000ULL +
                                          (uint64_t)now_ts.tv_nsec;
            msg.checksum                = compute_telemetry_checksum(msg.sender_id, &msg.payload);

            MsgSend(broker_coid, &msg, sizeof(msg), &reply, sizeof(reply));

            if (reason != ANOMALY_NONE) {
                MsgSendPulse(broker_coid, PRIO_SENSOR_SAMPLER, PULSE_SENSOR_ANOMALY, (int)seq);
            }
        }
    }

    if (broker_coid != -1) {
        name_close(broker_coid);
    }
    return NULL;
}

/* Member 1 — Task tau_5: Low-Priority Context-Aware Filter Thread (Prio 16) */
static void *context_filter_ml_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = PRIO_CONTEXT_FILTER };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    struct timespec sleep_ts = { .tv_sec = 0, .tv_nsec = 15000000L }; /* 15 ms: locks right before tau_3's 20 ms wakeup */
    while (g_running) {
        nanosleep(&sleep_ts, NULL);
        if (!g_running) break;

        member2_lock_state();
        /* Wake all medium-priority interference threads right as tau_5 enters its critical section */
        for (long i = 0; i < g_num_med_workers; i++) {
            sem_post(&g_med_trigger_sem);
        }
        /* Simulate moving-average & regression setpoint computation while holding lock */
        burn_thread_cpu_ms(3.5);
        if (!g_state.safety_lockout && !g_state.anomaly_detected) {
            g_state.pump_active = (g_state.soil_moisture < MOISTURE_LOW_THRESH);
        }
        member2_unlock_state();
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    /* Pin Process 1 to CPU 0 so single-core Priority Inversion is reproducible
     * even on multi-core QEMU targets (-smp 2+). */
    ThreadCtl(_NTO_TCTL_RUNMASK, (void *)0x1);

    bool fixed_mode = (argc > 1 && strcmp(argv[1], "fixed") == 0);

    printf("=== Smart Irrigation Edge Control Node [%s MODE] ===\n",
           fixed_mode ? "QNX FIXED (PRIO_INHERIT)" : "BASELINE (BROKEN CONCURRENCY)");

    if (member2_init_sync(fixed_mode) != 0) {
        fprintf(stderr, "[ERROR] Failed to initialize Process 1 synchronization primitives\n");
        return EXIT_FAILURE;
    }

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

    member2_destroy_sync();

    printf("=== Edge Control Node Completed ===\n");
    return EXIT_SUCCESS;
}
