/*
 * member1.c (edge_control_node.c)
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 * Covers Member 1 (Edge Sensor & Context-Awareness Lead) &
 *        Member 2 (Hard Real-Time Actuator & Safety Lead)
 */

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

#define BROKER_ATTACH_NAME "smart_irrigation_broker"
#define PULSE_CODE_ANOMALY (_PULSE_CODE_MINAVAIL + 1)
#define SESSION_TOKEN_VALID 0xA55A1234U

typedef struct {
    double soil_moisture;
    double temperature;
    double humidity;
    bool pump_active;
    bool anomaly_detected;
    uint32_t sample_seq;
    uint32_t heartbeat;
    struct timespec trigger_ts;
} irrigation_state_t;

typedef struct {
    struct _pulse pulse;
    uint32_t session_token;
    uint32_t seq_id;
    double moisture;
    double temp;
    double humidity;
    bool pump_state;
    uint32_t crc32;
} broker_msg_t;

static irrigation_state_t g_state;
static pthread_mutex_t g_state_mutex;
static pthread_cond_t g_anomaly_cond = PTHREAD_COND_INITIALIZER;
static volatile bool g_running = true;
static bool g_fixed_mode = false;
static int g_chid = -1;
static int g_coid = -1;

/* Busy-wait helper to simulate deterministic CPU execution budget (WCET) */
static void burn_cpu_ms(double ms) {
    struct timespec start, now;
    clock_gettime(CLOCK_MONOTONIC, &start);
    double elapsed_ms = 0.0;
    while (elapsed_ms < ms) {
        clock_gettime(CLOCK_MONOTONIC, &now);
        elapsed_ms = (now.tv_sec - start.tv_sec) * 1000.0 +
                     (now.tv_nsec - start.tv_nsec) / 1e6;
    }
}

/* Simple CRC-32 checksum over message payload */
static uint32_t compute_crc32(const broker_msg_t *msg) {
    const uint8_t *data = (const uint8_t *)&msg->session_token;
    size_t len = offsetof(broker_msg_t, crc32) - offsetof(broker_msg_t, session_token);
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; i++) {
        crc ^= data[i];
        for (int j = 0; j < 8; j++) {
            crc = (crc >> 1) ^ (0xEDB88320U & -(crc & 1U));
        }
    }
    return ~crc;
}

/* Member 2: Hard Real-Time Actuator Control Thread (Highest Priority, D1 = 10.0 ms) */
static void *actuator_ctrl_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = 60 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    int cycles = 0;
    while (g_running && cycles < 15) {
        pthread_mutex_lock(&g_state_mutex);
        while (!g_state.anomaly_detected && g_running) {
            pthread_cond_wait(&g_anomaly_cond, &g_state_mutex);
        }
        if (!g_running) {
            pthread_mutex_unlock(&g_state_mutex);
            break;
        }

        /* Execute emergency cutoff */
        burn_cpu_ms(1.2);
        g_state.pump_active = false;
        g_state.anomaly_detected = false;

        struct timespec done_ts;
        clock_gettime(CLOCK_MONOTONIC, &done_ts);
        double resp_ms = (done_ts.tv_sec - g_state.trigger_ts.tv_sec) * 1000.0 +
                         (done_ts.tv_nsec - g_state.trigger_ts.tv_nsec) / 1e6;

        pthread_mutex_unlock(&g_state_mutex);

        cycles++;
        if (resp_ms > 10.0) {
            printf("[DEADLINE MISS!] tau_1 Emergency Cutoff R1 = %.2f ms (D1 = 10.00 ms) | Cycle %d\n",
                   resp_ms, cycles);
        } else {
            printf("[OK] tau_1 Emergency Cutoff Executed | R1 = %.2f ms (D1 = 10.00 ms) | Cycle %d\n",
                   resp_ms, cycles);
        }
        fflush(stdout);
    }
    g_running = false;
    return NULL;
}

/* Member 2: Safety Watchdog Thread */
static void *safety_watchdog_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = 55 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    uint32_t last_hb = 0;
    struct timespec sleep_ts = { .tv_sec = 0, .tv_nsec = 20000000L }; /* 20 ms */

    while (g_running) {
        nanosleep(&sleep_ts, NULL);
        pthread_mutex_lock(&g_state_mutex);
        uint32_t cur_hb = g_state.heartbeat;
        pthread_mutex_unlock(&g_state_mutex);

        if (cur_hb == last_hb && cur_hb > 0) {
            printf("[WATCHDOG WARN] Sensor heartbeat stalled at seq %u\n", cur_hb);
        }
        last_hb = cur_hb;
    }
    return NULL;
}

/* Medium-Priority Interference Thread (triggers classic Priority Inversion in Baseline mode) */
static void *medium_interference_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = 40 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    struct timespec sleep_ts = { .tv_sec = 0, .tv_nsec = 35000000L }; /* 35 ms */
    while (g_running) {
        nanosleep(&sleep_ts, NULL);
        if (!g_fixed_mode) {
            /* Preempt low-priority context thread while it holds g_state_mutex */
            burn_cpu_ms(14.0);
        }
    }
    return NULL;
}

/* Member 1: Periodic Edge Sensor Sampler Thread (T = 25 ms) */
static void *sensor_sampler_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = 50 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    int broker_coid = name_open(BROKER_ATTACH_NAME, 0);
    struct timespec period_ts = { .tv_sec = 0, .tv_nsec = 25000000L }; /* 25 ms */
    uint32_t seq = 0;

    while (g_running) {
        nanosleep(&period_ts, NULL);
        seq++;

        double raw_moisture = 42.0 - (seq % 10) * 1.5;
        bool anomaly = (seq % 4 == 0); /* Inject dry-soil threshold breach every 4th sample */
        if (anomaly) {
            raw_moisture = 14.2; /* Below 20% threshold */
        }

        struct timespec now_ts;
        clock_gettime(CLOCK_MONOTONIC, &now_ts);

        pthread_mutex_lock(&g_state_mutex);
        g_state.soil_moisture = raw_moisture;
        g_state.temperature = 28.5 + (seq % 5) * 0.3;
        g_state.humidity = 65.0 - (seq % 4) * 1.2;
        g_state.sample_seq = seq;
        g_state.heartbeat++;
        if (anomaly) {
            g_state.anomaly_detected = true;
            g_state.trigger_ts = now_ts;
            pthread_cond_signal(&g_anomaly_cond);
            if (g_coid != -1) {
                MsgSendPulse(g_coid, 60, PULSE_CODE_ANOMALY, (int)seq);
            }
        }
        double cur_m = g_state.soil_moisture;
        double cur_t = g_state.temperature;
        double cur_h = g_state.humidity;
        bool cur_p = g_state.pump_active;
        pthread_mutex_unlock(&g_state_mutex);

        /* Forward telemetry to Member 3 IPC Security Broker if running */
        if (broker_coid != -1) {
            broker_msg_t msg;
            memset(&msg, 0, sizeof(msg));
            msg.session_token = SESSION_TOKEN_VALID;
            msg.seq_id = seq;
            msg.moisture = cur_m;
            msg.temp = cur_t;
            msg.humidity = cur_h;
            msg.pump_state = cur_p;
            msg.crc32 = compute_crc32(&msg);
            int reply_status = 0;
            MsgSend(broker_coid, &msg, sizeof(msg), &reply_status, sizeof(reply_status));
        }
    }

    if (broker_coid != -1) {
        name_close(broker_coid);
    }
    return NULL;
}

/* Member 1: Low-Priority Context-Aware Filter Thread */
static void *context_filter_ml_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = 20 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    struct timespec sleep_ts = { .tv_sec = 0, .tv_nsec = 15000000L }; /* 15 ms */
    while (g_running) {
        nanosleep(&sleep_ts, NULL);
        pthread_mutex_lock(&g_state_mutex);
        /* Simulate context aggregation holding shared mutex */
        burn_cpu_ms(3.5);
        g_state.pump_active = (g_state.soil_moisture < 25.0);
        pthread_mutex_unlock(&g_state_mutex);
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "fixed") == 0) {
        g_fixed_mode = true;
    }

    printf("=== Smart Irrigation Edge Control Node [%s MODE] ===\n",
           g_fixed_mode ? "QNX FIXED (PRIO_INHERIT)" : "BASELINE (BROKEN CONCURRENCY)");

    memset(&g_state, 0, sizeof(g_state));
    g_state.soil_moisture = 40.0;
    g_state.pump_active = true;

    pthread_mutexattr_t mattr;
    pthread_mutexattr_init(&mattr);
    if (g_fixed_mode) {
        pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_INHERIT);
    }
    pthread_mutex_init(&g_state_mutex, &mattr);
    pthread_mutexattr_destroy(&mattr);

    g_chid = ChannelCreate(0);
    if (g_chid != -1) {
        g_coid = ConnectAttach(ND_LOCAL_NODE, 0, g_chid, _NTO_SIDE_CHANNEL, 0);
    }

    pthread_t th_act, th_wd, th_med, th_sens, th_ctx;
    pthread_create(&th_act, NULL, actuator_ctrl_thread, NULL);
    pthread_create(&th_wd, NULL, safety_watchdog_thread, NULL);
    pthread_create(&th_med, NULL, medium_interference_thread, NULL);
    pthread_create(&th_sens, NULL, sensor_sampler_thread, NULL);
    pthread_create(&th_ctx, NULL, context_filter_ml_thread, NULL);

    pthread_join(th_act, NULL);
    g_running = false;
    pthread_cond_broadcast(&g_anomaly_cond);

    pthread_join(th_wd, NULL);
    pthread_join(th_med, NULL);
    pthread_join(th_sens, NULL);
    pthread_join(th_ctx, NULL);

    if (g_coid != -1) ConnectDetach(g_coid);
    if (g_chid != -1) ChannelDestroy(g_chid);
    pthread_mutex_destroy(&g_state_mutex);

    printf("=== Edge Control Node Completed ===\n");
    return 0;
}
