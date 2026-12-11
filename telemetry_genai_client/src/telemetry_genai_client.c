/*
 * telemetry_genai_client.c
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 *
 * Member 4: Analytics, GenAI Offloader & Fault-Injection Lead (Tiong Tiew Cheng, A24CS0203)
 * Subsystem: Process 3 (telemetry_genai_client) + Host Bridge Client + Fault-Injection Harness
 *   - tau_6 (telemetry_aggregator_thread): SCHED_FIFO Priority 10 (Lowest), T6 = 500 ms,
 *       WCET C6 = 45.0 ms, Deadline D6 = 500 ms (Proposal Table 1.4.2 & FR-5)
 *       * Periodic POSIX timer (timer_create + CLOCK_MONOTONIC)
 *       * QNX IPC client (name_open / MsgSend) fetching verified telemetry from Member 3
 *         (ipc_security_broker) and registering for async alerts (MSG_TYPE_REG_EVENT)
 *       * Aggregates sliding-window telemetry metrics (avg/min/max/anomalies)
 *   - udp_bridge_worker_thread: Lower-priority worker thread (SCHED_RR Priority 10)
 *       * Formats aggregated telemetry & async anomaly alerts as JSON payloads
 *       * Transmits over POSIX UDP socket to host loopback bridge (10.0.2.2:5555)
 *   - async_alert_listener_thread: Lower-priority worker thread (SCHED_FIFO Priority 10)
 *       * Receives asynchronous MsgDeliverEvent pulses (PULSE_ASYNC_ALERT) from Member 3
 *   - Fault-Injection Test Harness:
 *       * NFR-3 IPC Security Tamper Suite (invalid auth token, corrupted CRC, unknown msg type,
 *         abrupt disconnect triggering _PULSE_CODE_DISCONNECT)
 *       * CPU-Load Stress Trigger (--stress-cpu: Priority 20 worker matching Proposal Sec 2.3)
 *       * Deadlock Stress-Test Trigger (--stress-deadlock vs --stress-deadlock --fixed:
 *         AB-BA circular-wait deadlock vs strict lock hierarchy resolution per Paper 3)
 */

#include "shared_ipc.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <float.h>
#include <errno.h>
#include <unistd.h>
#include <time.h>
#include <signal.h>
#include <pthread.h>
#include <semaphore.h>
#include <sched.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/siginfo.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <netinet/in.h>
#include <arpa/inet.h>

/* =========================================================================
 * Member 4 Configuration & Real-Time Parameters (Proposal Sec 1.3 & 1.4)
 * ========================================================================= */
#define PRIO_TELEMETRY_CLIENT    10     /* tau_6: Soft RT, lowest priority (Table 1.4.2) */
#define PRIO_CPU_STRESS_WORKER   20     /* Medium-priority stress worker (Proposal Sec 2.3) */
#define PERIOD_TELEMETRY_MS      500.0  /* T6 / D6 = 500 ms (FR-5) */
#define WCET_BUDGET_TELEMETRY_MS 45.0   /* C6 = 45.0 ms (Table 1.4.2) */

#define DEFAULT_HOST_IP          "10.0.2.2" /* QEMU host loopback bridge */
#define DEFAULT_HOST_PORT        5555
#define DEFAULT_TARGET_CYCLES    12     /* 12 x 500 ms = 6 seconds */

#define CLIENT_SENDER_ID         3U     /* Process 3: telemetry_genai_client */
#define UDP_QUEUE_CAPACITY       16
#define DEADLOCK_TIMEOUT_MS      150L
#define DEADLOCK_TRIALS          3

#define PULSE_M4_TIMER_TICK      (_PULSE_CODE_MINAVAIL + 10)
#define PULSE_M4_SHUTDOWN        (_PULSE_CODE_MINAVAIL + 11)

/* =========================================================================
 * Runtime Options & Shared State
 * ========================================================================= */
typedef struct {
    const char *host_ip;
    int         host_port;
    int         target_cycles;   /* 0 = run until SIGINT */
    bool        run_tamper_test;
    bool        run_cpu_stress;
    bool        run_deadlock_test;
    bool        fixed_mode;
} client_config_t;

typedef struct {
    char             event_type[32]; /* "telemetry" or "async_anomaly_alert" */
    uint32_t         seq;
    telemetry_data_t sample;
    double           avg_primary;
    double           min_primary;
    double           max_primary;
    uint32_t         anomaly_total;
    uint32_t         async_alerts;
} udp_packet_item_t;

typedef struct {
    uint32_t cycles;
    uint32_t deadline_misses;
    double   min_exec_ms;
    double   max_exec_ms;
    double   sum_exec_ms;
    uint32_t broker_fetches_ok;
    uint32_t broker_fetches_fail;
    uint32_t udp_packets_sent;
    uint64_t udp_bytes_sent;
    uint32_t async_alerts_rx;
    uint32_t tamper_injected;
    uint32_t tamper_blocked;
    uint32_t disconnect_probes;
    uint32_t cpu_stress_bursts;
    uint32_t deadlock_trials;
    uint32_t deadlocks_detected;
    uint32_t deadlocks_resolved;
} member4_stats_t;

static client_config_t g_cfg;
static member4_stats_t g_stats;
static volatile sig_atomic_t g_running = 1;

/* Channels & Connections */
static int          g_broker_coid    = -1;
static volatile int g_agg_timer_coid = -1;
static int          g_alert_chid     = -1;
static int          g_alert_coid     = -1;

/* Mutex + Condvar Protected Queue (tau_6 Aggregator -> UDP Host Bridge Worker) */
static udp_packet_item_t g_udp_queue[UDP_QUEUE_CAPACITY];
static size_t            g_q_head  = 0;
static size_t            g_q_tail  = 0;
static size_t            g_q_count = 0;
static pthread_mutex_t   g_q_mutex;
static pthread_cond_t    g_q_cond;

/* Deadlock Fault-Injection Primitives */
static pthread_mutex_t   g_dl_mutex_a;
static pthread_mutex_t   g_dl_mutex_b;
static sem_t             g_dl_ready_a;
static sem_t             g_dl_ready_b;
static volatile int      g_dl_trial_timed_out = 0;

/* =========================================================================
 * Timing & Signal Helpers
 * ========================================================================= */
static double timespec_diff_ms(const struct timespec *start, const struct timespec *end) {
    return (end->tv_sec - start->tv_sec) * 1000.0 +
           (end->tv_nsec - start->tv_nsec) / 1e6;
}

static void add_ms_to_timespec(struct timespec *ts, long ms) {
    ts->tv_sec  += ms / 1000;
    ts->tv_nsec += (ms % 1000) * 1000000L;
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec  += 1;
        ts->tv_nsec -= 1000000000L;
    }
}

static void burn_thread_cpu_ms(double ms) {
    struct timespec start, now;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &start);
    while (g_running) {
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now);
        if (timespec_diff_ms(&start, &now) >= ms) {
            break;
        }
    }
}

static void handle_signal(int sig) {
    (void)sig;
    g_running = 0;
}

/* =========================================================================
 * Thread-Safe UDP Outbound Queue Helpers
 * ========================================================================= */
static int init_udp_queue(bool enable_prio_inherit) {
    pthread_mutexattr_t mattr;
    if (pthread_mutexattr_init(&mattr) != 0) {
        return -1;
    }
    pthread_mutexattr_setprotocol(&mattr,
        enable_prio_inherit ? PTHREAD_PRIO_INHERIT : PTHREAD_PRIO_NONE);
    int rc = pthread_mutex_init(&g_q_mutex, &mattr);
    pthread_mutexattr_destroy(&mattr);
    if (rc != 0) {
        return -1;
    }

    if (pthread_cond_init(&g_q_cond, NULL) != 0) {
        pthread_mutex_destroy(&g_q_mutex);
        return -1;
    }
    return 0;
}

static void destroy_udp_queue(void) {
    pthread_cond_destroy(&g_q_cond);
    pthread_mutex_destroy(&g_q_mutex);
}

static void enqueue_udp_item(const udp_packet_item_t *item) {
    pthread_mutex_lock(&g_q_mutex);
    if (g_q_count == UDP_QUEUE_CAPACITY) {
        /* Drop oldest packet to keep soft-RT telemetry fresh */
        g_q_tail = (g_q_tail + 1) % UDP_QUEUE_CAPACITY;
        g_q_count--;
    }
    g_udp_queue[g_q_head] = *item;
    g_q_head = (g_q_head + 1) % UDP_QUEUE_CAPACITY;
    g_q_count++;
    pthread_cond_signal(&g_q_cond);
    pthread_mutex_unlock(&g_q_mutex);
}

/* =========================================================================
 * Member 4 — Thread 2: UDP JSON Host Bridge Worker (10.0.2.2:5555)
 *   Policy/Priority : SCHED_RR, Priority 10 (Lower-priority worker thread)
 * ========================================================================= */
static void *udp_bridge_worker_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = PRIO_TELEMETRY_CLIENT };
    pthread_setschedparam(pthread_self(), SCHED_RR, &sp);

    int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) {
        perror("[Member4][UDP] socket() failed");
        return NULL;
    }

    struct sockaddr_in host_addr;
    memset(&host_addr, 0, sizeof(host_addr));
    host_addr.sin_family = AF_INET;
    host_addr.sin_port   = htons((uint16_t)g_cfg.host_port);
    if (inet_pton(AF_INET, g_cfg.host_ip, &host_addr.sin_addr) <= 0) {
        fprintf(stderr, "[Member4][UDP] Invalid host IP: %s\n", g_cfg.host_ip);
        close(sockfd);
        return NULL;
    }

    printf("[Member4][UDP Bridge] Socket ready -> %s:%d (JSON/UDP FR-5)\n",
           g_cfg.host_ip, g_cfg.host_port);
    fflush(stdout);

    char json_buf[512];
    while (1) {
        udp_packet_item_t item;

        pthread_mutex_lock(&g_q_mutex);
        while (g_q_count == 0 && g_running) {
            pthread_cond_wait(&g_q_cond, &g_q_mutex);
        }
        if (g_q_count == 0 && !g_running) {
            pthread_mutex_unlock(&g_q_mutex);
            break;
        }
        item = g_udp_queue[g_q_tail];
        g_q_tail = (g_q_tail + 1) % UDP_QUEUE_CAPACITY;
        g_q_count--;
        pthread_mutex_unlock(&g_q_mutex);

        int len = snprintf(json_buf, sizeof(json_buf),
            "{\"node\":\"telemetry_genai_client\","
            "\"event\":\"%s\","
            "\"seq\":%u,"
            "\"sensor_id\":%u,"
            "\"primary_value\":%.2f,"
            "\"secondary_value\":%.2f,"
            "\"avg_primary\":%.2f,"
            "\"min_primary\":%.2f,"
            "\"max_primary\":%.2f,"
            "\"anomaly_flag\":%u,"
            "\"anomaly_total\":%u,"
            "\"async_alerts\":%u,"
            "\"tamper_blocked\":%u,"
            "\"tamper_injected\":%u,"
            "\"timestamp_ns\":%llu}",
            item.event_type,
            item.seq,
            item.sample.sensor_id,
            item.sample.primary_value,
            item.sample.secondary_value,
            item.avg_primary,
            item.min_primary,
            item.max_primary,
            item.sample.anomaly_flag,
            item.anomaly_total,
            item.async_alerts,
            g_stats.tamper_blocked,
            g_stats.tamper_injected,
            (unsigned long long)item.sample.timestamp_ns);

        if (len > 0 && len < (int)sizeof(json_buf)) {
            ssize_t sent = sendto(sockfd, json_buf, (size_t)len, 0,
                                  (struct sockaddr *)&host_addr, sizeof(host_addr));
            if (sent < 0) {
                /* On QEMU targets without host UDP listener or network interface,
                 * log once without crashing Process 3 */
                if (g_stats.udp_packets_sent == 0) {
                    perror("[Member4][UDP Bridge] sendto warning (check QEMU host bridge)");
                }
            } else {
                g_stats.udp_packets_sent++;
                g_stats.udp_bytes_sent += (uint64_t)sent;
                printf("[Member4][UDP -> %s:%d] seq=%u event=%s S%u(p=%.2f, s=%.2f) avg=%.2f anomaly=%u\n",
                       g_cfg.host_ip, g_cfg.host_port, item.seq, item.event_type,
                       item.sample.sensor_id, item.sample.primary_value,
                       item.sample.secondary_value, item.avg_primary,
                       item.sample.anomaly_flag);
                fflush(stdout);
            }
        }
    }

    close(sockfd);
    return NULL;
}

/* =========================================================================
 * Member 4 — Thread 3: Async Anomaly Event Listener (Member 3 MsgDeliverEvent)
 *   Policy/Priority : SCHED_FIFO, Priority 10
 * ========================================================================= */
static void *async_alert_listener_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = PRIO_TELEMETRY_CLIENT };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    struct _pulse pulse;
    while (g_running) {
        if (MsgReceivePulse(g_alert_chid, &pulse, sizeof(pulse), NULL) == -1) {
            continue;
        }
        if (pulse.code == PULSE_M4_SHUTDOWN || !g_running) {
            break;
        }
        if (pulse.code == PULSE_ASYNC_ALERT) {
            g_stats.async_alerts_rx++;
            struct timespec now_ts;
            clock_gettime(CLOCK_MONOTONIC, &now_ts);

            printf("[Member4][AsyncAlert] Received MsgDeliverEvent (PULSE_ASYNC_ALERT #%u) from Member 3 Broker!\n",
                   g_stats.async_alerts_rx);
            fflush(stdout);

            udp_packet_item_t alert_item;
            memset(&alert_item, 0, sizeof(alert_item));
            snprintf(alert_item.event_type, sizeof(alert_item.event_type), "async_anomaly_alert");
            alert_item.seq                 = g_stats.async_alerts_rx;
            alert_item.sample.sensor_id    = 1;
            alert_item.sample.anomaly_flag = 1;
            alert_item.sample.timestamp_ns = (uint64_t)now_ts.tv_sec * 1000000000ULL +
                                             (uint64_t)now_ts.tv_nsec;
            alert_item.async_alerts        = g_stats.async_alerts_rx;
            enqueue_udp_item(&alert_item);
        }
    }
    return NULL;
}

/* =========================================================================
 * Member 4 — Fault-Injection Harness (1): IPC Security Tamper Suite (NFR-3)
 *   Injects unauthorized tokens, corrupted checksums, unknown message types,
 *   and an abrupt client disconnect to verify Member 3's ipc_security_broker.
 * ========================================================================= */
static void run_tamper_fault_injection(int broker_coid) {
    if (broker_coid == -1) {
        printf("[Member4][Fault-Inject][NFR-3] Broker not connected; skipping IPC tamper suite.\n");
        return;
    }

    printf("\n--- [Member4][Fault-Inject] Running NFR-3 Security Tamper Test Suite ---\n");
    broker_msg_t msg;
    broker_reply_t reply;
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    uint64_t now_ns = (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;

    /* Attack 1: Unauthorized / Forged Security Token */
    memset(&msg, 0, sizeof(msg));
    memset(&reply, 0, sizeof(reply));
    msg.type                    = MSG_TYPE_TELEMETRY;
    msg.sender_id               = 99; /* Rogue process ID */
    strncpy(msg.auth_token, "ROGUE_FAKE_TOKEN", TOKEN_LEN - 1);
    msg.payload.sensor_id       = 1;
    msg.payload.primary_value   = 12.0f; /* Malicious fake dry reading to force pump ON */
    msg.payload.secondary_value = 25.0f;
    msg.payload.anomaly_flag    = 0;
    msg.payload.timestamp_ns    = now_ns;
    msg.checksum                = compute_telemetry_checksum(msg.sender_id, &msg.payload);

    g_stats.tamper_injected++;
    if (MsgSend(broker_coid, &msg, sizeof(msg), &reply, sizeof(reply)) != -1 &&
        reply.status_code == STATUS_ERR_AUTH) {
        g_stats.tamper_blocked++;
        printf("  [PASS] Attack 1 (Invalid Token)     -> Blocked by Broker (%s)\n", reply.status_msg);
    } else {
        printf("  [FAIL] Attack 1 (Invalid Token)     -> Unexpected status=%d\n", reply.status_code);
    }

    /* Attack 2: Valid Token + Corrupted CRC Checksum (Payload Tampering) */
    memset(&msg, 0, sizeof(msg));
    memset(&reply, 0, sizeof(reply));
    msg.type                    = MSG_TYPE_TELEMETRY;
    msg.sender_id               = CLIENT_SENDER_ID;
    strncpy(msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
    msg.payload.sensor_id       = 1;
    msg.payload.primary_value   = 99.9f;
    msg.payload.secondary_value = 30.0f;
    msg.payload.anomaly_flag    = 1;
    msg.payload.timestamp_ns    = now_ns;
    msg.checksum                = compute_telemetry_checksum(msg.sender_id, &msg.payload) ^ 0xDEADBEEFU;

    g_stats.tamper_injected++;
    if (MsgSend(broker_coid, &msg, sizeof(msg), &reply, sizeof(reply)) != -1 &&
        reply.status_code == STATUS_ERR_CHECKSUM) {
        g_stats.tamper_blocked++;
        printf("  [PASS] Attack 2 (Corrupted CRC)     -> Blocked by Broker (%s)\n", reply.status_msg);
    } else {
        printf("  [FAIL] Attack 2 (Corrupted CRC)     -> Unexpected status=%d\n", reply.status_code);
    }

    /* Attack 3: Valid Token + Valid CRC + Malformed/Unknown Message Type */
    memset(&msg, 0, sizeof(msg));
    memset(&reply, 0, sizeof(reply));
    msg.type                    = 0xFFFF; /* Unsupported IPC command */
    msg.sender_id               = CLIENT_SENDER_ID;
    strncpy(msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
    msg.payload.sensor_id       = 1;
    msg.payload.primary_value   = 45.0f;
    msg.payload.secondary_value = 28.0f;
    msg.payload.timestamp_ns    = now_ns;
    msg.checksum                = compute_telemetry_checksum(msg.sender_id, &msg.payload);

    g_stats.tamper_injected++;
    if (MsgSend(broker_coid, &msg, sizeof(msg), &reply, sizeof(reply)) != -1 &&
        reply.status_code == STATUS_ERR_UNKNOWN) {
        g_stats.tamper_blocked++;
        printf("  [PASS] Attack 3 (Unknown Msg Type)  -> Blocked by Broker (%s)\n", reply.status_msg);
    } else {
        printf("  [FAIL] Attack 3 (Unknown Msg Type)  -> Unexpected status=%d\n", reply.status_code);
    }

    /* Attack 4: Abrupt Client Disconnect Probe (_PULSE_CODE_DISCONNECT verification) */
    int probe_coid = name_open(BROKER_ATTACH_NAME, 0);
    if (probe_coid != -1) {
        name_close(probe_coid);
        g_stats.disconnect_probes++;
        printf("  [PASS] Probe 4  (Abrupt Disconnect) -> Sent _PULSE_CODE_DISCONNECT to Broker\n");
    }
    printf("------------------------------------------------------------------------\n\n");
    fflush(stdout);
}

/* =========================================================================
 * Member 4 — Fault-Injection Harness (2): CPU-Load Stress Worker (--stress-cpu)
 *   Executes periodic CPU burn bursts at Priority 20 on CPU 0 (matching Proposal
 *   Section 2.3: Member 4's fault-injection stress thread preempting tau_5).
 * ========================================================================= */
static void *cpu_stress_worker_thread(void *arg) {
    (void)arg;
    ThreadCtl(_NTO_TCTL_RUNMASK, (void *)0x1); /* Pin to CPU 0 alongside Process 1 */
    struct sched_param sp = { .sched_priority = PRIO_CPU_STRESS_WORKER };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    printf("[Member4][Fault-Inject][CPU-Stress] Started Priority %d CPU-load worker on CPU 0\n",
           PRIO_CPU_STRESS_WORKER);
    fflush(stdout);

    struct timespec sleep_ts = { .tv_sec = 0, .tv_nsec = 26000000L }; /* 26 ms idle + 14 ms burn = 40 ms */
    while (g_running) {
        burn_thread_cpu_ms(14.0);
        g_stats.cpu_stress_bursts++;
        nanosleep(&sleep_ts, NULL);
    }
    return NULL;
}

/* =========================================================================
 * Member 4 — Fault-Injection Harness (3): Deadlock Stress Test (--stress-deadlock)
 *   Baseline (!fixed_mode): AB-BA circular-wait deadlock detected via timedlock
 *   Fixed    (fixed_mode) : Strict global lock hierarchy (A -> B), 0 deadlocks
 * ========================================================================= */
static void *deadlock_worker_a(void *arg) {
    bool fixed = *(bool *)arg;
    struct sched_param sp = { .sched_priority = PRIO_TELEMETRY_CLIENT };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    pthread_mutex_lock(&g_dl_mutex_a);
    sem_post(&g_dl_ready_a);
    if (!fixed) {
        /* Wait until Worker B holds mutex B to deterministically form circular wait */
        sem_wait(&g_dl_ready_b);
    }

    struct timespec abs_to;
    clock_gettime(CLOCK_REALTIME, &abs_to);
    add_ms_to_timespec(&abs_to, DEADLOCK_TIMEOUT_MS);

    int rc = pthread_mutex_timedlock(&g_dl_mutex_b, &abs_to);
    if (rc == ETIMEDOUT) {
        g_dl_trial_timed_out = 1;
    } else if (rc == 0) {
        pthread_mutex_unlock(&g_dl_mutex_b);
    }
    pthread_mutex_unlock(&g_dl_mutex_a);
    return NULL;
}

static void *deadlock_worker_b(void *arg) {
    bool fixed = *(bool *)arg;
    struct sched_param sp = { .sched_priority = PRIO_TELEMETRY_CLIENT };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp);

    if (fixed) {
        /* QNX Resolution (Proposal Sec 2.2 Paper 3): Strict lock ordering A -> B */
        sem_wait(&g_dl_ready_a);
        struct timespec abs_to;
        clock_gettime(CLOCK_REALTIME, &abs_to);
        add_ms_to_timespec(&abs_to, DEADLOCK_TIMEOUT_MS);
        int rc_a = pthread_mutex_timedlock(&g_dl_mutex_a, &abs_to);
        if (rc_a == 0) {
            clock_gettime(CLOCK_REALTIME, &abs_to);
            add_ms_to_timespec(&abs_to, DEADLOCK_TIMEOUT_MS);
            int rc_b = pthread_mutex_timedlock(&g_dl_mutex_b, &abs_to);
            if (rc_b == 0) {
                pthread_mutex_unlock(&g_dl_mutex_b);
            } else {
                g_dl_trial_timed_out = 1;
            }
            pthread_mutex_unlock(&g_dl_mutex_a);
        } else {
            g_dl_trial_timed_out = 1;
        }
    } else {
        /* Baseline Fault: Reverse lock order B -> A causing AB-BA circular wait */
        pthread_mutex_lock(&g_dl_mutex_b);
        sem_post(&g_dl_ready_b);
        sem_wait(&g_dl_ready_a);

        struct timespec abs_to;
        clock_gettime(CLOCK_REALTIME, &abs_to);
        add_ms_to_timespec(&abs_to, DEADLOCK_TIMEOUT_MS);

        int rc = pthread_mutex_timedlock(&g_dl_mutex_a, &abs_to);
        if (rc == ETIMEDOUT) {
            g_dl_trial_timed_out = 1;
        } else if (rc == 0) {
            pthread_mutex_unlock(&g_dl_mutex_a);
        }
        pthread_mutex_unlock(&g_dl_mutex_b);
    }
    return NULL;
}

static void run_deadlock_stress_test(bool fixed_mode) {
    printf("\n--- [Member4][Fault-Inject] Running Deadlock Stress Test [%s] ---\n",
           fixed_mode ? "FIXED: Strict Lock Hierarchy A->B" : "BASELINE: AB-BA Circular Wait");

    pthread_mutex_init(&g_dl_mutex_a, NULL);
    pthread_mutex_init(&g_dl_mutex_b, NULL);

    for (int t = 1; t <= DEADLOCK_TRIALS; t++) {
        sem_init(&g_dl_ready_a, 0, 0);
        sem_init(&g_dl_ready_b, 0, 0);
        g_dl_trial_timed_out = 0;

        struct timespec t_start, t_end;
        clock_gettime(CLOCK_MONOTONIC, &t_start);

        pthread_t tha, thb;
        pthread_create(&tha, NULL, deadlock_worker_a, &fixed_mode);
        pthread_create(&thb, NULL, deadlock_worker_b, &fixed_mode);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);

        clock_gettime(CLOCK_MONOTONIC, &t_end);
        double elapsed_ms = timespec_diff_ms(&t_start, &t_end);

        g_stats.deadlock_trials++;
        if (g_dl_trial_timed_out) {
            g_stats.deadlocks_detected++;
            printf("  [DEADLOCK DETECTED!] Trial %d/%d stalled %.2f ms (Circular Wait A<->B, timeout=%ld ms)\n",
                   t, DEADLOCK_TRIALS, elapsed_ms, DEADLOCK_TIMEOUT_MS);
        } else {
            g_stats.deadlocks_resolved++;
            printf("  [OK - NO DEADLOCK]   Trial %d/%d completed cleanly in %.2f ms (Lock Order A->B)\n",
                   t, DEADLOCK_TRIALS, elapsed_ms);
        }

        sem_destroy(&g_dl_ready_a);
        sem_destroy(&g_dl_ready_b);
    }

    pthread_mutex_destroy(&g_dl_mutex_a);
    pthread_mutex_destroy(&g_dl_mutex_b);
    printf("------------------------------------------------------------------------\n\n");
    fflush(stdout);
}

/* =========================================================================
 * Member 3 Broker Async Event Registration Helper (MSG_TYPE_REG_EVENT)
 * ========================================================================= */
static bool register_broker_async_event(int broker_coid) {
    if (broker_coid == -1 || g_alert_coid == -1) {
        return false;
    }
    broker_msg_t reg_msg;
    broker_reply_t reg_rep;
    memset(&reg_msg, 0, sizeof(reg_msg));
    memset(&reg_rep, 0, sizeof(reg_rep));
    reg_msg.type      = MSG_TYPE_REG_EVENT;
    reg_msg.sender_id = CLIENT_SENDER_ID;
    strncpy(reg_msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
    reg_msg.auth_token[TOKEN_LEN - 1] = '\0';
    SIGEV_PULSE_INIT(&reg_msg.client_event, g_alert_coid,
                     PRIO_TELEMETRY_CLIENT, PULSE_ASYNC_ALERT, 0);
    reg_msg.checksum  = compute_telemetry_checksum(reg_msg.sender_id, &reg_msg.payload);

    if (MsgSend(broker_coid, &reg_msg, sizeof(reg_msg), &reg_rep, sizeof(reg_rep)) != -1 &&
        reg_rep.status_code == STATUS_ACK_OK) {
        printf("[Member4] Registered async sigevent with Broker (%s)\n", reg_rep.status_msg);
        fflush(stdout);
        return true;
    }
    printf("[Member4] Warning: Async event registration failed (%s)\n", reg_rep.status_msg);
    fflush(stdout);
    return false;
}

/* =========================================================================
 * Member 4 — Thread 1: Task tau_6 Periodic Telemetry Aggregator (T6 = 500 ms)
 *   Policy/Priority : SCHED_FIFO, Priority 10 (Lowest)
 *   Timing          : POSIX timer_create(CLOCK_MONOTONIC), D6 = 500 ms, C6 = 45 ms
 * ========================================================================= */
static void *telemetry_aggregator_thread(void *arg) {
    (void)arg;
    struct sched_param sp = { .sched_priority = PRIO_TELEMETRY_CLIENT };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) != 0) {
        perror("[Member4][tau_6] pthread_setschedparam failed");
    }

    int timer_chid = ChannelCreate(0);
    if (timer_chid == -1) {
        perror("[Member4][tau_6] ChannelCreate failed");
        return NULL;
    }
    int timer_coid = ConnectAttach(0, 0, timer_chid, _NTO_SIDE_CHANNEL, 0);
    if (timer_coid == -1) {
        perror("[Member4][tau_6] ConnectAttach failed");
        ChannelDestroy(timer_chid);
        return NULL;
    }
    g_agg_timer_coid = timer_coid;

    struct sigevent sev;
    SIGEV_PULSE_INIT(&sev, timer_coid, PRIO_TELEMETRY_CLIENT, PULSE_M4_TIMER_TICK, 0);

    timer_t timer_id;
    if (timer_create(CLOCK_MONOTONIC, &sev, &timer_id) == -1) {
        perror("[Member4][tau_6] timer_create(CLOCK_MONOTONIC) failed");
        ConnectDetach(timer_coid);
        ChannelDestroy(timer_chid);
        return NULL;
    }

    struct itimerspec its;
    its.it_value.tv_sec     = 0;
    its.it_value.tv_nsec    = (long)PERIOD_TELEMETRY_MS * 1000000L;
    its.it_interval.tv_sec  = 0;
    its.it_interval.tv_nsec = (long)PERIOD_TELEMETRY_MS * 1000000L;
    timer_settime(timer_id, 0, &its, NULL);

    double   sum_primary  = 0.0;
    double   min_primary  = DBL_MAX;
    double   max_primary  = -DBL_MAX;
    uint32_t valid_samples = 0;
    uint32_t anomaly_total = 0;
    uint32_t cycle = 0;
    struct _pulse pulse;

    while (g_running) {
        if (MsgReceivePulse(timer_chid, &pulse, sizeof(pulse), NULL) == -1) {
            continue;
        }
        if (pulse.code == PULSE_M4_SHUTDOWN || !g_running) {
            break;
        }
        if (pulse.code != PULSE_M4_TIMER_TICK) {
            continue;
        }

        struct timespec t_start, t_end;
        clock_gettime(CLOCK_MONOTONIC, &t_start);
        cycle++;

        /* Attempt reconnect if broker started after Process 3 */
        if (g_broker_coid == -1) {
            g_broker_coid = name_open(BROKER_ATTACH_NAME, 0);
            if (g_broker_coid != -1) {
                printf("[Member4] Reconnected to Member 3 Broker (%s, coid=%d)\n",
                       BROKER_ATTACH_NAME, g_broker_coid);
                register_broker_async_event(g_broker_coid);
            }
        }

        telemetry_data_t fetched;
        memset(&fetched, 0, sizeof(fetched));
        bool fetch_ok = false;

        if (g_broker_coid != -1) {
            broker_msg_t req;
            broker_reply_t rep;
            memset(&req, 0, sizeof(req));
            memset(&rep, 0, sizeof(rep));

            req.type      = MSG_TYPE_FETCH_LATEST;
            req.sender_id = CLIENT_SENDER_ID;
            strncpy(req.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN - 1);
            req.auth_token[TOKEN_LEN - 1] = '\0';
            req.checksum  = compute_telemetry_checksum(req.sender_id, &req.payload);

            if (MsgSend(g_broker_coid, &req, sizeof(req), &rep, sizeof(rep)) != -1 &&
                rep.status_code == STATUS_ACK_OK) {
                fetched = rep.latest_data;
                fetch_ok = true;
                g_stats.broker_fetches_ok++;
            } else {
                g_stats.broker_fetches_fail++;
            }
        } else {
            g_stats.broker_fetches_fail++;
        }

        if (fetch_ok && fetched.sensor_id != 0) {
            valid_samples++;
            sum_primary += (double)fetched.primary_value;
            if ((double)fetched.primary_value < min_primary) min_primary = (double)fetched.primary_value;
            if ((double)fetched.primary_value > max_primary) max_primary = (double)fetched.primary_value;
            if (fetched.anomaly_flag) {
                anomaly_total++;
            }
        } else {
            /* Populate fallback timestamp when broker has not yet received sensor telemetry */
            fetched.timestamp_ns = (uint64_t)t_start.tv_sec * 1000000000ULL +
                                   (uint64_t)t_start.tv_nsec;
        }

        udp_packet_item_t item;
        memset(&item, 0, sizeof(item));
        snprintf(item.event_type, sizeof(item.event_type), "telemetry");
        item.seq           = cycle;
        item.sample        = fetched;
        item.avg_primary   = (valid_samples > 0) ? (sum_primary / (double)valid_samples) : 0.0;
        item.min_primary   = (valid_samples > 0) ? min_primary : 0.0;
        item.max_primary   = (valid_samples > 0) ? max_primary : 0.0;
        item.anomaly_total = anomaly_total;
        item.async_alerts  = g_stats.async_alerts_rx;

        enqueue_udp_item(&item);

        clock_gettime(CLOCK_MONOTONIC, &t_end);
        double exec_ms = timespec_diff_ms(&t_start, &t_end);
        g_stats.cycles++;
        g_stats.sum_exec_ms += exec_ms;
        if (exec_ms < g_stats.min_exec_ms) g_stats.min_exec_ms = exec_ms;
        if (exec_ms > g_stats.max_exec_ms) g_stats.max_exec_ms = exec_ms;
        if (exec_ms > PERIOD_TELEMETRY_MS) {
            g_stats.deadline_misses++;
        }

        if (g_cfg.target_cycles > 0 && (int)cycle >= g_cfg.target_cycles) {
            g_running = 0;
            break;
        }
    }

    g_agg_timer_coid = -1;
    timer_delete(timer_id);
    ConnectDetach(timer_coid);
    ChannelDestroy(timer_chid);
    return NULL;
}

/* =========================================================================
 * Member 4 — Summary & Verification Report
 * ========================================================================= */
static void member4_print_summary(void) {
    double avg_exec = (g_stats.cycles > 0) ? (g_stats.sum_exec_ms / (double)g_stats.cycles) : 0.0;
    double min_exec = (g_stats.cycles > 0) ? g_stats.min_exec_ms : 0.0;
    double adherence = (g_stats.cycles > 0)
        ? (100.0 * (double)(g_stats.cycles - g_stats.deadline_misses) / (double)g_stats.cycles)
        : 0.0;
    double tamper_pct = (g_stats.tamper_injected > 0)
        ? (100.0 * (double)g_stats.tamper_blocked / (double)g_stats.tamper_injected)
        : 100.0;

    printf("\n=====================================================================\n");
    printf(" Member 4 (Analytics, GenAI Offloader & Fault-Injection) Summary\n");
    printf(" Mode: %s | Host Bridge: %s:%d\n",
           g_cfg.fixed_mode ? "QNX FIXED (Lock Hierarchy + PRIO_INHERIT)" : "STANDARD / FAULT-INJECTION",
           g_cfg.host_ip, g_cfg.host_port);
    printf("=====================================================================\n");
    printf(" [tau_6 telemetry_genai_client | SCHED_FIFO Prio=%d | T6/D6=%.1f ms | C6=%.1f ms]\n",
           PRIO_TELEMETRY_CLIENT, PERIOD_TELEMETRY_MS, WCET_BUDGET_TELEMETRY_MS);
    printf("   Aggregation Cycles  : %u (IPC Fetch OK=%u, Fail=%u)\n",
           g_stats.cycles, g_stats.broker_fetches_ok, g_stats.broker_fetches_fail);
    printf("   Exec Time (C6)      : min=%.3f ms | avg=%.3f ms | WCET(max)=%.3f ms\n",
           min_exec, avg_exec, g_stats.max_exec_ms);
    printf("   Deadline Misses     : %u / %u (Adherence: %.1f%%)\n",
           g_stats.deadline_misses, g_stats.cycles, adherence);
    printf("---------------------------------------------------------------------\n");
    printf(" [Host Bridge & Async Alerts]\n");
    printf("   UDP JSON Packets    : %u sent (%llu bytes) -> %s:%d\n",
           g_stats.udp_packets_sent, (unsigned long long)g_stats.udp_bytes_sent,
           g_cfg.host_ip, g_cfg.host_port);
    printf("   Async Broker Alerts : %u received via MsgDeliverEvent\n", g_stats.async_alerts_rx);
    printf("---------------------------------------------------------------------\n");
    printf(" [Fault-Injection Test Harness]\n");
    printf("   NFR-3 Tamper Tests  : %u / %u blocked by Member 3 (%.1f%%)\n",
           g_stats.tamper_blocked, g_stats.tamper_injected, tamper_pct);
    printf("   Disconnect Probes   : %u (_PULSE_CODE_DISCONNECT tested)\n", g_stats.disconnect_probes);
    printf("   CPU-Stress Bursts   : %u (Priority %d on CPU 0)\n",
           g_stats.cpu_stress_bursts, PRIO_CPU_STRESS_WORKER);
    printf("   Deadlock Stress     : %u trials | Detected=%u | Resolved=%u\n",
           g_stats.deadlock_trials, g_stats.deadlocks_detected, g_stats.deadlocks_resolved);
    printf("=====================================================================\n\n");
    fflush(stdout);
}

static void print_usage(const char *prog) {
    printf("Usage: %s [options]\n"
           "  --host <ip>        Host bridge IPv4 address (default: %s)\n"
           "  --port <port>      Host bridge UDP port     (default: %d)\n"
           "  --cycles <N>       Aggregation cycles at 500ms, 0=infinite (default: %d)\n"
           "  --no-tamper        Skip NFR-3 IPC security tamper injection suite\n"
           "  --stress-cpu       Enable Priority %d CPU-load stress-test worker\n"
           "  --stress-deadlock  Run AB-BA circular-wait deadlock stress test\n"
           "  --fixed            Enable QNX resolution (lock ordering A->B + PRIO_INHERIT)\n"
           "  --all-faults       Enable tamper + CPU stress + deadlock stress tests\n"
           "  --help             Show this help message\n",
           prog, DEFAULT_HOST_IP, DEFAULT_HOST_PORT, DEFAULT_TARGET_CYCLES, PRIO_CPU_STRESS_WORKER);
}

int main(int argc, char *argv[]) {
    g_cfg.host_ip           = DEFAULT_HOST_IP;
    g_cfg.host_port         = DEFAULT_HOST_PORT;
    g_cfg.target_cycles     = DEFAULT_TARGET_CYCLES;
    g_cfg.run_tamper_test   = true;
    g_cfg.run_cpu_stress    = false;
    g_cfg.run_deadlock_test = false;
    g_cfg.fixed_mode        = false;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
            g_cfg.host_ip = argv[++i];
        } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            g_cfg.host_port = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--cycles") == 0 && i + 1 < argc) {
            g_cfg.target_cycles = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--no-tamper") == 0) {
            g_cfg.run_tamper_test = false;
        } else if (strcmp(argv[i], "--stress-cpu") == 0) {
            g_cfg.run_cpu_stress = true;
        } else if (strcmp(argv[i], "--stress-deadlock") == 0) {
            g_cfg.run_deadlock_test = true;
        } else if (strcmp(argv[i], "--fixed") == 0 || strcmp(argv[i], "fixed") == 0) {
            g_cfg.fixed_mode = true;
        } else if (strcmp(argv[i], "--all-faults") == 0) {
            g_cfg.run_tamper_test   = true;
            g_cfg.run_cpu_stress    = true;
            g_cfg.run_deadlock_test = true;
        } else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(argv[0]);
            return EXIT_SUCCESS;
        }
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    memset(&g_stats, 0, sizeof(g_stats));
    g_stats.min_exec_ms = DBL_MAX;

    printf("=== Member 4: Process 3 (telemetry_genai_client) Starting ===\n");
    printf("Host Bridge: %s:%d | Cycles: %d (T6=%.0f ms) | Mode: %s\n",
           g_cfg.host_ip, g_cfg.host_port, g_cfg.target_cycles, PERIOD_TELEMETRY_MS,
           g_cfg.fixed_mode ? "FIXED" : "BASELINE/FAULT-INJECT");

    if (init_udp_queue(g_cfg.fixed_mode) != 0) {
        fprintf(stderr, "[Member4] Failed to initialize UDP queue synchronization\n");
        return EXIT_FAILURE;
    }

    /* Create local QNX channel for receiving Member 3's MsgDeliverEvent pulses */
    g_alert_chid = ChannelCreate(0);
    if (g_alert_chid == -1) {
        perror("[Member4] ChannelCreate for async alerts failed");
        destroy_udp_queue();
        return EXIT_FAILURE;
    }
    g_alert_coid = ConnectAttach(0, 0, g_alert_chid, _NTO_SIDE_CHANNEL, 0);
    if (g_alert_coid == -1) {
        perror("[Member4] ConnectAttach for async alerts failed");
        ChannelDestroy(g_alert_chid);
        destroy_udp_queue();
        return EXIT_FAILURE;
    }

    /* Connect to Member 3 IPC Security Broker (name_open) */
    g_broker_coid = name_open(BROKER_ATTACH_NAME, 0);
    if (g_broker_coid == -1) {
        printf("[Member4] Note: Broker '%s' not yet attached; will retry during telemetry loop.\n",
               BROKER_ATTACH_NAME);
    } else {
        printf("[Member4] Connected to Member 3 Broker (%s, coid=%d)\n",
               BROKER_ATTACH_NAME, g_broker_coid);
        register_broker_async_event(g_broker_coid);
    }

    /* Fault-Injection Harness: Run NFR-3 Security Tamper Suite before main telemetry loop */
    if (g_cfg.run_tamper_test) {
        run_tamper_fault_injection(g_broker_coid);
    }

    /* Fault-Injection Harness: Run Deadlock Stress Test if enabled */
    if (g_cfg.run_deadlock_test) {
        run_deadlock_stress_test(g_cfg.fixed_mode);
    }

    /* Spawn Process 3 Worker Threads */
    pthread_t th_udp, th_alert, th_agg, th_cpu;
    bool cpu_started = false;

    pthread_create(&th_udp,   NULL, udp_bridge_worker_thread,    NULL);
    pthread_create(&th_alert, NULL, async_alert_listener_thread, NULL);
    if (g_cfg.run_cpu_stress) {
        pthread_create(&th_cpu, NULL, cpu_stress_worker_thread,  NULL);
        cpu_started = true;
    }
    pthread_create(&th_agg,   NULL, telemetry_aggregator_thread, NULL);

    /* Wait for tau_6 telemetry aggregator to complete target cycles or SIGINT */
    pthread_join(th_agg, NULL);
    g_running = 0;

    if (g_agg_timer_coid != -1) {
        MsgSendPulse(g_agg_timer_coid, PRIO_TELEMETRY_CLIENT, PULSE_M4_SHUTDOWN, 0);
    }
    if (g_alert_coid != -1) {
        MsgSendPulse(g_alert_coid, PRIO_TELEMETRY_CLIENT, PULSE_M4_SHUTDOWN, 0);
    }
    pthread_mutex_lock(&g_q_mutex);
    pthread_cond_broadcast(&g_q_cond);
    pthread_mutex_unlock(&g_q_mutex);

    if (cpu_started) {
        pthread_join(th_cpu, NULL);
    }
    pthread_join(th_alert, NULL);
    pthread_join(th_udp,   NULL);

    member4_print_summary();

    /* Cleanly close broker connection (triggers Member 3 _PULSE_CODE_DISCONNECT handler) */
    if (g_broker_coid != -1) {
        name_close(g_broker_coid);
        g_broker_coid = -1;
    }
    if (g_alert_coid != -1) {
        ConnectDetach(g_alert_coid);
        g_alert_coid = -1;
    }
    if (g_alert_chid != -1) {
        ChannelDestroy(g_alert_chid);
        g_alert_chid = -1;
    }
    destroy_udp_queue();

    printf("=== Member 4: Process 3 (telemetry_genai_client) Completed ===\n");
    return EXIT_SUCCESS;
}
