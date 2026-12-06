#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include "shared_ipc.h"

/* Toggle 0 = Phase 3 Baseline Run (vulnerable to concurrency problem)
 * Toggle 1 = Phase 3 QNX Resolution Run */
#define ENABLE_CONCURRENCY_FIX 1

typedef union {
    struct _pulse pulse;
    broker_msg_t  msg;
} recv_buf_t;

typedef struct {
    int             active;
    rcvid_t         rcvid;
    int             scoid;
    struct sigevent event;
} async_subscriber_t;

static telemetry_data_t   g_latest_telemetry = {0};
static async_subscriber_t g_subscriber       = {0};
static pthread_mutex_t    g_broker_mutex     = PTHREAD_MUTEX_INITIALIZER;
static uint64_t           g_valid_count      = 0;
static uint64_t           g_rejected_count   = 0;

static void lock_state(void) {
#if ENABLE_CONCURRENCY_FIX
    pthread_mutex_lock(&g_broker_mutex);
#endif
}

static void unlock_state(void) {
#if ENABLE_CONCURRENCY_FIX
    pthread_mutex_unlock(&g_broker_mutex);
#endif
}

static void trigger_async_subscriber(void) {
    if (g_subscriber.active) {
        if (MsgDeliverEvent(g_subscriber.rcvid, &g_subscriber.event) == -1) {
            perror("[Broker] MsgDeliverEvent failed");
            g_subscriber.active = 0;
        } else {
            printf("[Broker] -> Delivered async anomaly event (MsgDeliverEvent) to subscriber.\n");
        }
    }
}

int main(void) {
    name_attach_t *attach;
    recv_buf_t     rbuf;
    struct _msg_info info;
    rcvid_t        rcvid;

    printf("=== Member 3: QNX IPC & Security Gateway Broker Starting ===\n");
    printf("Mode: %s\n", ENABLE_CONCURRENCY_FIX ? "QNX RESOLUTION (Protected)" : "BASELINE (Unprotected)");

    attach = name_attach(NULL, BROKER_ATTACH_NAME, 0);
    if (attach == NULL) {
        perror("[Broker] name_attach failed");
        return EXIT_FAILURE;
    }
    printf("[Broker] Registered attach point: /dev/name/local/%s (chid=%d)\n",
           BROKER_ATTACH_NAME, attach->chid);

    while (1) {
        rcvid = MsgReceive(attach->chid, &rbuf, sizeof(rbuf), &info);
        if (rcvid == -1) {
            perror("[Broker] MsgReceive error");
            continue;
        }

        if (rcvid == 0) {
            switch (rbuf.pulse.code) {
                case _PULSE_CODE_DISCONNECT:
                    lock_state();
                    if (g_subscriber.active && g_subscriber.scoid == rbuf.pulse.scoid) {
                        g_subscriber.active = 0;
                        printf("[Broker] Cleared async subscriber for disconnected scoid=%d\n",
                               rbuf.pulse.scoid);
                    }
                    unlock_state();
                    ConnectDetach(rbuf.pulse.scoid);
                    printf("[Broker] Handled _PULSE_CODE_DISCONNECT (scoid=%d)\n", rbuf.pulse.scoid);
                    break;

                case PULSE_SENSOR_ANOMALY:
                    printf("[Broker] Urgent PULSE_SENSOR_ANOMALY received (value=%d)\n",
                           rbuf.pulse.value.sival_int);
                    lock_state();
                    trigger_async_subscriber();
                    unlock_state();
                    break;

                default:
                    printf("[Broker] System/unknown pulse code=%d\n", rbuf.pulse.code);
                    break;
            }
            continue;
        }

        broker_reply_t reply;
        memset(&reply, 0, sizeof(reply));

        /* Security Check 1: Authenticate Token */
        rbuf.msg.auth_token[TOKEN_LEN - 1] = '\0';
        if (strncmp(rbuf.msg.auth_token, VALID_AUTH_TOKEN, TOKEN_LEN) != 0) {
            g_rejected_count++;
            reply.status_code = STATUS_ERR_AUTH;
            snprintf(reply.status_msg, sizeof(reply.status_msg), "Rejected: Invalid auth token");
            printf("[Security ALERT] Blocked sender_id=%u (Invalid Token) | Total Rejected=%llu\n",
                   rbuf.msg.sender_id, (unsigned long long)g_rejected_count);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            continue;
        }

        uint32_t expected_crc = compute_telemetry_checksum(rbuf.msg.sender_id, &rbuf.msg.payload);
        if (rbuf.msg.checksum != expected_crc) {
            g_rejected_count++;
            reply.status_code = STATUS_ERR_CHECKSUM;
            snprintf(reply.status_msg, sizeof(reply.status_msg), "Rejected: Checksum mismatch");
            printf("[Security ALERT] Blocked sender_id=%u (Bad Checksum: got 0x%08X, exp 0x%08X)\n",
                   rbuf.msg.sender_id, rbuf.msg.checksum, expected_crc);
            MsgReply(rcvid, EOK, &reply, sizeof(reply));
            continue;
        }

#if !ENABLE_CONCURRENCY_FIX
        usleep(25000);
#endif

        switch (rbuf.msg.type) {
            case MSG_TYPE_TELEMETRY:
                lock_state();
                g_latest_telemetry = rbuf.msg.payload;
                g_valid_count++;
                if (rbuf.msg.payload.anomaly_flag) {
                    trigger_async_subscriber();
                }
                unlock_state();

                reply.status_code = STATUS_ACK_OK;
                snprintf(reply.status_msg, sizeof(reply.status_msg), "Telemetry accepted");
                printf("[Broker] Valid telemetry from sensor=%u (val1=%.2f, anomaly=%u)\n",
                       rbuf.msg.payload.sensor_id,
                       rbuf.msg.payload.primary_value,
                       rbuf.msg.payload.anomaly_flag);
                MsgReply(rcvid, EOK, &reply, sizeof(reply));
                break;

            case MSG_TYPE_REG_EVENT:
                lock_state();
                g_subscriber.active = 1;
                g_subscriber.rcvid  = rcvid;
                g_subscriber.scoid  = info.scoid;
                g_subscriber.event  = rbuf.msg.client_event;
                unlock_state();

                reply.status_code = STATUS_ACK_OK;
                snprintf(reply.status_msg, sizeof(reply.status_msg), "Async event registered");
                printf("[Broker] Registered async sigevent for client sender_id=%u (scoid=%d)\n",
                       rbuf.msg.sender_id, info.scoid);
                MsgReply(rcvid, EOK, &reply, sizeof(reply));
                break;

            case MSG_TYPE_FETCH_LATEST:
                lock_state();
                reply.latest_data = g_latest_telemetry;
                unlock_state();

                reply.status_code = STATUS_ACK_OK;
                snprintf(reply.status_msg, sizeof(reply.status_msg), "Latest telemetry sent");
                MsgReply(rcvid, EOK, &reply, sizeof(reply));
                break;

            default:
                reply.status_code = STATUS_ERR_UNKNOWN;
                snprintf(reply.status_msg, sizeof(reply.status_msg), "Unknown message type");
                MsgReply(rcvid, EOK, &reply, sizeof(reply));
                break;
        }
    }

    name_detach(attach, 0);
    return EXIT_SUCCESS;
}
