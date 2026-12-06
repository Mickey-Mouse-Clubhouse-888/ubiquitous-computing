#ifndef SHARED_IPC_H
#define SHARED_IPC_H

#include <stdint.h>
#include <sys/neutrino.h>
#include <sys/iomsg.h>

#define BROKER_ATTACH_NAME "ubicomp_broker"

/* Valid security token required from authorized processes */
#define VALID_AUTH_TOKEN   "UBICOMP_2026_KEY"
#define TOKEN_LEN          17

/* Message Types (Client -> Broker) */
#define MSG_TYPE_TELEMETRY     (_IO_MAX + 1)
#define MSG_TYPE_REG_EVENT     (_IO_MAX + 2)
#define MSG_TYPE_FETCH_LATEST  (_IO_MAX + 3)

/* Custom Pulse Codes */
#define PULSE_SENSOR_ANOMALY   (_PULSE_CODE_MINAVAIL + 1)
#define PULSE_ASYNC_ALERT      (_PULSE_CODE_MINAVAIL + 2)

/* Reply Status Codes */
#define STATUS_ACK_OK          0
#define STATUS_ERR_AUTH        1
#define STATUS_ERR_CHECKSUM    2
#define STATUS_ERR_UNKNOWN     3

/* Telemetry Payload Structure */
typedef struct {
    uint32_t sensor_id;
    float    primary_value;
    float    secondary_value;
    uint8_t  anomaly_flag;
    uint64_t timestamp_ns;
} telemetry_data_t;

/* Synchronous IPC Request Message */
typedef struct {
    uint16_t         type;
    uint16_t         subtype;
    uint32_t         sender_id;
    char             auth_token[TOKEN_LEN];
    telemetry_data_t payload;
    struct sigevent  client_event; /* Populated when type == MSG_TYPE_REG_EVENT */
    uint32_t         checksum;     /* Integrity checksum over sender_id + payload */
} broker_msg_t;

/* Synchronous IPC Reply Message */
typedef struct {
    int              status_code;
    char             status_msg[48];
    telemetry_data_t latest_data;
} broker_reply_t;

static inline uint32_t compute_telemetry_checksum(uint32_t sender_id, const telemetry_data_t *data) {
    const uint8_t *bytes = (const uint8_t *)data;
    uint32_t crc = sender_id ^ 0xA5A55A5A;
    for (size_t i = 0; i < sizeof(telemetry_data_t); i++) {
        crc = ((crc << 5) | (crc >> 27)) ^ bytes[i];
    }
    return crc;
}

#endif
