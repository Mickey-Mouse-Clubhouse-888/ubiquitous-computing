/*
 * edge_control.h
 * SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL
 * Shared Process 1 (edge_control_node) definitions between:
 *   - Member 1: Edge Sensor & Context-Awareness Lead (sensor_sampler, context_filter_ml)
 *   - Member 2: Hard Real-Time Actuator & Safety Lead (actuator_ctrl, safety_watchdog)
 */

#ifndef EDGE_CONTROL_H
#define EDGE_CONTROL_H

#include <stdint.h>
#include <stdbool.h>
#include <time.h>
#include <pthread.h>
#include <semaphore.h>

/* =========================================================================
 * Real-Time Task Priorities (Proposal Section 1.4 & 2.1 - SCHED_FIFO)
 * ========================================================================= */
#define PRIO_ACTUATOR_CTRL      28  /* tau_1: Hard RT, T=10ms sporadic, C=1.5ms, D=10ms */
#define PRIO_SAFETY_WATCHDOG    26  /* tau_2: Hard RT, T=20ms, C=1.0ms, D=20ms */
#define PRIO_SENSOR_SAMPLER     24  /* tau_3: Hard RT, T=20ms, C=3.0ms, D=20ms */
#define PRIO_MED_INTERFERENCE   20  /* Medium-priority workload (triggers inversion in baseline) */
#define PRIO_CONTEXT_FILTER     16  /* tau_5: Firm RT, T=100ms, C=12.0ms, D=100ms */

/* =========================================================================
 * Real-Time Timing Constraints (ms)
 * ========================================================================= */
#define DEADLINE_ACTUATOR_MS    10.0 /* D1: Hard cutoff deadline (FR-3) */
#define WCET_BUDGET_ACTUATOR_MS  1.5 /* C1: Planned WCET budget for tau_1 */
#define PERIOD_WATCHDOG_MS      20.0 /* T2 / D2: Watchdog liveness check period */
#define WCET_BUDGET_WATCHDOG_MS  1.0 /* C2: Planned WCET budget for tau_2 */
#define PERIOD_SENSOR_SAMPLER_MS 20.0 /* T3 / D3: Periodic POSIX timer sampling (FR-1) */
#define WCET_BUDGET_SENSOR_MS    3.0 /* C3: Planned WCET budget for tau_3 */
#define PERIOD_CONTEXT_FILTER_MS 40.0 /* T5 stress period (aligned with 80ms anomalies; nominal 100ms) */
#define WCET_BUDGET_FILTER_MS   12.0 /* C5: Planned WCET budget for tau_5 */

/* =========================================================================
 * Circular Ring Buffer & Moving-Average Noise Filter (Member 1 - Sec 1.2)
 * ========================================================================= */
#define RING_BUF_CAPACITY        8   /* Circular ring buffer slots */
#define FILTER_WINDOW_SIZE       4   /* Moving-average window length */
#define EMI_SPIKE_DELTA_MOIST   18.0 /* Single-sample moisture jump (%) indicating EMI burst */
#define EMI_SPIKE_DELTA_TEMP    10.0 /* Single-sample temp jump (deg C) indicating EMI burst */

typedef struct {
    double   soil_moisture;     /* Raw S1 reading (%) */
    double   temperature;       /* Raw S2 air temperature (deg C) */
    double   humidity;          /* Raw S2 relative humidity (%) */
    double   tank_level;        /* Raw S3 reservoir level (%) */
    double   flow_rate_lpm;     /* Raw S3 pipe flow rate (L/min) */
    uint32_t seq;               /* Monotonic sample sequence */
    bool     emi_noise_flagged; /* True if isolated EMI burst detected & rejected */
    bool     anomaly_flagged;   /* True if corroborated physical emergency (excluded from baseline avg) */
} sensor_sample_t;

typedef struct {
    sensor_sample_t entries[RING_BUF_CAPACITY];
    size_t          head;               /* Next write index (producer: tau_3) */
    size_t          count;              /* Valid entries currently in buffer */
    uint32_t        total_produced;     /* Total samples pushed */
    uint32_t        total_overwrites;   /* Circular wrap overwrites */
    uint32_t        emi_bursts_injected;/* Simulated EMI bursts injected */
    uint32_t        emi_bursts_rejected;/* EMI bursts rejected by moving-average filter */
} sensor_ring_buf_t;

/* =========================================================================
 * Adapted Smart Irrigation Thresholds (Proposal Section 1.2 & 1.3)
 * ========================================================================= */
#define MOISTURE_LOW_THRESH     30.0 /* theta_low: S1 < 30% triggers normal irrigation */
#define MOISTURE_HIGH_THRESH    75.0 /* theta_high: S1 > 75% triggers over-saturation cutoff */
#define TANK_DRYRUN_THRESH      10.0 /* S3 < 10% triggers critical dry-run cutoff */
#define TEMP_HEAT_SPIKE_THRESH  38.0 /* S2 > 38 C suppresses midday irrigation */

/* Number of consecutive missed heartbeats before Watchdog forces fail-closed */
#define WATCHDOG_STALL_LIMIT     3
#define ACTUATOR_TARGET_CYCLES  15

typedef enum {
    ANOMALY_NONE = 0,
    ANOMALY_OVER_SATURATION,    /* S1 > 75% */
    ANOMALY_TANK_DRY_RUN,       /* S3 < 10% */
    ANOMALY_WATCHDOG_STALL      /* W1 detected stalled critical thread */
} anomaly_reason_t;

/* Shared Process 1 State Table (protected by g_state_mutex) */
typedef struct {
    /* Sensor Readings (Member 1: S1, S2, S3 - filtered by circular ring buffer) */
    double   soil_moisture;        /* S1: Filtered volumetric water content (0-100%) */
    double   temperature;          /* S2: Filtered ambient air temperature (deg C) */
    double   humidity;             /* S2: Filtered relative humidity (0-100%) */
    double   tank_level;           /* S3: Filtered reservoir water level (0-100%) */
    double   flow_rate_lpm;        /* S3: Filtered pipe flow rate (L/min) */
    double   predicted_demand_pct; /* tau_5: Regression-predicted crop irrigation demand (%) */
    uint32_t sample_seq;
    uint32_t sensor_heartbeat;

    /* Actuator & Safety State (Member 2: A1, A2, W1) */
    bool             pump_active;        /* A1: Main Submersible Water Pump Relay */
    bool             zone_valves_open;   /* A2: Zone Solenoid Drip Valves state */
    double           valve_duty_pct;     /* A2: Modulated drip flow duty (0-100%) */
    bool             safety_lockout;     /* W1: Fail-closed lockout latch */
    bool             anomaly_detected;   /* Pending hard real-time cutoff flag */
    anomaly_reason_t anomaly_reason;     /* Cause of cutoff */
    uint32_t         actuator_heartbeat; /* Liveness counter for tau_1 */
    struct timespec  trigger_ts;         /* CLOCK_MONOTONIC timestamp of anomaly */
} irrigation_state_t;

/* WCET & Timing Verification Metrics (Member 2) */
typedef struct {
    uint32_t count;
    uint32_t deadline_misses;
    double   min_exec_ms;
    double   max_exec_ms;
    double   sum_exec_ms;
    double   max_resp_ms;
    double   max_block_ms;
} wcet_stats_t;

/* Shared globals defined in member2_actuator.c (Process 1 synchronization core) */
extern irrigation_state_t g_state;
extern pthread_mutex_t    g_state_mutex;
extern pthread_cond_t     g_anomaly_cond;
extern int                g_pulse_chid;
extern int                g_pulse_coid;
extern struct timespec    g_pulse_trigger_ts;
extern anomaly_reason_t   g_pulse_reason;
extern double             g_pulse_moisture;
extern double             g_pulse_tank;
extern sem_t              g_med_trigger_sem;
extern volatile bool      g_running;
extern bool               g_fixed_mode;

#define PULSE_CODE_ANOMALY    (_PULSE_CODE_MINAVAIL + 1)
#define PULSE_CODE_SHUTDOWN   (_PULSE_CODE_MINAVAIL + 2)
#define PULSE_CODE_TIMER_TICK (_PULSE_CODE_MINAVAIL + 3)

/* Timing & CPU affinity helpers */
double timespec_diff_ms(const struct timespec *start, const struct timespec *end);
void   burn_cpu_ms(double ms);
void   burn_thread_cpu_ms(double ms);
void   pin_thread_cpu0(void);
const char *anomaly_reason_str(anomaly_reason_t reason);

/* Member 2 Public API (implemented in member2_actuator.c) */
int   member2_init_sync(bool enable_prio_inherit);
void  member2_destroy_sync(void);
void  member2_lock_state(void);
void  member2_unlock_state(void);
void *actuator_ctrl_thread(void *arg);
void *safety_watchdog_thread(void *arg);
void  member2_print_wcet_report(void);

#endif /* EDGE_CONTROL_H */
