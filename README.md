# Smart Agriculture & Precision Irrigation Edge Control Node (QNX SIL)

**Course:** SCSE 3143 Ubiquitous Computing  
**Platform:** QNX Neutrino RTOS (SDP 8.0) on QEMU `x86_64` Virtual Target  
**UN SDG Alignment:** SDG 2 (Zero Hunger) & SDG 6 (Clean Water and Sanitation)

---

## 1. Project Overview

This project implements a **Software-in-the-Loop (SIL)** smart agriculture and precision irrigation system on **QNX Neutrino RTOS**. It demonstrates deterministic hard real-time safety control, microkernel IPC security, fault injection, and real-time vs. baseline concurrency resolution (Priority Inversion via `PTHREAD_PRIO_INHERIT` and Deadlock prevention via strict lock hierarchy `A -> B`).

### System Architecture (3 QNX Processes + 1 Host Dashboard)

| Component | Member Role | Binary / Script | Key Responsibilities |
| :--- | :--- | :--- | :--- |
| **Process 1** | **Member 1 Clarence Liong Ren Jing** (Edge Sensor & Context Filter) | `build/x86_64-debug/SmartIrrigation_SIL_1` | Periodic `CLOCK_MONOTONIC` sensor sampling (`tau_3`, 20 ms), circular ring buffer, EMI noise rejection filter, ML crop-demand regression (`tau_5`), direct QNX Pulse alerts, and authenticated IPC telemetry. |
| **Process 1** | **Member 2 Leong Jun Qiang** (Hard Real-Time Actuator & Safety) | *(linked via `actuator_ctrl/build/.../libmember2.a`)* | Emergency pump/valve cutoff (`tau_1`, `SCHED_FIFO` Prio 28, `D1 = 10 ms`), safety watchdog (`tau_2`, `SCHED_FIFO` Prio 26, `D2 = 20 ms`), fail-closed lockout, and WCET/blocking timing verification. |
| **Process 2** | **Member 3 Lian Kai Rong** (IPC & Security Gateway Broker) | `build/x86_64-debug/ipc_security_broker` | Registers `/dev/name/local/ubicomp_broker`, validates authentication tokens (`UBICOMP_2026_KEY`) and 32-bit checksums, blocks tampered packets, routes valid telemetry, and handles `_PULSE_CODE_DISCONNECT`. |
| **Process 3** | **Member 4 Tiong Tiew Cheng** (Telemetry, GenAI & Fault Injection) | `build/x86_64-debug/telemetry_genai_client` | Fetches validated telemetry (`tau_6`, 500 ms), streams JSON over UDP (`10.0.2.2:5555`), and runs NFR-3 tamper tests, Priority-20 CPU stress, and AB-BA vs. `A -> B` deadlock tests. |
| **Host Bridge** | **Member 4 Tiong Tiew Cheng** (Host Dashboard & GenAI Advisor) | `host_bridge/genai_dashboard.py` | Receives live UDP JSON packets from QNX on port `5555`, prints SDG 2 & SDG 6 precision-irrigation advisories, and logs snapshots to `host_bridge/telemetry_log.jsonl`. |

---

## 2. Tools & Environment Used

- **QNX Software Development Platform (SDP) 8.0** (`qcc` cross-compiler, `make`, Neutrino RTOS headers)
- **QNX Momentics IDE 8.0** (project build, target deployment, and run configurations)
- **QEMU (`qemu-system-x86_64`)** (virtual QNX `x86_64` target with `qconn` on port `18000 -> 8000` and SSH on `2222 -> 22`)
- **Python 3** (runs `host_bridge/genai_dashboard.py` on Windows/host with zero external dependencies)

---

## 3. Repository Structure

```text
ubiquitous-computing/
├── Makefile                    # Root Makefile building all 3 QNX binaries into build/x86_64-debug/
├── common/
│   ├── edge_control.h          # Shared Process 1 structs, thresholds, and Member 1 <-> Member 2 API
│   └── shared_ipc.h            # Shared QNX IPC message/reply structs, token, and checksum helper
├── sensor_node/                # Member 1 source & Makefile (links libmember2.a)
├── actuator_ctrl/              # Member 2 source & Makefile (builds libmember2.a)
├── ipc_security_broker/        # Member 3 source & Makefile
├── telemetry_genai_client/     # Member 4 QNX client & fault-injection harness
├── host_bridge/
│   └── genai_dashboard.py      # Host UDP JSON dashboard & GenAI advisor
└── build/x86_64-debug/         # Staged QNX executables after build
```

---

## 4. How to Build

### Option A — QNX Momentics IDE (Recommended)
1. Import this folder as an existing project in **QNX Momentics IDE**.
2. Click **Project → Clean...** and select the project to ensure a fresh build.
3. Click **Project → Build Project** (hammer icon).

### Option B — Command Line (with QNX SDP 8.0 environment loaded)
```bat
call C:\qnx800\qnxsdp-env.bat
make rebuild
```

All three QNX binaries are staged into `build/x86_64-debug/`:
- `build/x86_64-debug/SmartIrrigation_SIL_1`
- `build/x86_64-debug/ipc_security_broker`
- `build/x86_64-debug/telemetry_genai_client`

---

## 5. How to Run the System (Step-by-Step)

### Step 1 — Boot the QNX QEMU Virtual Target
Open **Windows Command Prompt (CMD)** and run:

```bat
cd /d C:\Users\junki\qnx_vm
set PATH=C:\Program Files\qemu;%PATH%
qemu-system-x86_64 -smp 2 -cpu max -m 1G -drive file=output/disk-qemu.vmdk,if=ide,id=drv0 -kernel output/ifs.bin -serial mon:stdio -nographic -netdev user,id=net0,hostfwd=tcp::2222-:22,hostfwd=tcp::18000-:8000 -device virtio-net-pci,netdev=net0
```

Wait until QNX finishes booting (the `#` prompt appears) and leave this window open. In Momentics IDE, confirm target `127.0.0.1` shows connected (green).

---

### Step 2 — Start the Host Dashboard (Windows CMD)
Open a second **Command Prompt** in this project directory and run:

```bat
python host_bridge/genai_dashboard.py
```

*(Optional: pass `--use-gemini` with `GEMINI_API_KEY` set to enable live Gemini API advisories.)*

---

### Step 3 — Start Process 2: Member 3 Security Broker (Always First on QNX)
In **Momentics IDE → Run Configurations → C/C++ QNX Application**:
- **C/C++ Application:** `build/x86_64-debug/ipc_security_broker` *(uncheck **Auto-pick**)*
- **Arguments:** *(none)*
- Click **Run**. Confirm the console prints:
  ```text
  [Broker] Registered attach point: /dev/name/local/ubicomp_broker (chid=1)
  ```
Keep this process running for both Baseline and Fixed runs.

---

### Step 4 — Run BASELINE Mode (Broken Concurrency)
Demonstrates Priority Inversion (binary semaphore, no priority inheritance) and AB-BA Deadlock under CPU stress.

1. **Start Member 4 (Baseline + Fault Injection):**
   - **C/C++ Application:** `build/x86_64-debug/telemetry_genai_client` *(uncheck **Auto-pick**)*
   - **Arguments:** `--all-faults --cycles 200`
   - Click **Run**.
2. **Immediately Start Member 1 + 2 (Baseline):**
   - **C/C++ Application:** `build/x86_64-debug/SmartIrrigation_SIL_1`
   - **Arguments:** `baseline` *(or leave empty)*
   - Click **Run**.

**Expected Baseline Results:**
- `tau_1` (`actuator_ctrl`) and `tau_2` (`safety_watchdog`) experience unbounded mutex blocking (`> 10 ms` / `> 20 ms`) and **deadline misses**.
- Member 4 records **3 / 3 deadlocks detected** (`~155 ms` stalls) in the AB-BA deadlock stress test.
- Member 3 blocks **3 / 3** injected NFR-3 tamper attempts (`100%`).

---

### Step 5 — Run QNX FIXED Mode (`PTHREAD_PRIO_INHERIT` + Lock Hierarchy `A -> B`)
Demonstrates deterministic real-time resolution under the exact same fault-injection load.

1. **Start Member 4 (Fixed + Fault Injection):**
   - **C/C++ Application:** `build/x86_64-debug/telemetry_genai_client` *(uncheck **Auto-pick**)*
   - **Arguments:** `--all-faults --fixed --cycles 200`
   - Click **Run**.
2. **Immediately Start Member 1 + 2 (Fixed):**
   - **C/C++ Application:** `build/x86_64-debug/SmartIrrigation_SIL_1`
   - **Arguments:** `fixed`
   - Click **Run**.

**Expected Fixed Results:**
- `tau_1` (`actuator_ctrl`): **`0 / 15` deadline misses (`100.0%` adherence)**, `Max Response R1 < 10.0 ms`.
- `tau_2` (`safety_watchdog`): **`0` deadline misses (`100.0%` adherence)**, `Max Response R2 < 20.0 ms`.
- Member 1 EMI Filter: **`15 / 15` bursts rejected (`100.0%`)**, `60 / 60` broker acknowledgements.
- Member 4 Deadlock Test: **`0 / 3` deadlocks (`3 / 3` resolved)** in `< 5 ms`.
- Host Dashboard displays live UDP JSON packets with SDG 2 & SDG 6 irrigation advisories.

---

## 6. Quick Troubleshooting

- **`[Broker] name_attach failed: File exists`**: An earlier `ipc_security_broker` is still running on QNX. Stop it in Momentics (red Stop button) or run `slay ipc_security_broker` inside the QNX QEMU shell.
- **Wrong binary launches in Momentics**: Open **Run Configurations → Main tab**, **uncheck `Auto-pick`**, and browse directly to the desired binary under `build/x86_64-debug/`.
- **SSH into QNX from Windows (optional)**:
  ```bat
  ssh -m hmac-sha2-256 -p 2222 root@127.0.0.1
  ```
