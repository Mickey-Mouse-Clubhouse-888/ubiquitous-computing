# Root Makefile for Momentics IDE project (SmartIrrigation_SIL_1)
# Builds Process 1 (sensor_node + actuator_ctrl/libmember2.a),
# Process 2 (ipc_security_broker), and Process 3 (telemetry_genai_client),
# staging all three QNX binaries into build/$(CONFIG_NAME)/.

PLATFORM ?= x86_64
BUILD_PROFILE ?= debug
CONFIG_NAME ?= $(PLATFORM)-$(BUILD_PROFILE)

.PHONY: all clean rebuild

all:
	$(MAKE) -C sensor_node PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) all
	$(MAKE) -C ipc_security_broker PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) all
	$(MAKE) -C telemetry_genai_client PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) all
	@mkdir -p build/$(CONFIG_NAME)
	@cp -f sensor_node/build/$(CONFIG_NAME)/SmartIrrigation_SIL_1 build/$(CONFIG_NAME)/SmartIrrigation_SIL_1
	@cp -f ipc_security_broker/build/$(CONFIG_NAME)/ipc_security_broker build/$(CONFIG_NAME)/ipc_security_broker
	@cp -f telemetry_genai_client/build/$(CONFIG_NAME)/telemetry_genai_client build/$(CONFIG_NAME)/telemetry_genai_client

clean:
	$(MAKE) -C sensor_node PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) clean
	$(MAKE) -C ipc_security_broker PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) clean
	$(MAKE) -C telemetry_genai_client PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) clean
	rm -fr build/$(CONFIG_NAME)

rebuild: clean all
