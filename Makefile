# Root Makefile for Momentics IDE project (SmartIrrigation_SIL_1)
# Delegates Process 1 build to sensor_node (which links actuator_ctrl/libmember2.a)
# and stages the binary into build/$(CONFIG_NAME)/SmartIrrigation_SIL_1 for Momentics Run/Debug.

PLATFORM ?= x86_64
BUILD_PROFILE ?= debug
CONFIG_NAME ?= $(PLATFORM)-$(BUILD_PROFILE)

.PHONY: all clean rebuild

all:
	$(MAKE) -C sensor_node PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) all
	@mkdir -p build/$(CONFIG_NAME)
	@cp -f sensor_node/build/$(CONFIG_NAME)/SmartIrrigation_SIL_1 build/$(CONFIG_NAME)/SmartIrrigation_SIL_1

clean:
	$(MAKE) -C sensor_node PLATFORM=$(PLATFORM) BUILD_PROFILE=$(BUILD_PROFILE) clean
	rm -fr build/$(CONFIG_NAME)

rebuild: clean all
