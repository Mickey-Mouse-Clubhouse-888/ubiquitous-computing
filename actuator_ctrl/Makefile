ARTIFACT = libmember2.a

#Build architecture/variant string, possible values: x86_64, aarch64le, etc...
PLATFORM ?= x86_64

#Build profile, possible values: release, debug, profile, coverage
BUILD_PROFILE ?= debug

CONFIG_NAME ?= $(PLATFORM)-$(BUILD_PROFILE)
OUTPUT_DIR = build/$(CONFIG_NAME)
TARGET = $(OUTPUT_DIR)/$(ARTIFACT)

#Compiler and archiver definitions
CC = qcc -Vgcc_nto$(PLATFORM)
AR = nto$(PLATFORM)-ar

#Include shared Process 1 & IPC headers
INCLUDES += -I../common

#Compiler flags for build profiles
CCFLAGS_release += -O2
CCFLAGS_debug += -g -O0 -fno-builtin
CCFLAGS_coverage += -g -O0 -ftest-coverage -fprofile-arcs
CCFLAGS_profile += -g -O0 -finstrument-functions

#Generic compiler flags
CCFLAGS_all += -Wall -fmessage-length=0
CCFLAGS_all += $(CCFLAGS_$(BUILD_PROFILE))
DEPS = -Wp,-MMD,$(@:%.o=%.d),-MT,$@

rwildcard = $(wildcard $(addprefix $1/*.,$2)) $(foreach d,$(wildcard $1/*),$(call rwildcard,$d,$2))

SRCS = $(call rwildcard, src, c)
OBJS = $(addprefix $(OUTPUT_DIR)/,$(addsuffix .o, $(basename $(SRCS))))

$(OUTPUT_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	$(CC) -c $(DEPS) -o $@ $(INCLUDES) $(CCFLAGS_all) $(CCFLAGS) $<

$(TARGET): $(OBJS)
	$(AR) rcs $(TARGET) $(OBJS)

all: $(TARGET)

clean:
	rm -fr $(OUTPUT_DIR)

rebuild: clean all

-include $(OBJS:%.o=%.d)
