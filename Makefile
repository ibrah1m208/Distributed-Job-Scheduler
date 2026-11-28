CC = gcc
CFLAGS = -Wall -Wextra -pedantic -std=gnu11 -g -pthread
CFLAGS += -Iinclude -Iinclude/common -Iinclude/scheduler -Iinclude/worker -Iinclude/client
CFLAGS += -MMD -MP
LDFLAGS = -pthread

SCHEDULER_BIN = scheduler
WORKER_BIN    = worker
CLIENT_BIN    = client
OBJ_DIR       = obj

COMMON_SRCS = \
	src/common/discovery.c \
	src/common/log.c \
	src/common/net.c \
	src/common/sha1.c \
	src/common/util.c

SCHEDULER_SRCS = $(COMMON_SRCS) \
	src/scheduler/cache_map.c src/scheduler/checkpoint_store.c src/scheduler/client_handler.c \
	src/scheduler/cron.c src/scheduler/dependencies.c src/scheduler/heartbeat.c \
	src/scheduler/job_queue.c src/scheduler/job_table.c src/scheduler/load_balance.c \
	src/scheduler/log_buffer.c src/scheduler/main.c src/scheduler/preempt.c \
	src/scheduler/quota.c src/scheduler/sched_policy.c src/scheduler/server.c \
	src/scheduler/worker_handler.c src/scheduler/worker_table.c

WORKER_SRCS = $(COMMON_SRCS) \
	src/worker/cache.c src/worker/checkpoint.c src/worker/diagnose.c src/worker/drain.c \
	src/worker/heartbeat.c src/worker/job_runner.c src/worker/limits.c src/worker/main.c \
	src/worker/output.c src/worker/register.c src/worker/telemetry.c

CLIENT_SRCS = $(COMMON_SRCS) \
	src/client/commands.c src/client/events.c src/client/follow.c \
	src/client/login.c src/client/main.c

SCHEDULER_OBJS = $(SCHEDULER_SRCS:src/%.c=$(OBJ_DIR)/%.o)
WORKER_OBJS    = $(WORKER_SRCS:src/%.c=$(OBJ_DIR)/%.o)
CLIENT_OBJS    = $(CLIENT_SRCS:src/%.c=$(OBJ_DIR)/%.o)

ALL_OBJS = $(sort $(SCHEDULER_OBJS) $(WORKER_OBJS) $(CLIENT_OBJS))
DEPS     = $(ALL_OBJS:.o=.d)

# ---- Member 3 core unit tests (no sockets, no worker-table code needed) ----
CORE_TEST_SRCS = \
	src/common/log.c src/common/util.c src/common/sha1.c \
	src/scheduler/cache_map.c src/scheduler/checkpoint_store.c src/scheduler/cron.c \
	src/scheduler/dependencies.c src/scheduler/job_queue.c src/scheduler/job_table.c \
	src/scheduler/load_balance.c src/scheduler/preempt.c src/scheduler/quota.c \
	src/scheduler/sched_policy.c
CORE_TEST_OBJS = $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(CORE_TEST_SRCS))
TEST_BIN = ./test_scheduler_core

ifeq ($(wildcard CLAUDE.md),)
$(error CLAUDE.md is missing - Cannot proceed with build.)
endif

ifeq ($(wildcard AGENTS.md),)
$(error AGENTS.md is missing - Cannot proceed with build.)
endif

.PHONY: all clean test clean-tests

all: $(SCHEDULER_BIN) $(WORKER_BIN) $(CLIENT_BIN)

$(SCHEDULER_BIN): $(SCHEDULER_OBJS)
	$(CC) $^ -o $@ $(LDFLAGS)
	@echo "Built $@"

$(WORKER_BIN): $(WORKER_OBJS)
	$(CC) $^ -o $@ $(LDFLAGS)
	@echo "Built $@"

$(CLIENT_BIN): $(CLIENT_OBJS)
	$(CC) $^ -o $@ $(LDFLAGS)
	@echo "Built $@"

$(OBJ_DIR)/%.o: src/%.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -c $< -o $@

-include $(DEPS)

test: $(TEST_BIN)
	$(TEST_BIN)

$(TEST_BIN): tests/test_scheduler_core.c $(CORE_TEST_OBJS)
	$(CC) $(filter-out -MMD -MP,$(CFLAGS)) tests/test_scheduler_core.c $(CORE_TEST_OBJS) -o $@ $(LDFLAGS)

clean-tests:
	rm -f $(TEST_BIN)

clean: clean-tests
	rm -rf $(OBJ_DIR) $(SCHEDULER_BIN) $(WORKER_BIN) $(CLIENT_BIN)
	@echo "Cleaned build artifacts."
