
CC = gcc
CFLAGS = -Wall -Wextra -pedantic -std=gnu11 -g -pthread
CFLAGS += -Iinclude -Iinclude/common -Iinclude/scheduler -Iinclude/worker -Iinclude/client
CFLAGS += -MMD -MP
LDFLAGS = -pthread

# Output binaries
BIN_DIR = .
SCHEDULER_BIN = $(BIN_DIR)/scheduler
WORKER_BIN = $(BIN_DIR)/worker
CLIENT_BIN = $(BIN_DIR)/client

# Object directory
OBJ_DIR = obj

# Common sources
COMMON_SRCS = \
	src/common/discovery.c \
	src/common/log.c \
	src/common/net.c \
	src/common/sha1.c \
	src/common/util.c

# Scheduler sources
SCHEDULER_SRCS = \
	$(COMMON_SRCS) \
	src/scheduler/cache_map.c \
	src/scheduler/checkpoint_store.c \
	src/scheduler/client_handler.c \
	src/scheduler/cron.c \
	src/scheduler/dependencies.c \
	src/scheduler/heartbeat.c \
	src/scheduler/job_queue.c \
	src/scheduler/job_table.c \
	src/scheduler/load_balance.c \
	src/scheduler/log_buffer.c \
	src/scheduler/main.c \
	src/scheduler/preempt.c \
	src/scheduler/quota.c \
	src/scheduler/sched_policy.c \
	src/scheduler/server.c \
	src/scheduler/worker_handler.c \
	src/scheduler/worker_table.c

# Worker sources
WORKER_SRCS = \
	$(COMMON_SRCS) \
	src/worker/cache.c \
	src/worker/checkpoint.c \
	src/worker/diagnose.c \
	src/worker/drain.c \
	src/worker/heartbeat.c \
	src/worker/job_runner.c \
	src/worker/limits.c \
	src/worker/main.c \
	src/worker/output.c \
	src/worker/register.c \
	src/worker/telemetry.c

# Client sources
CLIENT_SRCS = \
	$(COMMON_SRCS) \
	src/client/commands.c \
	src/client/events.c \
	src/client/follow.c \
	src/client/login.c \
	src/client/main.c

# Object files
SCHEDULER_OBJS = $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(SCHEDULER_SRCS))
WORKER_OBJS = $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(WORKER_SRCS))
CLIENT_OBJS = $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(CLIENT_SRCS))

ALL_OBJS = $(sort $(SCHEDULER_OBJS) $(WORKER_OBJS) $(CLIENT_OBJS))
DEPS = $(ALL_OBJS:.o=.d)

.PHONY: all clean scheduler worker client

# Build everything
all: $(SCHEDULER_BIN) $(WORKER_BIN) $(CLIENT_BIN)

# Build scheduler
scheduler: $(SCHEDULER_BIN)

$(SCHEDULER_BIN): $(SCHEDULER_OBJS)
	@mkdir -p $(BIN_DIR)
	$(CC) $(SCHEDULER_OBJS) -o $@ $(LDFLAGS)
	@echo "Built $@"

# Build worker
worker: $(WORKER_BIN)

$(WORKER_BIN): $(WORKER_OBJS)
	@mkdir -p $(BIN_DIR)
	$(CC) $(WORKER_OBJS) -o $@ $(LDFLAGS)
	@echo "Built $@"

# Build client
client: $(CLIENT_BIN)

$(CLIENT_BIN): $(CLIENT_OBJS)
	@mkdir -p $(BIN_DIR)
	$(CC) $(CLIENT_OBJS) -o $@ $(LDFLAGS)
	@echo "Built $@"

# Compile source files into object files
$(OBJ_DIR)/%.o: src/%.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -c $< -o $@

# Include automatically generated dependencies
-include $(DEPS)

# Remove build artifacts
clean:
	rm -rf $(OBJ_DIR) $(SCHEDULER_BIN) $(WORKER_BIN) $(CLIENT_BIN)
	@echo "Cleaned build artifacts."

# ---- Member 3 core unit tests (added by setup_member3.sh) -----------------
# Links only the scheduler core + common helpers: no sockets, no Member 2 code.
CORE_TEST_SRCS = \
	src/common/log.c src/common/util.c src/common/sha1.c \
	src/scheduler/cache_map.c src/scheduler/checkpoint_store.c src/scheduler/cron.c \
	src/scheduler/dependencies.c src/scheduler/job_queue.c src/scheduler/job_table.c \
	src/scheduler/load_balance.c src/scheduler/preempt.c src/scheduler/quota.c \
	src/scheduler/sched_policy.c
CORE_TEST_OBJS = $(patsubst src/%.c,$(OBJ_DIR)/%.o,$(CORE_TEST_SRCS))
TEST_BIN = ./test_scheduler_core

.PHONY: test clean-tests

test: $(TEST_BIN)
	$(TEST_BIN)

$(TEST_BIN): tests/test_scheduler_core.c $(CORE_TEST_OBJS)
	$(CC) $(filter-out -MMD -MP,$(CFLAGS)) tests/test_scheduler_core.c $(CORE_TEST_OBJS) -o $@ $(LDFLAGS)

clean-tests:
	rm -f $(TEST_BIN)

clean: clean-tests
