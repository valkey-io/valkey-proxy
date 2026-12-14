POOL_CC      = gcc
POOL_CFLAGS  = -O2 -Wall -Wextra -Isrc -pthread
POOL_LDFLAGS = -pthread
# Extra compiler flags, e.g. make EXTRA_CFLAGS=-Werror (used by CI)
POOL_CFLAGS += $(EXTRA_CFLAGS)

# TLS support for client connections (disable with: make valkey-proxy NO_TLS=1)
ifeq ($(NO_TLS),)
OPENSSL_PREFIX ?= $(shell brew --prefix openssl 2>/dev/null || echo /usr)
POOL_CFLAGS  += -DUSE_TLS -I$(OPENSSL_PREFIX)/include
POOL_LDFLAGS += -L$(OPENSSL_PREFIX)/lib -lssl -lcrypto
endif

ifeq ($(USE_RDMA),1)
ifneq ($(shell uname -s),Linux)
$(error USE_RDMA=1 requires Linux)
endif
RDMA_CFLAGS = -DUSE_RDMA $(shell pkg-config --cflags librdmacm libibverbs 2>/dev/null)
RDMA_LIBS   = $(shell pkg-config --libs librdmacm libibverbs 2>/dev/null || echo -lrdmacm -libverbs)
RDMA_SRCS   = src/rdma.c
POOL_CFLAGS  += $(RDMA_CFLAGS)
POOL_LDFLAGS += $(RDMA_LIBS)
endif

POOL_TARGET = valkey-proxy
POOL_SRCS   = src/valkey-proxy.c src/config.c src/cluster.c src/resp.c \
              src/pool.c src/cmd.c src/fanout.c src/pubsub.c src/acl.c src/acl_cat.c src/client.c \
              src/hello.c src/event_loop.c src/metrics.c src/info.c src/mux.c \
              src/client_list.c src/txn.c src/proxy_config.c src/log.c src/cmdlog.c \
              src/release.c $(RDMA_SRCS)
BUILD_DIR   = build
ifeq ($(USE_RDMA),1)
BUILD_DIR   = build/rdma
endif

# build/release.h: git commit, dirty marker and build id (see src/release.c).
# Regenerated on every make, rewritten only when the commit or dirty marker
# changed, so only release.c recompiles.
release_hdr := $(shell sh tools/mkreleasehdr.sh $(BUILD_DIR))
POOL_CFLAGS += -I$(BUILD_DIR)
POOL_OBJS   = $(POOL_SRCS:%.c=$(BUILD_DIR)/%.o)

# Print a short "CC <file>" line per step; run "make V=1" to see full commands
ifeq ($(V),1)
Q =
else
Q = @
endif

$(POOL_TARGET): $(POOL_OBJS) FORCE
	@echo "    LINK $@"
	$(Q)$(POOL_CC) -o $@ $(POOL_OBJS) $(POOL_LDFLAGS)

# -MMD -MP tracks header dependencies, including the el_*.c files that
# event_loop.c #include's
$(BUILD_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	@echo "    CC   $<"
	$(Q)$(POOL_CC) $(POOL_CFLAGS) -MMD -MP -c $< -o $@

-include $(POOL_OBJS:.o=.d)

# ── integration tests ────────────────────────────────────────────────────
TEST_CC     = gcc
TEST_CFLAGS = -O0 -g -Wall -Wextra -Itest -pthread $(RDMA_CFLAGS)

TEST_SRCS = test/run-test.c test/acl/test_acl.c test/acl/acl_fixture.c test/bitmap/test_bitmap.c \
            test/blocking/test_blocking.c \
            test/general/test_general.c test/general/test_reported.c test/hash/test_hash.c \
            test/geospatial/test_geospatial.c \
            test/hyperloglog/test_hyperloglog.c \
            test/list/test_list.c \
            test/pubsub/test_pubsub.c \
            test/transaction/test_transaction.c \
            test/proxy_config/test_proxy_config.c \
            test/script/test_script.c \
            test/function/test_function.c \
            test/set/test_set.c \
            test/stream/test_stream.c \
            test/string/test_string.c \
            test/zset/test_zset.c \
            test/resp3/test_resp3.c \
            test/modules/bloomfilter/test_bloomfilter.c \
            test/modules/json/test_json.c \
            test/modules/search/test_search.c

TEST_OBJS = $(TEST_SRCS:%.c=$(BUILD_DIR)/%.o)

run-test: $(TEST_OBJS)
	@echo "    LINK $@"
	$(Q)$(TEST_CC) $(TEST_CFLAGS) -o $@ $(TEST_OBJS)

$(TEST_OBJS): $(BUILD_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	@echo "    CC   $<"
	$(Q)$(TEST_CC) $(TEST_CFLAGS) -MMD -MP -c $< -o $@

-include $(TEST_OBJS:.o=.d)

# Usage: make test && ./run-test -h=<host> -p=<port>
test: run-test

# Standalone configuration/network tests; no running Valkey cluster required.
test-config:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc -o $(BUILD_DIR)/test/test_config test/test_config.c src/config.c src/log.c $(RDMA_SRCS) $(RDMA_LIBS)
	$(BUILD_DIR)/test/test_config

run-transport: test/test_transport.c src/config.c src/log.c $(RDMA_SRCS) FORCE
	$(TEST_CC) $(TEST_CFLAGS) -Isrc -o $@ test/test_transport.c src/config.c src/log.c $(RDMA_SRCS) $(RDMA_LIBS)

test-transport: run-transport

# Unit tests of the logging module (src/log.c), no cluster needed
test-log:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc -o $(BUILD_DIR)/test/test_log test/test_log.c src/log.c
	$(BUILD_DIR)/test/test_log

clean:
	rm -f $(POOL_TARGET) run-test run-transport
	rm -rf $(BUILD_DIR)

# ── formatting ───────────────────────────────────────────────────────────
FORMAT_SRCS = $(shell find src test -name '*.[ch]')

format:
	clang-format -i $(FORMAT_SRCS)

format-check:
	clang-format --dry-run --Werror $(FORMAT_SRCS)

FORCE:

.PHONY: clean test test-config test-log test-transport format format-check FORCE

