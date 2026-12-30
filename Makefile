POOL_CC      = gcc
POOL_CFLAGS  = -O2 -Wall -Wextra -Isrc -pthread
POOL_LDFLAGS = -pthread
# Extra compiler flags, e.g. make EXTRA_CFLAGS=-Werror (used by CI)
POOL_CFLAGS += $(EXTRA_CFLAGS)

# Sanitizer builds for memory-leak / memory-error testing:
#   make SANITIZER=address    ASan + LeakSanitizer (leaks, use-after-free, overflows)
#   make SANITIZER=leak       LeakSanitizer only (leaks, little slowdown)
#   make SANITIZER=undefined  UBSan
#   make SANITIZER=thread     TSan (data races)
# Leaks are reported when the process exits, e.g. on SIGTERM / Ctrl+C.
ifneq ($(SANITIZER),)
ifeq ($(filter $(SANITIZER),address leak undefined thread),)
$(error SANITIZER must be one of: address leak undefined thread)
endif
SAN_FLAGS    = -fsanitize=$(SANITIZER) -g -fno-omit-frame-pointer
ifeq ($(SANITIZER),address)
SAN_FLAGS   += -fno-optimize-sibling-calls
endif
ifeq ($(SANITIZER),undefined)
SAN_FLAGS   += -fno-sanitize-recover=all
endif
POOL_CFLAGS := $(filter-out -O2,$(POOL_CFLAGS)) -O1 $(SAN_FLAGS)
POOL_LDFLAGS += $(SAN_FLAGS)
endif

# Allocator backend for the proxy's own allocations (src/zmalloc.c).
# Third-party libraries (OpenSSL, Lua, ...) keep using libc malloc.
#   make MALLOC_LIB=libc       (default)
#   make MALLOC_LIB=jemalloc   link -ljemalloc
#   make MALLOC_LIB=tcmalloc   link -ltcmalloc
# ASan/LSan intercept libc malloc and cannot inspect jemalloc/tcmalloc arenas,
# so address/leak builds force the libc backend for accurate leak detection,
# whatever MALLOC_LIB is set to. UBSan/TSan don't replace malloc and work with
# any backend.
MALLOC_LIB ?= libc
ifeq ($(filter $(MALLOC_LIB),libc jemalloc tcmalloc),)
$(error MALLOC_LIB must be one of: libc jemalloc tcmalloc)
endif
ifneq ($(filter $(SANITIZER),address leak),)
MALLOC_EFFECTIVE = libc
else
MALLOC_EFFECTIVE = $(MALLOC_LIB)
endif
ifeq ($(MALLOC_EFFECTIVE),jemalloc)
MALLOC_CFLAGS  = -DZMALLOC_LIB_JEMALLOC
MALLOC_LDFLAGS = -ljemalloc
else ifeq ($(MALLOC_EFFECTIVE),tcmalloc)
MALLOC_CFLAGS  = -DZMALLOC_LIB_TCMALLOC
MALLOC_LDFLAGS = -ltcmalloc
else
MALLOC_CFLAGS  =
MALLOC_LDFLAGS =
endif
ifneq ($(filter $(SANITIZER),address leak),)
MALLOC_CFLAGS += -DZMALLOC_FORCE_LIBC -DZMALLOC_NO_ACCOUNTING
endif
POOL_CFLAGS  += $(MALLOC_CFLAGS)
POOL_LDFLAGS += $(MALLOC_LDFLAGS)

# TLS, on both sides of the proxy: off by default (clients and backends in
# plaintext), make BUILD_TLS=yes turns it on for both (needs the OpenSSL
# headers and libraries). run-test built with it can test such a proxy.
ifneq ($(filter-out yes no,$(BUILD_TLS)),)
$(error BUILD_TLS must be yes or no)
endif
ifeq ($(BUILD_TLS),yes)
OPENSSL_PREFIX ?= $(shell brew --prefix openssl 2>/dev/null || echo /usr)
POOL_CFLAGS  += -DUSE_TLS -I$(OPENSSL_PREFIX)/include
POOL_LDFLAGS += -L$(OPENSSL_PREFIX)/lib -lssl -lcrypto
endif

POOL_TARGET = valkey-proxy
POOL_SRCS   = src/valkey-proxy.c src/config.c src/cluster.c src/resp.c \
              src/pool.c src/cmd.c src/fanout.c src/pubsub.c src/acl.c src/acl_cat.c src/client.c \
              src/hello.c src/event_loop.c src/metrics.c src/info.c src/mux.c \
              src/client_list.c src/txn.c src/proxy_config.c src/log.c src/cmdlog.c src/redirect.c \
              src/release.c src/platform_cond.c src/zmalloc.c src/tls.c
BUILD_DIR   = build

# build/release.h: git commit, dirty marker and build id (see src/release.c).
# Regenerated on every make, rewritten only when the commit or dirty marker
# changed, so only release.c recompiles.
release_hdr := $(shell sh tools/mkreleasehdr.sh $(BUILD_DIR))
POOL_CFLAGS += -I$(BUILD_DIR)
POOL_OBJS   = $(POOL_SRCS:%.c=$(BUILD_DIR)/%.o)

# Rebuild everything when the build options change (e.g. switching between
# a normal and a SANITIZER build), so objects built with different flags
# are never linked together.
BUILD_SETTINGS := SANITIZER=$(SANITIZER) MALLOC_LIB=$(MALLOC_LIB) BUILD_TLS=$(BUILD_TLS) EXTRA_CFLAGS=$(EXTRA_CFLAGS)
settings_stamp := $(shell mkdir -p $(BUILD_DIR); \
    printf '%s\n' '$(BUILD_SETTINGS)' | cmp -s - $(BUILD_DIR)/.make-settings || \
    printf '%s\n' '$(BUILD_SETTINGS)' > $(BUILD_DIR)/.make-settings)

# Print a short "CC <file>" line per step; run "make V=1" to see full commands
ifeq ($(V),1)
Q =
else
Q = @
endif

$(POOL_TARGET): $(POOL_OBJS) $(BUILD_DIR)/.make-settings
	@echo "    LINK $@"
	$(Q)$(POOL_CC) -o $@ $(POOL_OBJS) $(POOL_LDFLAGS)

# -MMD -MP tracks header dependencies, including the el_*.c files that
# event_loop.c #include's
$(BUILD_DIR)/%.o: %.c $(BUILD_DIR)/.make-settings
	@mkdir -p $(dir $@)
	@echo "    CC   $<"
	$(Q)$(POOL_CC) $(POOL_CFLAGS) -MMD -MP -c $< -o $@

-include $(POOL_OBJS:.o=.d)

# ── integration tests ────────────────────────────────────────────────────
TEST_CC     = gcc
TEST_CFLAGS = -O0 -g -Wall -Wextra -Itest -pthread
ifeq ($(BUILD_TLS),yes)
TEST_TLS_CFLAGS  = -DUSE_TLS -I$(OPENSSL_PREFIX)/include
TEST_TLS_LDFLAGS = -L$(OPENSSL_PREFIX)/lib -lssl -lcrypto
endif

TEST_SRCS = test/run-test.c test/tls_client.c test/acl/test_acl.c test/acl/acl_fixture.c test/bitmap/test_bitmap.c \
            test/blocking/test_blocking.c \
            test/general/test_general.c test/general/test_reported.c test/general/test_split_cmd.c test/general/test_client_io.c test/hash/test_hash.c \
            test/geospatial/test_geospatial.c \
            test/hyperloglog/test_hyperloglog.c \
            test/list/test_list.c \
            test/pubsub/test_pubsub.c \
            test/transaction/test_transaction.c \
            test/proxy_config/test_proxy_config.c test/proxy_config/test_multikey_payload.c \
            test/script/test_script.c \
            test/function/test_function.c \
            test/set/test_set.c \
            test/stream/test_stream.c \
            test/string/test_string.c \
            test/zset/test_zset.c \
            test/resp3/test_resp3.c \
            test/cluster_redirect/test_redirect.c \
            test/modules/bloomfilter/test_bloomfilter.c \
            test/modules/json/test_json.c \
            test/modules/search/test_search.c

TEST_OBJS = $(TEST_SRCS:%.c=$(BUILD_DIR)/%.o)

run-test: $(TEST_OBJS) $(BUILD_DIR)/.make-settings
	@echo "    LINK $@"
	$(Q)$(TEST_CC) $(TEST_CFLAGS) -o $@ $(TEST_OBJS) $(TEST_TLS_LDFLAGS)

$(TEST_OBJS): $(BUILD_DIR)/%.o: %.c $(BUILD_DIR)/.make-settings
	@mkdir -p $(dir $@)
	@echo "    CC   $<"
	$(Q)$(TEST_CC) $(TEST_CFLAGS) $(TEST_TLS_CFLAGS) -MMD -MP -c $< -o $@

-include $(TEST_OBJS:.o=.d)

# Usage: make test && ./run-test -h=<host> -p=<port>
test: run-test

# Standalone configuration/network tests; no running Valkey cluster required.
test-config:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc $(MALLOC_CFLAGS) -o $(BUILD_DIR)/test/test_config test/test_config.c src/config.c src/log.c src/zmalloc.c $(MALLOC_LDFLAGS)
	$(BUILD_DIR)/test/test_config

# Unit tests of the logging module (src/log.c), no cluster needed
test-log:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc $(MALLOC_CFLAGS) -o $(BUILD_DIR)/test/test_log test/test_log.c src/log.c src/zmalloc.c $(MALLOC_LDFLAGS)
	$(BUILD_DIR)/test/test_log

# Monotonic condition wait on each supported host OS; no cluster required.
test-platform-cond:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc $(MALLOC_CFLAGS) -o $(BUILD_DIR)/test/test_platform_cond test/test_platform_cond.c src/platform_cond.c src/zmalloc.c $(MALLOC_LDFLAGS)
	$(BUILD_DIR)/test/test_platform_cond

# Fan-out sum aggregation unit tests (src/fanout.c); no cluster required.
test-fanout-sum: $(filter-out $(BUILD_DIR)/src/valkey-proxy.o,$(POOL_OBJS)) $(BUILD_DIR)/.make-settings
	@mkdir -p $(BUILD_DIR)/test
	$(POOL_CC) $(POOL_CFLAGS) -o $(BUILD_DIR)/test/test_fanout_sum test/test_fanout_sum.c $(filter-out $(BUILD_DIR)/src/valkey-proxy.o,$(POOL_OBJS)) $(POOL_LDFLAGS)
	$(BUILD_DIR)/test/test_fanout_sum
# Unit tests of src/zmalloc.c for the active MALLOC_LIB; no cluster required.
test-zmalloc:
	@mkdir -p $(BUILD_DIR)/test
	$(TEST_CC) $(TEST_CFLAGS) -Isrc $(MALLOC_CFLAGS) -o $(BUILD_DIR)/test/test_zmalloc test/test_zmalloc.c src/zmalloc.c $(MALLOC_LDFLAGS)
	$(BUILD_DIR)/test/test_zmalloc

# Memory-leak check against a running cluster: builds a sanitizer proxy,
# runs run-test through it, stops it and prints the leak result.
#   make sanitizer-test CONF=proxy.conf [ARGS="-h=... -p=... --acl"] [SANITIZER=leak]
sanitizer-test:
	@test -n "$(CONF)" || { echo "usage: make sanitizer-test CONF=<proxy.conf> [ARGS=\"<run-test args>\"]"; exit 2; }
	$(Q)$(MAKE) --no-print-directory SANITIZER=$(or $(SANITIZER),address) MALLOC_LIB=$(MALLOC_LIB) $(POOL_TARGET) run-test
	$(Q)MALLOC_LIB="$(MALLOC_LIB)" MALLOC_EFFECTIVE="$(if $(filter $(or $(SANITIZER),address),address leak),libc,$(MALLOC_LIB))" bash tools/sanitizer-test.sh "$(CONF)" $(ARGS)

clean:
	rm -f $(POOL_TARGET) run-test
	rm -rf $(BUILD_DIR)

# ── formatting ───────────────────────────────────────────────────────────
FORMAT_SRCS = $(shell find src test -name '*.[ch]')

format:
	clang-format -i $(FORMAT_SRCS)

format-check:
	clang-format --dry-run --Werror $(FORMAT_SRCS)

.PHONY: clean test test-config test-log test-platform-cond test-fanout-sum test-zmalloc sanitizer-test format format-check
