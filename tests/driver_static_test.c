#include <assert.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

#include "cp/driver.h"
#include "cp/node_client.h"

static void no_log(void *ctx, log_level level, const char *fmt, ...) {
  (void)ctx;
  (void)level;
  (void)fmt;
}

static const logger quiet = {no_log, NULL};

// node_health of the nodes: "127.0.0.1:7002" answers once asked late_calls times; down never.
static const char *down;
static int late_calls;
static int health_calls;

bool node_health(const char *addr) {
  health_calls++;
  if (down && strcmp(addr, down) == 0) {
    return false;
  }
  return strcmp(addr, "127.0.0.1:7002") != 0 || health_calls > late_calls;
}

static void health(const char *down_addr, int late) {
  down = down_addr;
  late_calls = late;
  health_calls = 0;
}

static int init_with(const char *nodes) {
  cp_config cfg = {.nodes = nodes};
  return driver_init(&cfg, quiet);
}

static void test_spawn_gives_the_numeric_address_of_each_entry(void) {
  assert(init_with("localhost:7001,10.0.0.2:7002") == 0);
  char addr[DRIVER_ADDR_LEN];
  assert(driver_spawn(1, addr) == 0);
  assert(strcmp(addr, "127.0.0.1:7001") == 0);
  assert(driver_spawn(2, addr) == 0);
  assert(strcmp(addr, "10.0.0.2:7002") == 0);
  printf("  test_spawn_gives_the_numeric_address_of_each_entry OK\n");
}

static void test_spawn_out_of_range_fails(void) {
  assert(init_with("127.0.0.1:7001,127.0.0.1:7002") == 0);
  char addr[DRIVER_ADDR_LEN];
  assert(driver_spawn(0, addr) == -1);
  assert(driver_spawn(3, addr) == -1);
  printf("  test_spawn_out_of_range_fails OK\n");
}

static void test_list_gives_every_entry(void) {
  assert(init_with("127.0.0.1:7001,localhost:7002,127.0.0.1:7003") == 0);
  driver_node out[8];
  assert(driver_list(out, 8) == 3);
  assert(out[0].id == 1 && strcmp(out[0].addr, "127.0.0.1:7001") == 0);
  assert(out[1].id == 2 && strcmp(out[1].addr, "127.0.0.1:7002") == 0);
  assert(out[2].id == 3 && strcmp(out[2].addr, "127.0.0.1:7003") == 0);
  assert(driver_list(out, 2) == 2);
  printf("  test_list_gives_every_entry OK\n");
}

static void test_bad_lists_are_rejected(void) {
  assert(init_with(NULL) == -1);
  assert(init_with("") == -1);
  assert(init_with("127.0.0.1:7001,,127.0.0.1:7002") == -1);
  assert(init_with("127.0.0.1:7001,") == -1);
  assert(init_with(",127.0.0.1:7001") == -1);
  assert(init_with("127.0.0.1") == -1);
  assert(init_with("127.0.0.1:") == -1);
  assert(init_with(":7001") == -1);
  assert(init_with("127.0.0.1:http") == -1);
  assert(init_with("127.0.0.1:0") == -1);
  assert(init_with("127.0.0.1:65536") == -1);
  assert(init_with("127.0.0.1:7001x") == -1);
  assert(init_with("no-such-host.invalid:7001") == -1);
  assert(init_with("a-very-long-host-name-that-does-not-fit-in-the-address-buffer-of-a-node."
                   "example.invalid:7001") == -1);
  printf("  test_bad_lists_are_rejected OK\n");
}

static void test_duplicates_are_rejected(void) {
  assert(init_with("127.0.0.1:7001,127.0.0.1:7001") == -1);
  // The same node by name and by address.
  assert(init_with("localhost:7001,127.0.0.1:7001") == -1);
  assert(init_with("127.0.0.1:7001,127.0.0.1:7002") == 0);
  printf("  test_duplicates_are_rejected OK\n");
}

static void test_more_than_the_max_node_count_is_rejected(void) {
  static char list[1025 * 16];
  size_t len = 0;
  for (int i = 1; i <= 1025; i++) {
    len += (size_t)snprintf(list + len, sizeof(list) - len, "%s127.0.0.1:%d", i > 1 ? "," : "",
                            10000 + i);
  }
  assert(init_with(list) == -1);
  // Drop the last entry: 1024 nodes fit.
  *strrchr(list, ',') = '\0';
  assert(init_with(list) == 0);
  driver_node out[1];
  assert(driver_list(out, 1) == 1);
  printf("  test_more_than_the_max_node_count_is_rejected OK\n");
}

static void test_a_failed_init_leaves_no_nodes(void) {
  assert(init_with("127.0.0.1:7001") == 0);
  assert(init_with("127.0.0.1:7001,bad") == -1);
  char addr[DRIVER_ADDR_LEN];
  assert(driver_spawn(1, addr) == -1);
  driver_node out[4];
  assert(driver_list(out, 4) == 0);
  printf("  test_a_failed_init_leaves_no_nodes OK\n");
}

static void test_stop_and_fault_point_do_nothing(void) {
  assert(init_with("127.0.0.1:7001") == 0);
  assert(driver_stop(1) == 0);
  driver_fault_point("SPAWN", 1);
  char addr[DRIVER_ADDR_LEN];
  assert(driver_spawn(1, addr) == 0);
  assert(strcmp(addr, "127.0.0.1:7001") == 0);
  driver_node out[4];
  assert(driver_list(out, 4) == 1);
  printf("  test_stop_and_fault_point_do_nothing OK\n");
}

static void test_init_waits_until_every_initial_node_answers(void) {
  health(NULL, 3);
  cp_config cfg = {
      .nodes = "127.0.0.1:7001,127.0.0.1:7002", .initial_nodes = 2, .start_timeout_ms = 5000};
  assert(driver_init(&cfg, quiet) == 0);
  assert(health_calls > 3);
  printf("  test_init_waits_until_every_initial_node_answers OK\n");
}

static void test_init_fails_when_an_initial_node_does_not_answer_in_time(void) {
  health("127.0.0.1:7002", 0);
  cp_config cfg = {
      .nodes = "127.0.0.1:7001,127.0.0.1:7002", .initial_nodes = 2, .start_timeout_ms = 300};
  assert(driver_init(&cfg, quiet) == -1);
  driver_node out[4];
  assert(driver_list(out, 4) == 0);
  // Only the initial nodes must answer.
  cfg.initial_nodes = 1;
  health("127.0.0.1:7002", 0);
  assert(driver_init(&cfg, quiet) == 0);
  printf("  test_init_fails_when_an_initial_node_does_not_answer_in_time OK\n");
}

int main(void) {
  printf("driver_static tests:\n");
  test_spawn_gives_the_numeric_address_of_each_entry();
  test_spawn_out_of_range_fails();
  test_list_gives_every_entry();
  test_bad_lists_are_rejected();
  test_duplicates_are_rejected();
  test_more_than_the_max_node_count_is_rejected();
  test_a_failed_init_leaves_no_nodes();
  test_stop_and_fault_point_do_nothing();
  test_init_waits_until_every_initial_node_answers();
  test_init_fails_when_an_initial_node_does_not_answer_in_time();
  printf("all driver_static tests passed\n");
  return 0;
}
