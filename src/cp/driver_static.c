// Node driver for nodes that already run, on any host: KV_CP_NODES="host:port,..." lists them,
// node id i is entry i. cp starts and stops nothing: spawn only gives the address of the entry
// (so a respawn of a dead node retries the same address), stop does nothing, and list gives every
// entry, so a cp without state adopts them all. driver_init waits until the nodes
// 1..KV_CP_INITIAL_NODES answer their health check, for KV_CP_START_TIMEOUT_MS at most, and fails
// naming those that did not: cp serves no key before its nodes run.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "cp/cluster.h"
#include "cp/driver.h"
#include "cp/node_client.h"
#include "cp/resolve.h"

static driver_node *nodes;
static int count;

/** Check that port is a decimal number in [1, 65535]. */
static bool valid_port(const char *port) {
  long n = 0;
  if (!*port) {
    return false;
  }
  for (const char *p = port; *p; p++) {
    if (*p < '0' || *p > '9') {
      return false;
    }
    n = (n * 10) + (*p - '0');
    if (n > 65535) {
      return false;
    }
  }
  return n != 0;
}

/** Resolve the entry of len bytes at entry to node i. Returns 0, or -1 after printing why. */
static int parse_entry(const char *entry, size_t len, int i) {
  char host_port[DRIVER_ADDR_LEN];
  if (len == 0 || len >= sizeof(host_port)) {
    (void)fprintf(stderr, "driver: KV_CP_NODES entry %d is empty or too long\n", i + 1);
    return -1;
  }
  memcpy(host_port, entry, len);
  host_port[len] = '\0';
  const char *colon = strrchr(host_port, ':');
  if (!colon || !valid_port(colon + 1) || resolve_addr(host_port, nodes[i].addr) != 0) {
    (void)fprintf(stderr, "driver: KV_CP_NODES entry %d \"%s\" is not a host:port that resolves\n",
                  i + 1, host_port);
    return -1;
  }
  for (int j = 0; j != i; j++) {
    if (strcmp(nodes[j].addr, nodes[i].addr) == 0) {
      (void)fprintf(stderr, "driver: KV_CP_NODES entries %d and %d are both %s\n", j + 1, i + 1,
                    nodes[i].addr);
      return -1;
    }
  }
  nodes[i].id = i + 1;
  return 0;
}

static int64_t mono_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ((int64_t)ts.tv_sec * 1000) + (ts.tv_nsec / 1000000);
}

/**
 * Wait until the first cfg->initial_nodes nodes (at most count) answer their health check, for
 * cfg->start_timeout_ms at most. Returns 0, or -1 after printing the nodes that did not answer.
 */
static int wait_initial(const cp_config *cfg, int count_listed, logger log) {
  int n = cfg->initial_nodes < count_listed ? cfg->initial_nodes : count_listed;
  int timeout_ms = cfg->start_timeout_ms;
  bool *up = calloc((size_t)n + 1, sizeof(*up));
  if (!up) {
    return -1;
  }
  int64_t deadline = mono_ms() + timeout_ms;
  int left = n;
  bool told = false;
  struct timespec tick = {0, 100000000};
  for (;;) {
    for (int i = 0; i != n; i++) {
      if (!up[i] && node_health(nodes[i].addr)) {
        up[i] = true;
        left--;
      }
    }
    if (left == 0 || mono_ms() >= deadline) {
      break;
    }
    if (!told) {
      log.log(log.ctx, LOG_INFO, "driver: waiting for %d of %d KV_CP_NODES to answer", left, n);
      told = true;
    }
    nanosleep(&tick, NULL);
  }
  if (left != 0) {
    (void)fprintf(stderr, "driver: KV_CP_NODES did not answer within %d ms:", timeout_ms);
    for (int i = 0; i != n; i++) {
      if (!up[i]) {
        (void)fprintf(stderr, " node %d (%s)", i + 1, nodes[i].addr);
      }
    }
    (void)fprintf(stderr, "\n");
  }
  free(up);
  return left == 0 ? 0 : -1;
}

int driver_init(const cp_config *cfg, logger log) {
  free(nodes);
  nodes = NULL;
  count = 0;
  if (!cfg->nodes || !*cfg->nodes) {
    (void)fprintf(stderr, "driver: KV_CP_NODES is required by the static driver\n");
    return -1;
  }
  int n = 1;
  for (const char *p = cfg->nodes; *p; p++) {
    n += *p == ',';
  }
  if (n > CLUSTER_MAX_NODES) {
    (void)fprintf(stderr, "driver: KV_CP_NODES has %d entries, at most %d\n", n, CLUSTER_MAX_NODES);
    return -1;
  }
  nodes = calloc((size_t)n, sizeof(*nodes));
  if (!nodes) {
    return -1;
  }
  const char *entry = cfg->nodes;
  for (int i = 0; i != n; i++) {
    const char *end = strchr(entry, ',');
    size_t len = end ? (size_t)(end - entry) : strlen(entry);
    if (parse_entry(entry, len, i) != 0) {
      free(nodes);
      nodes = NULL;
      return -1;
    }
    entry += len + 1;
  }
  if (wait_initial(cfg, n, log) != 0) {
    free(nodes);
    nodes = NULL;
    return -1;
  }
  count = n;
  return 0;
}

int driver_spawn(int id, char addr[DRIVER_ADDR_LEN]) {
  if (id < 1 || id > count) {
    return -1;
  }
  memcpy(addr, nodes[id - 1].addr, DRIVER_ADDR_LEN);
  return 0;
}

int driver_stop(int id) {
  (void)id;
  return 0;
}

int driver_list(driver_node *out, size_t max) {
  size_t n = (size_t)count < max ? (size_t)count : max;
  if (n != 0) {
    memcpy(out, nodes, n * sizeof(*out));
  }
  return (int)n;
}

void driver_fault_point(const char *phase, int target) {
  (void)phase;
  (void)target;
}
