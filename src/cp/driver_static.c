// Node driver for nodes that already run, on any host: KV_CP_NODES="host:port,..." lists them,
// node id i is entry i. cp starts and stops nothing: spawn only gives the address of the entry
// (so a respawn of a dead node retries the same address), stop does nothing, and list gives every
// entry, so a cp without state adopts them all.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cp/cluster.h"
#include "cp/driver.h"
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

int driver_init(const cp_config *cfg, logger log) {
  (void)log;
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
