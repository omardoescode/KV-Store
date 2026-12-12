// The controller without fault tolerance (make DISABLE_FAULT_TOLERANCE=1): it starts the nodes
// 1..KV_CP_INITIAL_NODES once (or takes the ones that run), waits until each answers, and puts
// them ACTIVE in the ring. No thread: no health probes, state changes, respawn, repair,
// anti-entropy, joins or autoscale. A node that dies stays ACTIVE in /_cp/nodes; forwards to it
// fail, so its ops fail (or, with replicas, may still reach their quorum).
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#include "cp/controller.h"
#include "cp/node_client.h"

struct controller {
  cluster *c;
  const cp_config *cfg;
  logger log;
};

static int64_t mono_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ((int64_t)ts.tv_sec * 1000) + (ts.tv_nsec / 1000000);
}

controller *controller_new(cluster *c, cp_store *store, const cp_config *cfg, logger log) {
  (void)store;
  controller *ctl = calloc(1, sizeof(*ctl));
  if (ctl) {
    *ctl = (controller){c, cfg, log};
  }
  return ctl;
}

/**
 * Wait until the nodes 1..n at addr answer their health check, for KV_CP_START_TIMEOUT_MS at most.
 * Returns 0, or -1 after printing those that did not answer.
 */
static int wait_all(const controller *ctl, char (*addr)[DRIVER_ADDR_LEN], int n) {
  bool *up = calloc((size_t)n + 1, sizeof(*up));
  if (!up) {
    return -1;
  }
  int64_t deadline = mono_ms() + ctl->cfg->start_timeout_ms;
  int left = n;
  struct timespec tick = {0, 20000000};
  while (left != 0 && mono_ms() < deadline) {
    for (int id = 1; id <= n; id++) {
      if (!up[id] && node_health(addr[id])) {
        up[id] = true;
        left--;
      }
    }
    if (left != 0) {
      nanosleep(&tick, NULL);
    }
  }
  if (left != 0) {
    (void)fprintf(stderr, "cp: nodes did not answer within %d ms:", ctl->cfg->start_timeout_ms);
    for (int id = 1; id <= n; id++) {
      if (!up[id]) {
        (void)fprintf(stderr, " node %d (%s)", id, addr[id]);
      }
    }
    (void)fprintf(stderr, "\n");
  }
  free(up);
  return left == 0 ? 0 : -1;
}

int controller_start_up(controller *ctl) {
  int n = ctl->cfg->initial_nodes;
  char (*addr)[DRIVER_ADDR_LEN] = calloc((size_t)n + 1, sizeof(*addr));
  if (!addr) {
    return -1;
  }
  int rc = 0;
  // Start every node first, then wait: they boot in parallel.
  for (int id = 1; id <= n && rc == 0; id++) {
    if (driver_spawn(id, addr[id]) != 0) {
      (void)fprintf(stderr, "cp: node %d did not start\n", id);
      rc = -1;
    }
  }
  if (rc == 0) {
    rc = wait_all(ctl, addr, n);
  }
  // Only once every node answers: /_cp/nodes lists none before.
  for (int id = 1; id <= n && rc == 0; id++) {
    rc = cluster_put_node(ctl->c, id, addr[id], (node_sm){NODE_ACTIVE, 0, false}, true);
  }
  free(addr);
  if (rc == 0) {
    ctl->log.log(ctl->log.ctx, LOG_INFO, "start: %d nodes, no fault tolerance", n);
  }
  return rc;
}

void controller_tick(controller *ctl) { (void)ctl; }

int controller_run(controller *ctl) {
  (void)ctl;
  return 0;
}

void controller_free(controller *ctl) { free(ctl); }
