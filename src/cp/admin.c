// The /_cp admin endpoints of cp, read from the cluster; the same for every build.
#include "cp/admin.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "config/features.h"
#include "json/json.h"

static struct {
  cluster *c;
  const cp_config *cfg;
  atomic_bool started;
} admin;

void cp_admin_started(void) { atomic_store(&admin.started, true); }

/**
 * GET /_cp/health: 200 "ok" once cp started and nodes 1..KV_CP_INITIAL_NODES are ACTIVE, else 503.
 * Without fault tolerance nodes stay ACTIVE: it tells that cp started with every node answering.
 */
static void health_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  bool ok = atomic_load(&admin.started);
  cluster_view *v = ok ? malloc(sizeof(*v)) : NULL;
  if (v) {
    cluster_snapshot(admin.c, v);
    for (int id = 1; ok && id <= admin.cfg->initial_nodes; id++) {
      ok = (bool)(v->nodes[id].exists && v->nodes[id].sm.state == NODE_ACTIVE);
    }
    free(v);
  } else {
    ok = false;
  }
  if (ok) {
    static const char body[] = "ok\n";
    http_write(w, 200, body, sizeof(body) - 1);
    return;
  }
  static const char body[] = "not ready\n";
  http_set_header(w, HTTP_STR("retry-after"), HTTP_STR("1"));
  http_write(w, 503, body, sizeof(body) - 1);
}

static void write_json(http_response *w, int status, json_node *root) {
  size_t len = 0;
  char *bytes = root ? json_to_bytes(root, &len) : NULL;
  if (!bytes) {
    http_write(w, 500, NULL, 0);
    return;
  }
  http_set_header(w, HTTP_STR("content-type"), HTTP_STR("application/json"));
  http_write(w, status, bytes, len);
  free(bytes);
}

static void nodes_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  cluster_view *v = malloc(sizeof(*v));
  if (!v) {
    http_write(w, 500, NULL, 0);
    return;
  }
  cluster_snapshot(admin.c, v);
  json_builder *b = json_builder_new();
  json_node *root = json_new_obj(b);
  json_node *arr = json_new_arr(b);
  bool ok = json_put(b, root, "nodes", arr);
  for (int id = 1; ok && id <= CLUSTER_MAX_NODES; id++) {
    const cluster_node *n = &v->nodes[id];
    if (!n->exists) {
      continue;
    }
    json_node *item = json_new_obj(b);
    const char *state = node_state_name(n->sm.state);
    ok = (bool)(json_put(b, item, "id", json_new_int(b, id)) &&
                json_put(b, item, "addr", json_new_str(b, n->addr, strlen(n->addr))) &&
                json_put(b, item, "state", json_new_str(b, state, strlen(state))) &&
                json_put(b, item, "in_ring", json_new_bool(b, n->in_ring)) && json_push(arr, item));
  }
  free(v);
  write_json(w, 200, ok ? root : NULL);
  json_builder_free(b);
}

static void ring_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  cluster_view *v = malloc(sizeof(*v));
  if (!v) {
    http_write(w, 500, NULL, 0);
    return;
  }
  cluster_snapshot(admin.c, v);
  json_builder *b = json_builder_new();
  json_node *root = json_new_obj(b);
  json_node *arr = json_new_arr(b);
  bool ok = true;
  for (int id = 1; ok && id <= CLUSTER_MAX_NODES; id++) {
    if (v->nodes[id].exists && v->nodes[id].in_ring) {
      ok = json_push(arr, json_new_int(b, id));
    }
  }
  free(v);
  ok = (bool)(ok && json_put(b, root, "nodes", arr) &&
              json_put(b, root, "vnodes", json_new_int(b, admin.cfg->vnodes)) &&
              json_put(b, root, "replicas", json_new_int(b, admin.cfg->replicas)));
  write_json(w, 200, ok ? root : NULL);
  json_builder_free(b);
}

static void migration_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  cluster_view *v = malloc(sizeof(*v));
  if (!v) {
    http_write(w, 500, NULL, 0);
    return;
  }
  cluster_snapshot(admin.c, v);
  mig_phase phase = v->phase;
  int target = v->target;
  free(v);
  json_builder *b = json_builder_new();
  json_node *root = json_new_obj(b);
  const char *name = mig_phase_name(phase);
  bool ok =
      (bool)(json_put(b, root, "phase", json_new_str(b, name, strlen(name))) &&
             json_put(b, root, "target", target ? json_new_int(b, target) : json_new_null(b)));
  write_json(w, 200, ok ? root : NULL);
  json_builder_free(b);
}

/** POST /_cp/nodes: ask the controller to add one node; 409 at KV_CP_MAX_NODES. */
static void add_node_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  if (!KV_CONSISTENCY || !KV_FAULT_TOLERANCE) {
    static const char message[] = "this build cannot add nodes: needs consistency and fault "
                                  "tolerance\n";
    http_write(w, 409, message, sizeof(message) - 1);
    return;
  }
  if (!cluster_request_add(admin.c)) {
    static const char message[] = "KV_CP_MAX_NODES reached\n";
    http_write(w, 409, message, sizeof(message) - 1);
    return;
  }
  static const char body[] = "{\"queued\":true}";
  http_set_header(w, HTTP_STR("content-type"), HTTP_STR("application/json"));
  http_write(w, 202, body, sizeof(body) - 1);
}

void cp_admin_register(http_server *server, cluster *c, const cp_config *cfg) {
  admin.c = c;
  admin.cfg = cfg;
  http_handle(server, HTTP_GET, "/_cp/health", health_handler, NULL);
  http_handle(server, HTTP_GET, "/_cp/nodes", nodes_handler, NULL);
  http_handle(server, HTTP_POST, "/_cp/nodes", add_node_handler, NULL);
  if (KV_CONSISTENCY) {
    // Without consistency keys go by key_position % node count: there is no ring to show.
    http_handle(server, HTTP_GET, "/_cp/ring", ring_handler, NULL);
  }
  http_handle(server, HTTP_GET, "/_cp/migration", migration_handler, NULL);
}
