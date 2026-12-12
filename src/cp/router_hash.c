// The cp router without consistency (make DISABLE_CONSISTENCY=1): a stateless proxy. Each /<key>
// request goes to node key_position(key) % KV_CP_INITIAL_NODES + 1 over keep-alive connections,
// and its answer is relayed as it is. One replica per key (KV_CP_REPLICAS is ignored), no
// quorums, clocks or per-key order. While that node does not take writes (DEAD, or not started),
// its keys answer 503; the other keys are served.
#include "cp/router.h"

#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "config/features.h"
#include "cp/fwd.h"
#include "keypos/keypos.h"

static struct {
  cluster *c;
  size_t count;
  int timeout_ms;
  logger *log;
} proxy;

static const char unavailable[] = "node unavailable\n";

/** Relay the answer of the node to the client of d. */
static void relay(http_deferred *d, const fwd_result *res) {
  if (res->status < 0) {
    http_header retry = {HTTP_STR("retry-after"), HTTP_STR("1")};
    http_resume(d, 503, &retry, 1, unavailable, sizeof(unavailable) - 1);
    return;
  }
  // Only a GET that found its key answers 200 with a body, {"value": ...}.
  http_header json = {HTTP_STR("content-type"), HTTP_STR("application/json")};
  bool is_json = (bool)(res->status == 200 && res->len != 0);
  http_resume(d, res->status, is_json ? &json : NULL, is_json ? 1 : 0, res->body, res->len);
}

static void on_answer(void *ctx, const fwd_result *res) { relay(ctx, res); }

/** A request whose answer is logged (builds with logging). */
typedef struct {
  http_deferred *d;
  const char *method;
  char path[];
} logged;

static void on_answer_logged(void *ctx, const fwd_result *res) {
  logged *l = ctx;
  relay(l->d, res);
  proxy.log->log(proxy.log->ctx, LOG_INFO, "%s %s %d", l->method, l->path,
                 res->status < 0 ? 503 : res->status);
  free(l);
}

/** Forward the request to the node of its key. The node checks the key and the body. */
static void forward(http_response *w, const http_request *r, const char *method) {
  http_str key = http_req_param(r, HTTP_STR("key"));
  char stack[512];
  size_t cap = (key.len * 3) + 2;
  char *path = cap <= sizeof(stack) ? stack : malloc(cap);
  if (!path) {
    http_write(w, 500, NULL, 0);
    return;
  }
  path[0] = '/';
  path[1 + http_percent_encode(path + 1, key.ptr, key.len)] = '\0';
  int id = (int)(key_position(key.ptr, key.len) % proxy.count) + 1;
  const char *addr = cluster_route(proxy.c, id);
  if (!addr) {
    http_set_header(w, HTTP_STR("retry-after"), HTTP_STR("1"));
    http_write(w, 503, unavailable, sizeof(unavailable) - 1);
  } else {
    http_str body = http_req_body(r);
    fwd_req req = {method, path, NULL, body.ptr, body.len, proxy.timeout_ms};
    logged *l = KV_LOGGING ? malloc(sizeof(*l) + strlen(path) + 1) : NULL;
    // fwd_send copies the request and calls back only after it returns.
    if (l) {
      l->d = http_defer(w);
      l->method = method;
      memcpy(l->path, path, strlen(path) + 1);
      fwd_send(addr, &req, on_answer_logged, l);
    } else {
      fwd_send(addr, &req, on_answer, http_defer(w));
    }
  }
  if (path != stack) {
    free(path);
  }
}

static void get_handler(http_response *w, const http_request *r, void *arg) {
  (void)arg;
  forward(w, r, "GET");
}

static void post_handler(http_response *w, const http_request *r, void *arg) {
  (void)arg;
  forward(w, r, "POST");
}

static void delete_handler(http_response *w, const http_request *r, void *arg) {
  (void)arg;
  forward(w, r, "DELETE");
}

void cp_router_register(http_server *server, cluster *c, const cp_config *cfg, logger *log) {
  proxy.c = c;
  proxy.count = (size_t)cfg->initial_nodes;
  proxy.timeout_ms = cfg->forward_timeout_ms;
  proxy.log = log;
  if (cfg->replicas != 1) {
    log->log(log->ctx, LOG_WARN, "router: KV_CP_REPLICAS=%d ignored: one replica per key",
             cfg->replicas);
  }
  log->log(log->ctx, LOG_INFO, "router: key_position %% %zu", proxy.count);
  http_handle(server, HTTP_GET, "/{key}", get_handler, NULL);
  http_handle(server, HTTP_POST, "/{key}", post_handler, NULL);
  http_handle(server, HTTP_DELETE, "/{key}", delete_handler, NULL);
  http_on_worker_exit(server, fwd_thread_free);
}

void cp_router_free(void) {}
