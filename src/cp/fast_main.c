// cp of the FAST build (make FAST=1): a stateless proxy for benchmarks. It starts
// KV_CP_INITIAL_NODES nodes with the driver once, waits until each answers, then sends each
// /<key> request to node key_position(key) % count over keep-alive connections and relays the
// answer as it is. Not here: replication (N = 1 whatever KV_CP_REPLICAS), quorums, clocks,
// per-key order, health probes, respawn, migration, autoscale, the cp database and the request
// log. A node that dies stays dead; its keys answer 503.
#include <inttypes.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "config/config.h"
#include "cp/driver.h"
#include "cp/fwd.h"
#include "cp/hclient.h"
#include "http/http.h"
#include "keypos/keypos.h"
#include "log/async_log.h"

enum {
  // A node gets this long to answer its first health check.
  START_TIMEOUT_MS = 30000,
  HEALTH_TIMEOUT_MS = 500,
};

static struct {
  size_t count;
  char (*addr)[DRIVER_ADDR_LEN];
  int timeout_ms;
  // The body of GET /_cp/nodes, fixed at start.
  char *nodes_json;
  size_t nodes_json_len;
} proxy;

static sem_t server_stopping;

/** Wait for SIGTERM or SIGINT, then stop the server; a second one exits at once. */
static void *wait_for_signal(void *arg) {
  pthread_setname_np(pthread_self(), "cp-signal");
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGTERM);
  sigaddset(&set, SIGINT);
  int sig = 0;
  sigwait(&set, &sig);
  http_server_stop(arg);
  sem_post(&server_stopping);
  sigwait(&set, &sig);
  _exit(1);
}

/** Relay the answer of the node to the client of d. */
static void on_answer(void *ctx, const fwd_result *res) {
  http_deferred *d = ctx;
  if (res->status < 0) {
    static const char message[] = "node unavailable\n";
    http_header retry = {HTTP_STR("retry-after"), HTTP_STR("1")};
    http_resume(d, 503, &retry, 1, message, sizeof(message) - 1);
    return;
  }
  // Only a GET that found its key answers 200 with a body, {"value": ...}.
  http_header json = {HTTP_STR("content-type"), HTTP_STR("application/json")};
  bool is_json = (bool)(res->status == 200 && res->len != 0);
  http_resume(d, res->status, is_json ? &json : NULL, is_json ? 1 : 0, res->body, res->len);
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
  const char *addr = proxy.addr[key_position(key.ptr, key.len) % proxy.count];
  http_str body = http_req_body(r);
  fwd_req req = {method, path, NULL, body.ptr, body.len, proxy.timeout_ms};
  // fwd_send copies the request and calls back only after it returns.
  fwd_send(addr, &req, on_answer, http_defer(w));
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

/** GET /_cp/nodes: the nodes, all ACTIVE, in the format of the default build. */
static void nodes_handler(http_response *w, const http_request *r, void *arg) {
  (void)r;
  (void)arg;
  http_set_header(w, HTTP_STR("content-type"), HTTP_STR("application/json"));
  http_write(w, 200, proxy.nodes_json, proxy.nodes_json_len);
}

/** Fill proxy.nodes_json from proxy.addr. Returns 0 or -1. */
static int build_nodes_json(void) {
  size_t cap = 32 + (proxy.count * (DRIVER_ADDR_LEN + 64));
  char *out = malloc(cap);
  if (!out) {
    return -1;
  }
  size_t len = 0;
  len += (size_t)snprintf(out, cap, "{\"nodes\":[");
  for (size_t i = 0; i != proxy.count; i++) {
    len += (size_t)snprintf(out + len, cap - len,
                            "%s{\"id\":%zu,\"addr\":\"%s\",\"state\":\"ACTIVE\",\"in_ring\":true}",
                            i ? "," : "", i + 1, proxy.addr[i]);
  }
  len += (size_t)snprintf(out + len, cap - len, "]}");
  proxy.nodes_json = out;
  proxy.nodes_json_len = len;
  return 0;
}

static int64_t now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ((int64_t)ts.tv_sec * 1000) + (ts.tv_nsec / 1000000);
}

/** Wait until the node at addr answers its health check. Returns 0, or -1 after the timeout. */
static int wait_healthy(const char *addr) {
  int64_t deadline = now_ms() + START_TIMEOUT_MS;
  hclient_req req = {"GET", "/_internal/health", NULL, NULL, 0, HEALTH_TIMEOUT_MS};
  struct timespec tick = {0, 20000000};
  while (now_ms() < deadline) {
    hclient_resp resp;
    if (hclient_do(addr, &req, &resp) == 0) {
      free(resp.body);
      if (resp.status == 200) {
        return 0;
      }
    }
    nanosleep(&tick, NULL);
  }
  return -1;
}

/** Start the nodes 1..cfg->initial_nodes, or take the running ones, and wait for them. */
static int start_nodes(const cp_config *cfg, logger log) {
  proxy.count = (size_t)cfg->initial_nodes;
  proxy.addr = calloc(proxy.count, sizeof(*proxy.addr));
  if (!proxy.addr) {
    return -1;
  }
  for (size_t i = 0; i != proxy.count; i++) {
    if (driver_spawn((int)i + 1, proxy.addr[i]) != 0) {
      log.log(log.ctx, LOG_ERROR, "fast: node %zu did not start", i + 1);
      return -1;
    }
  }
  for (size_t i = 0; i != proxy.count; i++) {
    if (wait_healthy(proxy.addr[i]) != 0) {
      log.log(log.ctx, LOG_ERROR, "fast: node %zu at %s does not answer", i + 1, proxy.addr[i]);
      return -1;
    }
  }
  return build_nodes_json();
}

/** Run the FAST cp as configured by KV_CP_* env vars until SIGTERM or SIGINT. */
int main(void) {
  cp_config cfg;
  if (cp_config_load(&cfg) != 0) {
    return 1;
  }
  int threads = cfg.threads ? cfg.threads : http_default_threads();
  sigset_t stop_signals;
  sigemptyset(&stop_signals);
  sigaddset(&stop_signals, SIGTERM);
  sigaddset(&stop_signals, SIGINT);
  pthread_sigmask(SIG_BLOCK, &stop_signals, NULL);

  FILE *log_file = strcmp(cfg.log_path, "-") == 0 ? stdout : fopen(cfg.log_path, "a");
  if (!log_file) {
    perror(cfg.log_path);
    return 1;
  }
  // The FAST build links log/sync_log.c: no log thread.
  async_log *alog = async_log_new(log_file, 1);
  if (!alog) {
    return 1;
  }
  logger log = async_log_logger(alog);
  int status = 1;
  http_server *server = NULL;
  if (cfg.replicas != 1) {
    log.log(log.ctx, LOG_WARN, "fast: KV_CP_REPLICAS=%d ignored: one replica per key",
            cfg.replicas);
  }
  if (driver_init(&cfg, log) != 0 || start_nodes(&cfg, log) != 0) {
    goto out;
  }
  proxy.timeout_ms = cfg.forward_timeout_ms;
  server = http_server_new();
  http_handle(server, HTTP_GET, "/{key}", get_handler, NULL);
  http_handle(server, HTTP_POST, "/{key}", post_handler, NULL);
  http_handle(server, HTTP_DELETE, "/{key}", delete_handler, NULL);
  http_handle(server, HTTP_GET, "/_cp/nodes", nodes_handler, NULL);
  http_on_worker_exit(server, fwd_thread_free);
  const char *pin = getenv("KV_CP_PIN_CPUS");
  http_pin_threads(server, (bool)(pin != NULL && strcmp(pin, "1") == 0));
  pthread_t signal_thread;
  if (sem_init(&server_stopping, 0, 0) != 0 ||
      pthread_create(&signal_thread, NULL, wait_for_signal, server) != 0) {
    goto out;
  }
  log.log(log.ctx, LOG_INFO, "fast: %zu nodes, key_position %% %zu", proxy.count, proxy.count);
  printf("cp (FAST) listening on http://%s with %d threads\n", cfg.listen_addr, threads);
  (void)fflush(stdout);
  if (http_listen_and_serve(server, cfg.listen_addr, threads) == 0) {
    status = 0;
  } else {
    perror("http_listen_and_serve");
    (void)kill(getpid(), SIGTERM);
  }
  (void)pthread_detach(signal_thread);
  while (sem_wait(&server_stopping) != 0) {
  }

out:
  if (server) {
    http_server_free(server);
  }
  free(proxy.nodes_json);
  free(proxy.addr);
  async_log_close(alog);
  if (log_file != stdout) {
    (void)fclose(log_file);
  }
  return status;
}
