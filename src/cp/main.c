#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "config/config.h"
#include "config/features.h"
#include "cp/admin.h"
#include "cp/cluster.h"
#include "cp/controller.h"
#include "cp/driver.h"
#include "cp/node_client.h"
#include "cp/router.h"
#include "cp/store.h"
#include "http/http.h"
#include "log/async_log.h"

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

/** What the start-up thread needs, and what it leaves. */
typedef struct {
  const cp_config *cfg;
  cluster *c;
  cp_store *store;
  logger log;
  controller *ctl;
  atomic_bool done;
  atomic_bool failed;
} start_up;

/**
 * Start the driver and the controller while the server already answers: /<key> and /_cp/health
 * answer 503 until the nodes run. On failure stop cp (exit status 1).
 */
static void *run_start_up(void *arg) {
  start_up *s = arg;
  pthread_setname_np(pthread_self(), "cp-start");
  bool ok = driver_init(s->cfg, s->log) == 0;
  if (ok) {
    s->ctl = controller_new(s->c, s->store, s->cfg, s->log);
    ok = (bool)(s->ctl != NULL && controller_start_up(s->ctl) == 0 && controller_run(s->ctl) == 0);
  }
  if (ok) {
    cp_admin_started();
  } else {
    atomic_store(&s->failed, true);
    (void)kill(getpid(), SIGTERM);
  }
  atomic_store(&s->done, true);
  return NULL;
}

/**
 * Run the control plane as configured by KV_CP_* env vars until SIGTERM or SIGINT. The build flags
 * pick the router (router.h), the controller (controller.h) and the log; without fault tolerance
 * there is no cp database and the cluster lives in memory.
 */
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
  // One ring per event loop, plus the controller, the start-up and the main thread (async_log.c;
  // sync_log.c of a build without logging has no rings).
  async_log *alog = async_log_new(log_file, (size_t)threads + 3);
  if (!alog) {
    return 1;
  }
  logger log = async_log_logger(alog);
  int status = 1;
  cp_store *store = KV_FAULT_TOLERANCE ? cp_store_open(cfg.db_path) : NULL;
  cluster *c = store || !KV_FAULT_TOLERANCE ? cluster_new(&cfg, store, log) : NULL;
  http_server *server = NULL;
  start_up s = {.cfg = &cfg, .c = c, .store = store, .log = log};
  bool start_thread = false;
  pthread_t start_up_thread;
  if (!c) {
    goto out;
  }
  node_client_init(&cfg);
  server = http_server_new();
  cp_router_register(server, c, &cfg, &log);
  cp_admin_register(server, c, &cfg);
  const char *pin = getenv("KV_CP_PIN_CPUS");
  http_pin_threads(server, (bool)(pin != NULL && strcmp(pin, "1") == 0));
  pthread_t signal_thread;
  if (sem_init(&server_stopping, 0, 0) != 0 ||
      pthread_create(&signal_thread, NULL, wait_for_signal, server) != 0) {
    goto out;
  }
  start_thread = pthread_create(&start_up_thread, NULL, run_start_up, &s) == 0;
  if (!start_thread) {
    (void)kill(getpid(), SIGTERM);
  }
  printf("cp listening on http://%s with %d threads\n", cfg.listen_addr, threads);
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
  if (start_thread && !atomic_load(&s.done)) {
    // Stopped while the nodes start: the start-up thread may wait for a node for long.
    (void)fprintf(stderr, "cp: stopped before its nodes were ready\n");
    async_log_close(alog);
    _exit(1);
  }
  if (start_thread) {
    (void)pthread_join(start_up_thread, NULL);
  }
  if (atomic_load(&s.failed)) {
    status = 1;
  }

out:
  controller_free(s.ctl);
  if (server) {
    http_server_free(server);
  }
  cp_router_free();
  cluster_free(c);
  cp_store_close(store);
  async_log_close(alog);
  if (log_file != stdout) {
    (void)fclose(log_file);
  }
  return status;
}
