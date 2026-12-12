// The async_log of a build without logging (make DISABLE_LOGGING=1): no writer thread and no
// rings. Each line is written and flushed at once, so the call blocks on IO. That build logs no
// requests, only rare lines (start-up, store errors), so this costs nothing on the hot path.
#include <pthread.h>
#include <stdarg.h>
#include <stdlib.h>
#include <time.h>

#include "log/async_log.h"

struct async_log {
  FILE *out;
  pthread_mutex_t mu;
};

static const char *const level_names[] = {
    [LOG_DEBUG] = "DEBUG",
    [LOG_INFO] = "INFO",
    [LOG_WARN] = "WARN",
    [LOG_ERROR] = "ERROR",
};

/** Write one line, in the format of async_log, and flush it. */
static void sync_log_write(void *ctx, log_level level, const char *fmt, ...) {
  async_log *l = ctx;
  struct timespec when;
  (void)clock_gettime(CLOCK_REALTIME, &when);
  struct tm local;
  char stamp[32] = "";
  if (localtime_r(&when.tv_sec, &local) == NULL ||
      strftime(stamp, sizeof(stamp), "%Y-%m-%dT%H:%M:%S", &local) == 0) {
    stamp[0] = '\0';
  }
  va_list ap;
  va_start(ap, fmt);
  pthread_mutex_lock(&l->mu);
  (void)fprintf(l->out, "%s.%03ld %s ", stamp, when.tv_nsec / 1000000L, level_names[level]);
  (void)vfprintf(l->out, fmt, ap);
  (void)fputc('\n', l->out);
  (void)fflush(l->out);
  pthread_mutex_unlock(&l->mu);
  va_end(ap);
}

async_log *async_log_new(FILE *out, size_t rings) {
  (void)rings;
  async_log *l = malloc(sizeof(*l));
  if (!l) {
    return NULL;
  }
  l->out = out;
  pthread_mutex_init(&l->mu, NULL);
  return l;
}

logger async_log_logger(async_log *l) { return (logger){sync_log_write, l}; }

void async_log_close(async_log *l) {
  if (!l) {
    return;
  }
  (void)fflush(l->out);
  pthread_mutex_destroy(&l->mu);
  free(l);
}
