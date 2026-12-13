// loadgen: closed-loop HTTP/1.1 load generator for the KV store. Every request is one GET or one
// POST of one key (no batching). Each connection keeps DEPTH requests in flight (HTTP/1.1
// pipelining, sliding window: one new request per response); DEPTH 1 = one request at a time.
// Build: gcc -O2 -pthread -o loadgen bench/loadgen.c
// usage: loadgen THREADS CONNS DEPTH SECONDS READ_PCT KEYS VALUE_SIZE host:port[,...]
// CONNS connections per target. 1 target: proxy. 3 targets: direct, each connection only sends keys
// its target owns (fnv1a % 3).
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAXT 8
#define MAXD 256
#define IN 65536
#define HB 100000
static int nt, depth, readpct, nkeys, vsize;
static struct sockaddr_in tg[MAXT];
static int *keys_of[MAXT], nkeys_of[MAXT];
static volatile int stop;
typedef struct {
  int fd, t;
  uint64_t rng;
  int head, tail;
  uint64_t t0[MAXD];
  int key[MAXD];
  char get[MAXD];
  size_t have;
  char in[IN];
  char out[MAXD * 700];
} conn_t;
typedef struct {
  conn_t *cs;
  int n;
  uint64_t ops, errs, bad, lat, *hist;
} th_t;

static uint64_t now_us(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ts.tv_sec * 1000000ull + ts.tv_nsec / 1000;
}
static uint32_t fnv1a(const char *s) {
  uint32_t h = 2166136261u;
  for (; *s; s++) {
    h ^= (unsigned char)*s;
    h *= 16777619u;
  }
  return h;
}
static uint64_t xs(uint64_t *s) {
  *s ^= *s << 13;
  *s ^= *s >> 7;
  *s ^= *s << 17;
  return *s;
}
static int dial(int t) {
  int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  if (connect(fd, (struct sockaddr *)&tg[t], sizeof tg[t]) < 0) {
    perror("connect");
    exit(1);
  }
  return fd;
}
static int build(int r, int get, char *req) {
  if (get)
    return sprintf(req, "GET /key_%d HTTP/1.1\r\nHost: x\r\n\r\n", r);
  char v[512];
  int n = snprintf(v, sizeof v, "%d:", r);
  int len = vsize > n ? vsize : n;
  for (int i = n; i < len; i++)
    v[i] = 'x';
  v[len] = 0;
  char body[600];
  int bl = sprintf(body, "{\"value\":\"%s\"}", v);
  return sprintf(req,
                 "POST /key_%d HTTP/1.1\r\nHost: x\r\nContent-Type: "
                 "application/json\r\nContent-Length: %d\r\n\r\n%s",
                 r, bl, body);
}
/* queue 1 request into out buffer at offset *off */
static void enqueue(conn_t *c, char *out, int *off) {
  int slot = c->tail % MAXD;
  int r = keys_of[c->t][xs(&c->rng) % nkeys_of[c->t]];
  int g = (int)(xs(&c->rng) % 100) < readpct;
  c->key[slot] = r;
  c->get[slot] = g;
  c->t0[slot] = now_us();
  c->tail++;
  *off += build(r, g, out + *off);
}
static int sendall(int fd, const char *b, int len) {
  for (int s = 0; s < len;) {
    int w = write(fd, b + s, len - s);
    if (w <= 0)
      return -1;
    s += w;
  }
  return 0;
}
static void *worker(void *arg) {
  th_t *th = arg;
  int ep = epoll_create1(0);
  for (int i = 0; i < th->n; i++) {
    conn_t *c = &th->cs[i];
    int off = 0;
    for (int d = 0; d < depth; d++)
      enqueue(c, c->out, &off);
    if (sendall(c->fd, c->out, off)) {
      perror("send");
      exit(1);
    }
    struct epoll_event ev = {.events = EPOLLIN, .data.ptr = c};
    epoll_ctl(ep, EPOLL_CTL_ADD, c->fd, &ev);
  }
  struct epoll_event evs[256];
  while (!stop) {
    int n = epoll_wait(ep, evs, 256, 100);
    for (int k = 0; k < n && !stop; k++) {
      conn_t *c = evs[k].data.ptr;
      int r = read(c->fd, c->in + c->have, IN - 1 - c->have);
      if (r <= 0) {
        th->errs++;
        stop = 1;
        break;
      }
      c->have += r;
      c->in[c->have] = 0;
      char *p = c->in;
      int off = 0;
      for (;;) {
        size_t left = c->in + c->have - p;
        if (left < 12)
          break;
        char *e = memmem(p, left, "\r\n\r\n", 4);
        if (!e)
          break;
        char save = e[2];
        e[2] = 0;
        char *cl = strcasestr(p, "content-length:");
        e[2] = save;
        size_t blen = cl ? strtoul(cl + 15, 0, 10) : 0, tot = (e + 4 - p) + blen;
        if (left < tot)
          break;
        int slot = c->head % MAXD;
        c->head++;
        uint64_t lat = now_us() - c->t0[slot];
        int st = atoi(p + 9);
        if (st < 200 || st > 299)
          th->errs++;
        else if (c->get[slot]) {
          char want[32];
          snprintf(want, sizeof want, "%d:", c->key[slot]);
          char sv = e[4 + blen];
          e[4 + blen] = 0;
          if (!strstr(e + 4, want))
            th->bad++;
          e[4 + blen] = sv;
        }
        th->ops++;
        th->lat += lat;
        th->hist[lat < HB ? lat : HB - 1]++;
        p += tot;
        enqueue(c, c->out, &off);
      }
      size_t rest = c->in + c->have - p;
      memmove(c->in, p, rest);
      c->have = rest;
      if (off && sendall(c->fd, c->out, off)) {
        th->errs++;
        stop = 1;
      }
    }
  }
  return 0;
}
static int roundtrip(int fd, const char *req, int len) {
  if (sendall(fd, req, len))
    return -1;
  char in[4096];
  size_t h = 0;
  for (;;) {
    int n = read(fd, in + h, sizeof in - 1 - h);
    if (n <= 0)
      return -1;
    h += n;
    in[h] = 0;
    char *e = strstr(in, "\r\n\r\n");
    if (!e)
      continue;
    char *cl = strcasestr(in, "content-length:");
    size_t bl = cl ? strtoul(cl + 15, 0, 10) : 0;
    if (h < (size_t)(e + 4 - in) + bl)
      continue;
    return atoi(in + 9);
  }
}
int main(int argc, char **argv) {
  if (argc != 9) {
    fprintf(stderr,
            "usage: loadgen THREADS CONNS DEPTH SECONDS READ_PCT KEYS VALUE_SIZE host:port,...\n");
    return 2;
  }
  int nth = atoi(argv[1]), conns = atoi(argv[2]);
  depth = atoi(argv[3]);
  int secs = atoi(argv[4]);
  readpct = atoi(argv[5]);
  nkeys = atoi(argv[6]);
  vsize = atoi(argv[7]);
  if (depth < 1 || depth > MAXD) {
    fprintf(stderr, "DEPTH 1..%d\n", MAXD);
    return 2;
  }
  for (char *s = strtok(argv[8], ","); s && nt < MAXT; s = strtok(0, ",")) {
    char *q = strchr(s, ':');
    *q = 0;
    tg[nt].sin_family = AF_INET;
    tg[nt].sin_port = htons(atoi(q + 1));
    inet_pton(AF_INET, s, &tg[nt].sin_addr);
    nt++;
  }
  for (int t = 0; t < nt; t++)
    keys_of[t] = malloc(nkeys * sizeof(int));
  for (int r = 0; r < nkeys; r++) {
    char k[32];
    snprintf(k, sizeof k, "key_%d", r);
    int t = nt == 1 ? 0 : (int)(fnv1a(k) % nt);
    keys_of[t][nkeys_of[t]++] = r;
  }
  char req[1024];
  int pfd[MAXT];
  for (int t = 0; t < nt; t++)
    pfd[t] = dial(t);
  for (int t = 0; t < nt; t++)
    for (int i = 0; i < nkeys_of[t]; i++) {
      int len = build(keys_of[t][i], 0, req);
      int st = roundtrip(pfd[t], req, len);
      if (st < 200 || st > 299) {
        fprintf(stderr, "preload: %d\n", st);
        return 1;
      }
    }
  int total = conns * nt;
  conn_t *cs = calloc(total, sizeof *cs);
  for (int i = 0; i < total; i++) {
    cs[i].t = i % nt;
    cs[i].fd = dial(cs[i].t);
    cs[i].rng = 0x9E3779B97F4A7C15ull * (i + 1);
  }
  th_t *th = calloc(nth, sizeof *th);
  pthread_t *tid = calloc(nth, sizeof *tid);
  for (int i = 0, f = 0; i < nth; i++) {
    th[i].n = total / nth + (i < total % nth);
    th[i].cs = cs + f;
    f += th[i].n;
    th[i].hist = calloc(HB, 8);
  }
  uint64_t t0 = now_us();
  for (int i = 0; i < nth; i++)
    pthread_create(&tid[i], 0, worker, &th[i]);
  sleep(secs);
  stop = 1;
  for (int i = 0; i < nth; i++)
    pthread_join(tid[i], 0);
  double el = (now_us() - t0) / 1e6;
  uint64_t ops = 0, errs = 0, bad = 0, ls = 0, *h = calloc(HB, 8);
  for (int i = 0; i < nth; i++) {
    ops += th[i].ops;
    errs += th[i].errs;
    bad += th[i].bad;
    ls += th[i].lat;
    for (int b = 0; b < HB; b++)
      h[b] += th[i].hist[b];
  }
  uint64_t acc = 0, p50 = 0, p99 = 0;
  for (int b = 0; b < HB; b++) {
    acc += h[b];
    if (!p50 && acc >= ops / 2)
      p50 = b;
    if (!p99 && acc >= ops * 99 / 100) {
      p99 = b;
      break;
    }
  }
  printf("conns=%d depth=%d inflight=%d ops/s=%.0f avg_ms=%.3f p50_ms=%.3f p99_ms=%.3f errors=%llu "
         "wrong_body=%llu\n",
         total, depth, total * depth, ops / el, ops ? ls / 1000.0 / ops : 0, p50 / 1000.0,
         p99 / 1000.0, (unsigned long long)errs, (unsigned long long)bad);
  return 0;
}
