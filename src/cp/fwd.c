#include "cp/fwd.h"

#include <assert.h>
#include <netdb.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/un.h>

#include "h2o.h"
#include "http/http.h"
#include "picohttpparser.h"

enum { FWD_MAX_IDLE = 256 };

// Idle connections to one address on one loop.
typedef struct pool {
  struct pool *next;
  char addr[128];
  struct sockaddr_storage sa;
  socklen_t sa_len;
  bool resolved;
  // Most recently used last: start takes the warm one at the tail.
  h2o_linklist_t idle;
  size_t idle_count;
} pool;

struct op;

// One connection. Its socket stays read-armed (on_conn_read) from connect to close, so a forward
// costs no epoll_ctl. It carries one exchange at a time: op is set from start to the end of the
// response, writing from h2o_socket_write to on_written. It goes back to the pool only when both
// are over, as the write callback can run after the response was read.
typedef struct {
  h2o_socket_t *sock;
  pool *pool;
  h2o_linklist_t link;
  struct op *op;
  bool writing;
  bool idle;
} conn;

typedef struct op {
  pool *pool;
  conn *conn;
  bool reused;
  bool retried;
  fwd_cb cb;
  void *ctx;
  h2o_timer_t timer;
  // Zero-delay timer that reports an early error after fwd_send returns.
  h2o_timer_t later;
  size_t len;
  char data[];
} op;

static __thread pool *pools;

/** Fill p->sa from "unix:/path" or a numeric "ip:port" / "[v6]:port". */
static void resolve_pool(pool *p, const char *addr) {
  if (strncmp(addr, "unix:", 5) == 0) {
    struct sockaddr_un *sun = (struct sockaddr_un *)&p->sa;
    size_t len = strlen(addr + 5);
    if (len == 0 || len >= sizeof(sun->sun_path)) {
      return;
    }
    sun->sun_family = AF_UNIX;
    memcpy(sun->sun_path, addr + 5, len + 1);
    p->sa_len = (socklen_t)sizeof(*sun);
    p->resolved = true;
    return;
  }
  const char *colon = strrchr(addr, ':');
  char host[128];
  size_t host_len = colon ? (size_t)(colon - addr) : 0;
  if (host_len >= 2 && addr[0] == '[') {
    memcpy(host, addr + 1, host_len - 2);
    host[host_len - 2] = '\0';
  } else {
    memcpy(host, addr, host_len);
    host[host_len] = '\0';
  }
  struct addrinfo hints = {.ai_socktype = SOCK_STREAM, .ai_flags = AI_NUMERICHOST};
  struct addrinfo *ai = NULL;
  if (colon && getaddrinfo(host, colon + 1, &hints, &ai) == 0) {
    memcpy(&p->sa, ai->ai_addr, ai->ai_addrlen);
    p->sa_len = ai->ai_addrlen;
    p->resolved = true;
    freeaddrinfo(ai);
  }
}

static pool *pool_for(const char *addr) {
  for (pool *p = pools; p; p = p->next) {
    if (strcmp(p->addr, addr) == 0) {
      return p;
    }
  }
  pool *p = calloc(1, sizeof(*p));
  if (!p || strlen(addr) >= sizeof(p->addr)) {
    free(p);
    return NULL;
  }
  memcpy(p->addr, addr, strlen(addr) + 1);
  h2o_linklist_init_anchor(&p->idle);
  resolve_pool(p, addr);
  p->next = pools;
  pools = p;
  return p;
}

/** Close c, taking it out of the idle list. Its op, if any, must be detached first. */
static void conn_close(conn *c) {
  if (c->idle) {
    h2o_linklist_unlink(&c->link);
    c->pool->idle_count--;
  }
  if (c->sock) {
    // A pending write callback of a closed socket does not run.
    h2o_socket_close(c->sock);
  }
  free(c);
}

/** Put c back in its pool, or close it if the pool is full. */
static void conn_release(conn *c) {
  pool *p = c->pool;
  if (p->idle_count >= FWD_MAX_IDLE) {
    conn_close(c);
    return;
  }
  h2o_linklist_insert(&p->idle, &c->link);
  c->idle = true;
  p->idle_count++;
}

static void op_finish(op *o, int status, const char *body, size_t len) {
  if (h2o_timer_is_linked(&o->timer)) {
    h2o_timer_unlink(&o->timer);
  }
  // A retry whose connect failed at once has later linked; the timeout can fire first.
  if (h2o_timer_is_linked(&o->later)) {
    h2o_timer_unlink(&o->later);
  }
  fwd_result res = {status, body, len};
  o->cb(o->ctx, &res);
  free(o);
}

static void start(op *o);

/** Close the connection of o, then send o once more or report the error. */
static void op_fail(op *o) {
  conn *c = o->conn;
  if (c) {
    o->conn = NULL;
    c->op = NULL;
    conn_close(c);
  }
  if (o->reused && !o->retried) {
    o->retried = true;
    o->reused = false;
    start(o);
    return;
  }
  op_finish(o, -1, NULL, 0);
}

static void on_timeout(h2o_timer_t *t) {
  op *o = H2O_STRUCT_FROM_MEMBER(op, timer, t);
  o->retried = true;
  op_fail(o);
}

static void on_later(h2o_timer_t *t) {
  op *o = H2O_STRUCT_FROM_MEMBER(op, later, t);
  op_finish(o, -1, NULL, 0);
}

/** Return the content-length header value, or 0 if absent. Sets *close for connection: close. */
static size_t content_length(const struct phr_header *h, size_t n, bool *close) {
  size_t len = 0;
  for (size_t i = 0; i != n; i++) {
    if (h[i].name_len == 14 && strncasecmp(h[i].name, "content-length", 14) == 0) {
      len = strtoul(h[i].value, NULL, 10);
    } else if (h[i].name_len == 10 && strncasecmp(h[i].name, "connection", 10) == 0 &&
               h[i].value_len == 5 && strncasecmp(h[i].value, "close", 5) == 0) {
      *close = true;
    }
  }
  return len;
}

static void on_conn_read(h2o_socket_t *sock, const char *err) {
  conn *c = sock->data;
  op *o = c->op;
  if (!o) {
    // Idle, or the response is in and the write callback is pending: the server closed or sent
    // bytes nobody asked for.
    conn_close(c);
    return;
  }
  if (err) {
    // A reused connection may have been closed by the server before it saw the request.
    if (sock->input->size != 0) {
      o->retried = true;
    }
    op_fail(o);
    return;
  }
  o->retried = true;
  int minor = 0;
  int status = 0;
  const char *msg = NULL;
  size_t msg_len = 0;
  struct phr_header headers[32];
  size_t header_count = sizeof(headers) / sizeof(headers[0]);
  int head = phr_parse_response(sock->input->bytes, sock->input->size, &minor, &status, &msg,
                                &msg_len, headers, &header_count, 0);
  if (head == -2) {
    return;
  }
  if (head < 0) {
    op_fail(o);
    return;
  }
  bool close = false;
  size_t body_len = content_length(headers, header_count, &close);
  if (sock->input->size < (size_t)head + body_len) {
    return;
  }
  // c is in no list and has no op while the callback runs: nothing can take or close it. The
  // body stays in sock->input until the callback returns.
  c->op = NULL;
  o->conn = NULL;
  op_finish(o, status, sock->input->bytes + head, body_len);
  h2o_buffer_consume(&sock->input, (size_t)head + body_len);
  if (close || sock->input->size != 0) {
    conn_close(c);
  } else if (!c->writing) {
    conn_release(c);
  }
}

static void on_written(h2o_socket_t *sock, const char *err) {
  conn *c = sock->data;
  c->writing = false;
  if (err) {
    if (c->op) {
      op_fail(c->op);
    } else {
      conn_close(c);
    }
    return;
  }
  if (!c->op) {
    // The response came in before this callback.
    conn_release(c);
  }
}

static void send_request(op *o) {
  conn *c = o->conn;
  c->writing = true;
  h2o_iovec_t buf = h2o_iovec_init(o->data, o->len);
  h2o_socket_write(c->sock, &buf, 1, on_written);
}

static void on_connect(h2o_socket_t *sock, const char *err) {
  conn *c = sock->data;
  c->writing = false;
  op *o = c->op;
  if (err) {
    op_fail(o);
    return;
  }
  h2o_socket_read_start(sock, on_conn_read);
  send_request(o);
}

static void start(op *o) {
  pool *p = o->pool;
  if (!h2o_linklist_is_empty(&p->idle)) {
    conn *c = H2O_STRUCT_FROM_MEMBER(conn, link, p->idle.prev);
    h2o_linklist_unlink(&c->link);
    c->idle = false;
    p->idle_count--;
    c->op = o;
    o->conn = c;
    o->reused = true;
    send_request(o);
    return;
  }
  conn *c = calloc(1, sizeof(*c));
  const char *err = NULL;
  h2o_socket_t *sock = c ? h2o_socket_connect(http_current_loop(), (struct sockaddr *)&p->sa,
                                              p->sa_len, on_connect, &err)
                         : NULL;
  if (!sock) {
    free(c);
    // Report after fwd_send returns, as the callback must never run inside it.
    h2o_timer_link(http_current_loop(), 0, &o->later);
    return;
  }
  c->sock = sock;
  c->pool = p;
  // The connect callback is a write callback.
  c->writing = true;
  c->op = o;
  sock->data = c;
  o->conn = c;
}

/** Append n bytes of s at *dst and move *dst past them. */
static void put_bytes(char **dst, const char *s, size_t n) {
  memcpy(*dst, s, n);
  *dst += n;
}

/** Write v in decimal to out (at least 20 bytes); return the digit count. */
static size_t format_size(size_t v, char *out) {
  char tmp[20];
  size_t n = 0;
  do {
    tmp[n++] = (char)('0' + (v % 10));
    v /= 10;
  } while (v != 0);
  for (size_t i = 0; i != n; i++) {
    out[i] = tmp[n - 1 - i];
  }
  return n;
}

void fwd_send(const char *addr, const fwd_req *req, fwd_cb cb, void *ctx) {
  // "<method> <path> HTTP/1.1\r\nhost: kv\r\ncontent-length: <n>\r\n<headers>\r\n<body>", built
  // without printf: this runs once per forwarded request.
  static const char version[] = " HTTP/1.1\r\nhost: kv\r\ncontent-length: ";
  const char *headers = req->headers ? req->headers : "";
  size_t method_len = strlen(req->method);
  size_t path_len = strlen(req->path);
  size_t headers_len = strlen(headers);
  char digits[20];
  size_t digits_len = format_size(req->body_len, digits);
  size_t head_len =
      method_len + 1 + path_len + (sizeof(version) - 1) + digits_len + 2 + headers_len + 2;
  size_t len = head_len + req->body_len;
  op *o = malloc(sizeof(*o) + len);
  pool *p = pool_for(addr);
  if (!o || !p || !p->resolved) {
    free(o);
    // Error before any I/O: still report it after fwd_send returns.
    o = calloc(1, sizeof(*o));
    if (!o) {
      abort();
    }
    o->cb = cb;
    o->ctx = ctx;
    h2o_timer_init(&o->timer, on_timeout);
    h2o_timer_init(&o->later, on_later);
    h2o_timer_link(http_current_loop(), 0, &o->later);
    return;
  }
  char *dst = o->data;
  put_bytes(&dst, req->method, method_len);
  put_bytes(&dst, " ", 1);
  put_bytes(&dst, req->path, path_len);
  put_bytes(&dst, version, sizeof(version) - 1);
  put_bytes(&dst, digits, digits_len);
  put_bytes(&dst, "\r\n", 2);
  put_bytes(&dst, headers, headers_len);
  put_bytes(&dst, "\r\n", 2);
  if (req->body_len) {
    memcpy(dst, req->body, req->body_len);
  }
  o->len = len;
  o->pool = p;
  o->conn = NULL;
  o->reused = false;
  o->retried = false;
  o->cb = cb;
  o->ctx = ctx;
  h2o_timer_init(&o->timer, on_timeout);
  h2o_timer_init(&o->later, on_later);
  h2o_timer_link(http_current_loop(), (uint64_t)req->timeout_ms, &o->timer);
  start(o);
}

void fwd_thread_free(void) {
  while (pools) {
    pool *p = pools;
    pools = p->next;
    while (!h2o_linklist_is_empty(&p->idle)) {
      conn *c = H2O_STRUCT_FROM_MEMBER(conn, link, p->idle.next);
      // conn_release sets idle when it links c and the reuse path clears it when it unlinks c,
      // so conn_close takes c out of the list before it frees it. The analyzer does not follow
      // the unlink inside h2o's list and reports a false use after free here.
      // NOLINTNEXTLINE(clang-analyzer-unix.Malloc)
      assert(c->idle);
      conn_close(c);
    }
    free(p);
  }
}
