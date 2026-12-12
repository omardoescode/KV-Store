#ifndef CP_ROUTER_H
#define CP_ROUTER_H

#include "cp/cluster.h"
#include "http/http.h"
#include "log/log.h"

/**
 * The public /<key> handlers of cp. One implementation is linked, by the consistency flag:
 * router.c replicates each key to N nodes with quorums, vector clocks and one op at a time per
 * key; router_hash.c (make DISABLE_CONSISTENCY=1) sends each key to node
 * key_position(key) % KV_CP_INITIAL_NODES + 1 and relays its answer, 503 while that node does not
 * take writes. The /_cp admin handlers are in admin.h.
 */

/** Register GET, POST and DELETE /<key> on server. c, cfg and log must outlive server. */
void cp_router_register(http_server *server, cluster *c, const cp_config *cfg, logger *log);

/** Free the per-key table; call after the server stopped. */
void cp_router_free(void);

#endif
