#ifndef CP_ADMIN_H
#define CP_ADMIN_H

#include "config/config.h"
#include "cp/cluster.h"
#include "http/http.h"

/** cp started: its start-up thread is done, so /_cp/health may answer 200. */
void cp_admin_started(void);

/**
 * Register GET /_cp/health, GET and POST /_cp/nodes, GET /_cp/ring (builds with consistency) and
 * GET /_cp/migration on server. POST /_cp/nodes answers 409 in a build without consistency or
 * fault tolerance: only the full build adds nodes. c and cfg must outlive the server.
 */
void cp_admin_register(http_server *server, cluster *c, const cp_config *cfg);

#endif
