#ifndef CP_CONTROLLER_H
#define CP_CONTROLLER_H

#include "cp/cluster.h"
#include "cp/store.h"
#include "log/log.h"

/**
 * The controller thread of cp: probes nodes, spawns dead ones again and repairs them, runs one
 * join at a time (autoscale or POST /_cp/nodes), and writes every transition to the store before
 * its action. One implementation is linked, by the fault tolerance flag: controller.c and nodes.c,
 * or controller_fixed.c (make DISABLE_FAULT_TOLERANCE=1), which only starts the initial nodes and
 * runs no thread. Without consistency (make DISABLE_CONSISTENCY=1) controller.c runs no
 * anti-entropy, repair or join: a respawned node keeps its data and is the only copy of its keys.
 */
typedef struct controller controller;

/** store is the one c writes to; cfg and both must outlive the controller. */
controller *controller_new(cluster *c, cp_store *store, const cp_config *cfg, logger log);

/**
 * Rebuild the cluster from the store and the driver, spawn the initial nodes of an empty
 * cluster, and continue or abort a migration left by an earlier cp. Returns 0, or -1 after 5
 * failed spawns or a store error.
 */
int controller_start_up(controller *ctl);

/**
 * Run one round of the controller loop now: probe nodes, heal dead ones, then continue a PURGE
 * or start a join if one is due. Do not call while the thread runs.
 */
void controller_tick(controller *ctl);

/** Start the controller thread. Returns 0 or -1. */
int controller_run(controller *ctl);

/** Stop and join the controller thread, then free ctl. */
void controller_free(controller *ctl);

#endif
