#ifndef CONFIG_FEATURES_H
#define CONFIG_FEATURES_H

/**
 * Feature groups chosen at build time (see README, "Compilation"): make DISABLE_LOGGING=1,
 * DISABLE_CONSISTENCY=1, DISABLE_FAULT_TOLERANCE=1 and DISABLE_PERSISTENCE=1 define KV_NO_LOGGING,
 * KV_NO_CONSISTENCY, KV_NO_FAULT_TOLERANCE and KV_NO_PERSISTENCE. Code tests the constants below in
 * plain if statements, so every branch still compiles and the compiler drops the dead one.
 */

#ifdef KV_NO_LOGGING
/** Request logs in node and cp, and the log writer thread (log/sync_log.c replaces it). */
#define KV_LOGGING 0
#else
#define KV_LOGGING 1
#endif

#ifdef KV_NO_CONSISTENCY
/**
 * Replication in cp (N replicas, quorums, vector clocks, per-key order, read-before-write, read
 * repair, anti-entropy, joins) and clocks and tombstones in the node. Off: cp sends each key to
 * one node, key_position(key) % KV_CP_INITIAL_NODES, and the node keeps the last write.
 */
#define KV_CONSISTENCY 0
#else
#define KV_CONSISTENCY 1
#endif

#ifdef KV_NO_FAULT_TOLERANCE
/**
 * Health probes, the node state machine (SUSPECT, DEAD), respawn, repair, joins, autoscale and the
 * cp database. Off: cp starts the nodes once and they stay ACTIVE.
 */
#define KV_FAULT_TOLERANCE 0
#else
#define KV_FAULT_TOLERANCE 1
#endif

#ifdef KV_NO_PERSISTENCE
/**
 * The node's SQLite database, its writer thread, flush interval and pending-change limit, and
 * KV_SYNC_ACK. Off: the node keeps its keys in memory only; KV_DB_PATH is ignored and a restart
 * starts empty. cp's own database belongs to fault tolerance.
 */
#define KV_PERSISTENCE 0
#else
#define KV_PERSISTENCE 1
#endif

#endif
