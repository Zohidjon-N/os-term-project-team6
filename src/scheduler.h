/* src/scheduler.h - worker registry, slot tracking and the dispatch policy.
 * Team 6 - SOC 3010 Distributed Job Runner.  Owner: Ochilov Madaminbek.
 *
 * Locking: EVERY function here must be called with the global job-table lock
 * held (jt_lock()), the same rule as the jt_* functions in common.h.
 * One big lock protects the job table, this worker registry, and the
 * journal-then-apply sequence, so jobs.log order == order of changes. */
#ifndef SCHEDULER_H
#define SCHEDULER_H

#include "common.h"

/* Reset the registry. Call once at startup, before the server listens. */
void      sched_init(void);

/* A worker said "HELLO <K>": register it with K free slots.
 * Returns the new worker (its id is w->id), or NULL if out of memory. */
worker_t *sched_worker_add(int fd, int K);

/* The worker's connection is gone (EOF, error, or BYE). Every job still
 * RUNNING on it goes back to QUEUED through jt_set_state(), then the worker
 * is unlinked and freed. Its fd is NOT closed here: the caller owns it.
 * Call sched_dispatch() afterwards so the requeued jobs move on. */
void      sched_worker_remove(worker_t *w);

/* Look up a live registered worker. NULL if none. */
worker_t *sched_worker_by_id(int id);

/* Number of registered workers (for logs and tests). */
int       sched_worker_count(void);

/* Job j has a final REPORT (or a forced cancel): free its slot on the worker
 * that ran it. Call it, then jt_set_state(terminal), then sched_dispatch(). */
void      sched_job_finished(job_t *j);

/* Move QUEUED jobs into free slots until there are no free slots or no
 * QUEUED jobs. For each: journal RUNNING (jt_set_state), then send
 * "RUN <id> <timeout> <command>". If the send fails the worker is marked
 * dead and the job is put back to QUEUED. Safe to call at any time. */
void      sched_dispatch(void);

/* THE POLICY: priority with aging.
 *   effective = prio + (now - enq_time) / AGING_INTERVAL_SEC
 * Highest effective wins; ties go to the lower seq (the older job, FIFO).
 * Only QUEUED jobs without a pending cancel are candidates. NULL if none. */
job_t    *sched_pick(long now);

/* The effective priority used by sched_pick (exported for traces). */
int       sched_effective_prio(const job_t *j, long now);

/* Send "CANCEL <id>" to the worker running j and set j->cancel_requested.
 * Returns 0 if sent, -1 if j has no live worker or the send failed
 * (the caller then forces CANCELLED itself). */
int       sched_cancel_running(job_t *j);

#endif /* SCHEDULER_H */
