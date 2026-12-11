/* src/scheduler.c - worker registry, K-slot tracking, priority-with-aging
 * policy and dispatch.  Team 6.  Owner: Ochilov Madaminbek (U2410174).
 *
 * All functions run with the global job-table lock held (see scheduler.h),
 * so there is no lock in this file: the caller already serialises us with
 * the job table and the journal.
 *
 * Set the environment variable SCHED_TRACE=1 when starting the server to
 * print every pick with its effective priority (handy for the aging demo). */
#include "common.h"
#include "scheduler.h"

static worker_t *g_workers;        /* singly linked list, oldest first */
static int       g_next_worker_id; /* 1, 2, 3, ... never reused */
static int       g_trace;          /* SCHED_TRACE set? */

void sched_init(void)
{
    const char *t = getenv("SCHED_TRACE");

    g_workers = NULL;
    g_next_worker_id = 1;
    g_trace = (t != NULL && *t != '\0' && strcmp(t, "0") != 0);
}

/* ------------------------------------------------------------------ */
/* Worker registry                                                     */
/* ------------------------------------------------------------------ */

worker_t *sched_worker_add(int fd, int K)
{
    worker_t *w = calloc(1, sizeof *w), **pp;

    if (w == NULL)
        return NULL;
    if (K < 1)
        K = 1;
    if (K > MAX_WORKER_K)
        K = MAX_WORKER_K;
    w->id = g_next_worker_id++;
    w->fd = fd;
    w->K = K;
    w->running = 0;
    w->alive = 1;
    w->next = NULL;

    for (pp = &g_workers; *pp != NULL; pp = &(*pp)->next)
        ;                                   /* append: keeps the list oldest first */
    *pp = w;
    return w;
}

worker_t *sched_worker_by_id(int id)
{
    worker_t *w;

    if (id <= 0)
        return NULL;
    for (w = g_workers; w != NULL; w = w->next)
        if (w->id == id)
            return w;
    return NULL;
}

int sched_worker_count(void)
{
    worker_t *w;
    int n = 0;

    for (w = g_workers; w != NULL; w = w->next)
        n++;
    return n;
}

/* Put a job that was RUNNING back in the queue (worker lost / send failed). */
static void requeue(job_t *j)
{
    j->worker_id = 0;
    if (jt_set_state(j, JS_QUEUED, 0) == 0)
        j->enq_time = now_sec();            /* aging restarts from now */
}

void sched_worker_remove(worker_t *w)
{
    worker_t **pp;
    int i, n;

    if (w == NULL)
        return;
    w->alive = 0;

    /* 1. requeue every job this worker still holds */
    n = jt_count();
    for (i = 0; i < n; i++) {
        job_t *j = jt_at(i);
        if (j != NULL && j->state == JS_RUNNING && j->worker_id == w->id) {
            printf("server: worker %d lost, job %s back to QUEUED\n", w->id, j->id);
            requeue(j);
        }
    }
    fflush(stdout);
    w->running = 0;

    /* 2. unlink and free */
    for (pp = &g_workers; *pp != NULL; pp = &(*pp)->next) {
        if (*pp == w) {
            *pp = w->next;
            break;
        }
    }
    free(w);
}

/* ------------------------------------------------------------------ */
/* Slots                                                               */
/* ------------------------------------------------------------------ */

void sched_job_finished(job_t *j)
{
    worker_t *w;

    if (j == NULL)
        return;
    w = sched_worker_by_id(j->worker_id);
    if (w != NULL && w->running > 0)
        w->running--;
    j->worker_id = 0;
}

/* The live worker with the most free slots (spreads load), or NULL. */
static worker_t *free_worker(void)
{
    worker_t *w, *best = NULL;
    int best_free = 0;

    for (w = g_workers; w != NULL; w = w->next) {
        int free_slots = w->K - w->running;
        if (w->alive && free_slots > best_free) {
            best = w;
            best_free = free_slots;
        }
    }
    return best;
}

/* ------------------------------------------------------------------ */
/* The policy: priority with aging                                     */
/* ------------------------------------------------------------------ */

int sched_effective_prio(const job_t *j, long now)
{
    long waited = now - j->enq_time;

    if (waited < 0)
        waited = 0;
    return j->prio + (int)(waited / AGING_INTERVAL_SEC);
}

job_t *sched_pick(long now)
{
    job_t *best = NULL;
    int best_eff = -1, i, n = jt_count();

    for (i = 0; i < n; i++) {               /* jt_at() is oldest first */
        job_t *j = jt_at(i);
        int eff;

        if (j == NULL || j->state != JS_QUEUED || j->cancel_requested)
            continue;
        eff = sched_effective_prio(j, now);
        /* strict '>' keeps the older job on a tie (FIFO among equals) */
        if (best == NULL || eff > best_eff ||
            (eff == best_eff && j->seq < best->seq)) {
            best = j;
            best_eff = eff;
        }
    }
    return best;
}

/* ------------------------------------------------------------------ */
/* Dispatch                                                            */
/* ------------------------------------------------------------------ */

void sched_dispatch(void)
{
    for (;;) {
        long now = now_sec();
        worker_t *w = free_worker();
        job_t *j;

        if (w == NULL)
            return;                         /* every slot is busy */
        j = sched_pick(now);
        if (j == NULL)
            return;                         /* nothing waiting */

        if (g_trace)
            printf("server: pick %s (prio %d, waited %ld s, effective %d)\n",
                   j->id, j->prio, now - j->enq_time, sched_effective_prio(j, now));

        /* journal RUNNING first: after a crash the job is replayed as QUEUED */
        if (jt_set_state(j, JS_RUNNING, 0) != 0) {
            fprintf(stderr, "server: cannot journal RUNNING for %s\n", j->id);
            return;                         /* no busy loop on a broken journal */
        }
        j->worker_id = w->id;
        w->running++;

        if (proto_send_fmt(w->fd, "%s %s %d %s", MSG_RUN, j->id, j->timeout, j->cmd) != 0) {
            /* worker is gone: give the slot and the job back, try another */
            fprintf(stderr, "server: send to worker %d failed, job %s requeued\n",
                    w->id, j->id);
            w->running--;
            w->alive = 0;                   /* its reader thread will remove it */
            requeue(j);
            continue;
        }
        printf("server: job %s sent to worker %d\n", j->id, w->id);
        fflush(stdout);
    }
}

/* ------------------------------------------------------------------ */
/* Cancel of a RUNNING job                                             */
/* ------------------------------------------------------------------ */

int sched_cancel_running(job_t *j)
{
    worker_t *w;

    if (j == NULL || j->state != JS_RUNNING)
        return -1;
    j->cancel_requested = 1;
    w = sched_worker_by_id(j->worker_id);
    if (w == NULL || !w->alive)
        return -1;
    if (proto_send_fmt(w->fd, "%s %s", MSG_CANCEL, j->id) != 0) {
        w->alive = 0;
        return -1;
    }
    return 0;
}
