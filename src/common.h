/* src/common.h - shared constants, types and helpers for server, worker, client.
 * Team 6 - SOC 3010 Distributed Job Runner. */
#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <errno.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>

/* ---------- constants ---------- */
#define TEAM_NUMBER        6
#define JOB_ID_PREFIX      "T6-"
#define JOB_ID_MAX         32          /* "T6-" + digits + '\0' */
#define JOURNAL_PATH       "jobs.log"  /* in the server's start directory */
#define OUT_DIR            "out"       /* out/<id>.out */

#define MAX_CMD_LEN        3000        /* keeps every journal/wire line < 4096 */
#define MIN_TIMEOUT        1
#define MAX_TIMEOUT        86400
#define MIN_PRIO           0
#define MAX_PRIO           9
#define DEFAULT_PRIO       0
#define DEFAULT_K          1
#define MAX_WORKER_K       64

#define PROTO_LINE_MAX     4096        /* longest wire line, without '\n' */
#define MAX_OUTPUT         (1024 * 1024) /* fetch cap: 1 MiB, stated in the report */

#define AGING_INTERVAL_SEC 10          /* +1 effective priority per 10 s waited */
#define CANCEL_WAIT_MS     1500        /* server waits this long for a worker's CANCEL report */
#define SHUTDOWN_LIMIT_SEC 2           /* SIGTERM: exit within 2 s */

/* ---------- message names ---------- */
#define MSG_SUBMIT "SUBMIT"
#define MSG_STATUS "STATUS"
#define MSG_CANCEL "CANCEL"
#define MSG_FETCH  "FETCH"
#define MSG_HELLO  "HELLO"
#define MSG_RUN    "RUN"
#define MSG_REPORT "REPORT"
#define MSG_BYE    "BYE"
#define MSG_OK     "OK"
#define MSG_ERR    "ERR"

/* error codes: "ERR <code> <text>" */
#define ERR_BADCMD      "BADCMD"
#define ERR_BADARGS     "BADARGS"
#define ERR_UNKNOWN     "UNKNOWN"
#define ERR_FINISHED    "FINISHED"
#define ERR_NOTFINISHED "NOTFINISHED"
#define ERR_TOOLONG     "TOOLONG"
#define ERR_INTERNAL    "INTERNAL"

/* client exit codes */
#define EXIT_OK        0
#define EXIT_REFUSED   1   /* already finished / not finished / bad usage */
#define EXIT_UNKNOWN   2
#define EXIT_NOCONNECT 3

/* ---------- job states ---------- */
typedef enum {
    JS_QUEUED = 0,
    JS_RUNNING,
    JS_DONE,            /* detail = exit code */
    JS_KILLED_TIMEOUT,
    JS_KILLED_SIGNAL,   /* detail = signal number */
    JS_CANCELLED
} job_state_t;

static inline int state_is_terminal(job_state_t s) { return s >= JS_DONE; }

/* "DONE 3", "KILLED TIMEOUT", "KILLED SIGNAL 9", "CANCELLED", "QUEUED", "RUNNING".
 * The same text is used in jobs.log, REPORT, and the STATUS answer. */
static inline void state_to_text(job_state_t s, int detail, char *buf, size_t n)
{
    switch (s) {
    case JS_QUEUED:         snprintf(buf, n, "QUEUED"); break;
    case JS_RUNNING:        snprintf(buf, n, "RUNNING"); break;
    case JS_DONE:           snprintf(buf, n, "DONE %d", detail); break;
    case JS_KILLED_TIMEOUT: snprintf(buf, n, "KILLED TIMEOUT"); break;
    case JS_KILLED_SIGNAL:  snprintf(buf, n, "KILLED SIGNAL %d", detail); break;
    case JS_CANCELLED:      snprintf(buf, n, "CANCELLED"); break;
    default:                snprintf(buf, n, "UNKNOWN"); break;
    }
}

/* Parse the text above. Returns 0 on success, -1 if not understood. */
static inline int state_from_text(const char *t, job_state_t *s, int *detail)
{
    int v;
    *detail = 0;
    if (strcmp(t, "QUEUED") == 0)         { *s = JS_QUEUED; return 0; }
    if (strcmp(t, "RUNNING") == 0)        { *s = JS_RUNNING; return 0; }
    if (strcmp(t, "CANCELLED") == 0)      { *s = JS_CANCELLED; return 0; }
    if (strcmp(t, "KILLED TIMEOUT") == 0) { *s = JS_KILLED_TIMEOUT; return 0; }
    if (sscanf(t, "DONE %d", &v) == 1)          { *s = JS_DONE; *detail = v; return 0; }
    if (sscanf(t, "KILLED SIGNAL %d", &v) == 1) { *s = JS_KILLED_SIGNAL; *detail = v; return 0; }
    return -1;
}

/* ---------- job ids ---------- */
static inline void job_id_format(unsigned long seq, char *buf, size_t n)
{
    snprintf(buf, n, "%s%lu", JOB_ID_PREFIX, seq);
}

/* "T6-123" -> 123. Returns 0 if valid, -1 otherwise. */
static inline int job_id_parse(const char *id, unsigned long *seq)
{
    size_t pl = strlen(JOB_ID_PREFIX), i;
    if (strncmp(id, JOB_ID_PREFIX, pl) != 0 || id[pl] == '\0' || strlen(id) > 20)
        return -1;
    for (i = pl; id[i]; i++)
        if (id[i] < '0' || id[i] > '9')
            return -1;
    *seq = strtoul(id + pl, NULL, 10);
    return 0;
}

/* Monotonic seconds, for aging and enq_time. */
static inline long now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec;
}

/* ---------- the job record (one table, server side) ---------- */
typedef struct job {
    unsigned long seq;               /* numeric part of the id; smaller = older */
    char          id[JOB_ID_MAX];    /* "T6-7" */
    int           timeout;           /* seconds */
    int           prio;              /* 0..9 (used by the priority-aging policy) */
    char          cmd[MAX_CMD_LEN + 1];
    job_state_t   state;             /* ONLY jt_set_state() may write this */
    int           detail;            /* exit code or signal number */
    long          enq_time;          /* now_sec() when it became QUEUED (aging) */
    int           worker_id;         /* worker running it, 0 = none */
    int           cancel_requested;  /* in memory only */
} job_t;

/* ---------- a connected worker (server side) ---------- */
typedef struct worker {
    int            id;
    int            fd;
    int            K;
    int            running;          /* free slots = K - running */
    int            alive;
    struct worker *next;
} worker_t;

/* =====================================================================
 * FROZEN MODULE INTERFACES (so six people can code in parallel)
 * Locking: every function below EXCEPT jt_lock/jt_unlock/jt_open/jt_close
 * must be called with the global job-table lock held.
 * ===================================================================== */

/* --- job table + journal (Member 4: src/journal_mgr.c) --- */
void   jt_lock(void);
void   jt_unlock(void);
int    jt_open(const char *journal_path);   /* mkdir out/, replay, QUEUE the RUNNING ones,
                                               journal_open for append. 0 ok, -1 error */
void   jt_close(void);
job_t *jt_submit(int timeout, int prio, const char *cmd);
                                            /* journal "SUBMIT.." then apply; NULL if the
                                               journal failed. New job is QUEUED. */
int    jt_set_state(job_t *j, job_state_t st, int detail);
                                            /* THE only state writer: journal, then apply,
                                               then broadcast the condvar. 0 ok, -1 = no change */
job_t *jt_find(const char *id);             /* NULL if never issued */
int    jt_count(void);
job_t *jt_at(int i);                        /* 0 <= i < jt_count(), oldest first */
int    jt_save_output(const job_t *j, const char *data, size_t len);
                                            /* out/<id>.out, tmp+fsync+rename; 0 ok.
                                               Call BEFORE a terminal jt_set_state. */
long   jt_load_output(const job_t *j, char **out);
                                            /* malloc'd bytes (caller frees), length or -1 */
int    jt_wait_terminal(job_t *j, int ms);  /* cond-wait (lock held); 1 if terminal */

/* --- scheduler (Member 2: src/scheduler.c, declared in scheduler.h) --- */
/* void      sched_init(void);
 * worker_t *sched_worker_add(int fd, int K);
 * void      sched_worker_remove(worker_t *w);   requeues its RUNNING jobs via jt_set_state
 * worker_t *sched_worker_by_id(int id);
 * void      sched_job_finished(job_t *j);       frees the slot on the worker that ran j
 * void      sched_dispatch(void);               QUEUED jobs -> free slots (journal RUNNING,
 *                                                then send "RUN ...", on send failure requeue)
 * job_t    *sched_pick(long now);               THE POLICY: priority with aging
 * int       sched_cancel_running(job_t *j);     send "CANCEL <id>" to its worker
 */

/* ---------- wire helpers (sockets only) ---------- */

/* Write all n bytes to a SOCKET (handles partial writes, EINTR, no SIGPIPE).
 * Returns 0 or -1. */
static inline int proto_write_all(int fd, const void *buf, size_t n)
{
    const char *p = (const char *)buf;
    while (n > 0) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* printf one message line (adds '\n') in a single send. Returns 0 or -1. */
static inline int proto_send_fmt(int fd, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));
static inline int proto_send_fmt(int fd, const char *fmt, ...)
{
    char buf[PROTO_LINE_MAX + 2];
    va_list ap;
    int n;
    va_start(ap, fmt);
    n = vsnprintf(buf, PROTO_LINE_MAX + 1, fmt, ap);
    va_end(ap);
    if (n < 0 || n > PROTO_LINE_MAX)
        return -1;
    buf[n++] = '\n';
    return proto_write_all(fd, buf, (size_t)n);
}

/* Read exactly n bytes. Returns 0, or -1 on EOF/error (peer died mid-message). */
static inline int proto_read_exact(int fd, void *buf, size_t n)
{
    char *p = (char *)buf;
    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r == 0) return -1;
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += r;
        n -= (size_t)r;
    }
    return 0;
}

/* Read ONE complete line (byte by byte, so nothing after '\n' is consumed:
 * raw output bytes may follow a REPORT / FETCH header). Strips '\n' and '\r'.
 * Returns the length (>= 0) of a complete line;
 *         -1 on EOF/error, INCLUDING a partial line with no '\n' (peer died mid-message);
 *         -2 if the line does not fit in size. */
static inline int proto_read_line(int fd, char *buf, int size)
{
    int n = 0;
    char ch;
    for (;;) {
        ssize_t r = read(fd, &ch, 1);
        if (r == 1) {
            if (ch == '\n') {
                if (n > 0 && buf[n - 1] == '\r') n--;
                buf[n] = '\0';
                return n;
            }
            if (n >= size - 1) return -2;
            buf[n++] = ch;
        } else if (r == 0) {
            return -1;
        } else if (errno != EINTR) {
            return -1;
        }
    }
}

/* Next space-separated token of *cur (NUL-terminates it, advances *cur). NULL at end. */
static inline char *proto_token(char **cur)
{
    char *s = *cur, *start;
    while (*s == ' ') s++;
    if (*s == '\0') { *cur = s; return NULL; }
    start = s;
    while (*s && *s != ' ') s++;
    if (*s) *s++ = '\0';
    *cur = s;
    return start;
}

/* The remainder of the line (e.g. the command), leading spaces skipped. */
static inline char *proto_rest(char **cur)
{
    char *s = *cur;
    while (*s == ' ') s++;
    *cur = s + strlen(s);
    return s;
}

/* Client/worker side connect: returns fd or -1 (never exits, unlike net.h's client_connect). */
static inline int proto_connect(const char *host, int port)
{
    char ps[16];
    struct addrinfo hints, *res, *rp;
    int fd = -1;

    snprintf(ps, sizeof ps, "%d", port);
    memset(&hints, 0, sizeof hints);
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, ps, &hints, &res) != 0)
        return -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

#endif /* COMMON_H */