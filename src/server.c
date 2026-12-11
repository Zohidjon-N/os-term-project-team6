/* src/server.c - Team 6 job-runner server.   Owner: Nizomxonov Javohir.
 *
 * Usage: ./server <port>
 *
 * Model: one thread per connection (detached). The first line decides the role:
 *   HELLO <K>                      -> a worker: this thread reads its REPORTs until it leaves
 *   SUBMIT / STATUS / CANCEL / FETCH -> a client: one request, one answer, close
 * A client that connects and says nothing only blocks ITS OWN thread (row 8).
 *
 * Locking: ONE global mutex (jt_lock). It protects the job table, the worker list
 * and the journal-then-apply sequence. Slow things (reading REPORT output, sending
 * FETCH output) happen OUTSIDE the lock.
 *
 * Order for every change:  journal -> table (inside jt_*) -> answer the client LAST. */
#include "common.h"
#include "scheduler.h"
#include "net.h"                     /* the course's file: server_listen() */
#include <signal.h>
#include <poll.h>
#include <stdint.h>
#include <sys/time.h>

#define MAX_CLIENTS     400          /* stay below the default 1024 descriptors */
#define IDLE_TIMEOUT_S  30           /* a silent client frees its thread after this */

static volatile sig_atomic_t g_term = 0;
static int g_clients = 0;            /* active connection threads (atomic builtins) */

static void on_term(int sig) { (void)sig; g_term = 1; }

static void slog(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void slog(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    putchar('\n');
    va_end(ap);
    fflush(stdout);
}

static void send_err(int fd, const char *code, const char *text)
{
    proto_send_fmt(fd, "%s %s %s", MSG_ERR, code, text);
}

/* ------------------------------------------------------------------ */
/* client verbs                                                        */
/* ------------------------------------------------------------------ */

static void do_submit(int fd, char *cur)
{
    char *to = proto_token(&cur);
    char *pr = proto_token(&cur);
    char *cmd = proto_rest(&cur);
    char *end, id[JOB_ID_MAX];
    long t, p;
    job_t *j;

    if (to == NULL || pr == NULL || *cmd == '\0') {
        send_err(fd, ERR_BADARGS, "usage: SUBMIT <timeout> <prio> <command>");
        return;
    }
    t = strtol(to, &end, 10);
    if (*end != '\0' || t < MIN_TIMEOUT || t > MAX_TIMEOUT) {
        send_err(fd, ERR_BADARGS, "timeout must be 1..86400");
        return;
    }
    p = strtol(pr, &end, 10);
    if (*end != '\0' || p < MIN_PRIO || p > MAX_PRIO) {
        send_err(fd, ERR_BADARGS, "priority must be 0..9");
        return;
    }
    if (strlen(cmd) > MAX_CMD_LEN) {
        send_err(fd, ERR_TOOLONG, "command too long");
        return;
    }

    jt_lock();
    j = jt_submit((int)t, (int)p, cmd);          /* journal first, table second */
    if (j == NULL) {
        jt_unlock();
        send_err(fd, ERR_INTERNAL, "journal write failed");
        return;
    }
    snprintf(id, sizeof id, "%s", j->id);
    slog("server: job %s accepted", id);
    sched_dispatch();                            /* maybe a worker slot is free right now */
    jt_unlock();

    proto_send_fmt(fd, "%s %s", MSG_OK, id);     /* answer LAST */
}

static void do_status(int fd, char *cur)
{
    char *id = proto_token(&cur);
    char text[64], rid[JOB_ID_MAX];
    job_t *j;

    if (id == NULL) {
        send_err(fd, ERR_BADARGS, "usage: STATUS <id>");
        return;
    }
    jt_lock();
    j = jt_find(id);
    if (j == NULL) {
        jt_unlock();
        send_err(fd, ERR_UNKNOWN, id);
        return;
    }
    snprintf(rid, sizeof rid, "%s", j->id);
    state_to_text(j->state, j->detail, text, sizeof text);
    jt_unlock();
    proto_send_fmt(fd, "%s %s %s", MSG_OK, rid, text);
}

/* QUEUED: leaves the queue at once. RUNNING: ask the worker, wait up to 1.5 s for
 * its CANCELLED report, otherwise force it (dead or silent worker). */
static void do_cancel(int fd, char *cur)
{
    char *id = proto_token(&cur);
    char rid[JOB_ID_MAX];
    int outcome = 0;                             /* 0 cancelled, 1 already finished, 2 internal */
    job_t *j;

    if (id == NULL) {
        send_err(fd, ERR_BADARGS, "usage: CANCEL <id>");
        return;
    }
    jt_lock();
    j = jt_find(id);
    if (j == NULL) {
        jt_unlock();
        send_err(fd, ERR_UNKNOWN, id);
        return;
    }
    snprintf(rid, sizeof rid, "%s", j->id);

    if (j->state == JS_CANCELLED) {
        outcome = 0;                             /* idempotent */
    } else if (state_is_terminal(j->state)) {
        outcome = 1;                             /* DONE / KILLED: too late */
    } else {
        if (j->state == JS_RUNNING && sched_cancel_running(j) == 0)
            jt_wait_terminal(j, CANCEL_WAIT_MS); /* lock is released while waiting */

        if (j->state == JS_CANCELLED) {
            outcome = 0;                         /* the worker confirmed */
        } else if (state_is_terminal(j->state)) {
            outcome = 1;                         /* it finished by itself just before */
        } else {                                 /* QUEUED, or a worker that did not answer */
            if (j->state == JS_RUNNING)
                sched_job_finished(j);           /* give the worker slot back */
            jt_save_output(j, "", 0);            /* output file BEFORE the terminal state */
            if (jt_set_state(j, JS_CANCELLED, 0) != 0) {
                outcome = 2;
            } else {
                slog("server: job %s cancelled", rid);
                sched_dispatch();
            }
        }
    }
    jt_unlock();

    if (outcome == 0)
        proto_send_fmt(fd, "%s %s CANCELLED", MSG_OK, rid);
    else if (outcome == 1)
        send_err(fd, ERR_FINISHED, rid);
    else
        send_err(fd, ERR_INTERNAL, "journal write failed");
}

/* FETCH: "OK <nbytes>\n" + exactly nbytes raw bytes. The length prefix is how the
 * answer ends (no newline at the end of the output). */
static void do_fetch(int fd, char *cur)
{
    char *id = proto_token(&cur), *data = NULL;
    long len = 0;
    job_t *j;

    if (id == NULL) {
        send_err(fd, ERR_BADARGS, "usage: FETCH <id>");
        return;
    }
    jt_lock();
    j = jt_find(id);
    if (j == NULL) {
        jt_unlock();
        send_err(fd, ERR_UNKNOWN, id);
        return;
    }
    if (!state_is_terminal(j->state)) {
        jt_unlock();
        send_err(fd, ERR_NOTFINISHED, id);
        return;
    }
    len = jt_load_output(j, &data);              /* out/<id>.out */
    if (len < 0)
        len = 0;                                 /* no file = no output */
    jt_unlock();

    if (proto_send_fmt(fd, "%s %ld", MSG_OK, len) == 0 && len > 0)
        proto_write_all(fd, data, (size_t)len);
    free(data);
}

/* ------------------------------------------------------------------ */
/* worker connection                                                   */
/* ------------------------------------------------------------------ */

/* REPORT <id> <state-text...> <nbytes>\n + nbytes raw bytes.
 * The state text has spaces ("KILLED SIGNAL 9"), so nbytes is the LAST token.
 * Returns 0 to go on, -1 on a protocol/IO error (the connection is dropped). */
static int handle_report(int fd, int wid, char *cur)
{
    char *id = proto_token(&cur);
    char *rest = proto_rest(&cur), *sp, *end, *data;
    unsigned long n;
    job_state_t st;
    int detail;
    job_t *j;

    if (id == NULL || *rest == '\0')
        return -1;
    sp = strrchr(rest, ' ');
    if (sp == NULL || sp[1] == '\0')
        return -1;
    n = strtoul(sp + 1, &end, 10);
    if (*end != '\0' || n > (unsigned long)MAX_OUTPUT)
        return -1;
    *sp = '\0';                                  /* rest = the state text */

    data = malloc(n + 1);
    if (data == NULL)
        return -1;
    if (n > 0 && proto_read_exact(fd, data, n) != 0) {   /* outside the lock */
        free(data);
        return -1;
    }
    if (state_from_text(rest, &st, &detail) != 0 || !state_is_terminal(st)) {
        free(data);
        return 0;                                /* bytes consumed, report ignored */
    }

    jt_lock();
    j = jt_find(id);
    /* only a job that is RUNNING on THIS worker; a late report after a forced
     * cancel finds a terminal job and is ignored */
    if (j != NULL && j->state == JS_RUNNING && j->worker_id == wid) {
        char text[64];

        if (jt_save_output(j, data, n) != 0)     /* output file BEFORE "finished" is journalled */
            slog("server: cannot save output of %s", j->id);
        if (jt_set_state(j, st, detail) == 0) {
            sched_job_finished(j);               /* slot is free again */
            state_to_text(j->state, j->detail, text, sizeof text);
            slog("server: job %s finished: %s", j->id, text);
            sched_dispatch();
        } else {
            slog("server: journal write failed for %s", j->id);
        }
    }
    jt_unlock();
    free(data);
    return 0;
}

static void worker_loop(int fd, char *cur)
{
    char *ks = proto_token(&cur), *end;
    struct timeval tv;
    worker_t *w;
    long K;
    int wid;

    if (ks == NULL || (K = strtol(ks, &end, 10), *end != '\0' || K < 1 || K > MAX_WORKER_K)) {
        send_err(fd, ERR_BADARGS, "HELLO <K> with K 1..64");
        return;
    }
    tv.tv_sec = 0;                               /* a worker may be silent for hours */
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    jt_lock();
    w = sched_worker_add(fd, (int)K);
    if (w == NULL) {
        jt_unlock();
        send_err(fd, ERR_INTERNAL, "out of memory");
        return;
    }
    wid = w->id;
    /* "OK <id>" is sent while we hold the lock, so no other thread can dispatch a
     * RUN to this worker before it has seen the OK. */
    if (proto_send_fmt(fd, "%s %d", MSG_OK, wid) != 0) {
        sched_worker_remove(w);
        jt_unlock();
        return;
    }
    slog("server: worker %d connected, K=%d", wid, w->K);
    sched_dispatch();                            /* queued jobs (e.g. after a restart) */
    jt_unlock();

    for (;;) {
        char line[PROTO_LINE_MAX + 4], *c, *verb;
        int r = proto_read_line(fd, line, sizeof line);

        if (r < 0)
            break;                               /* closed, torn line, or error */
        c = line;
        verb = proto_token(&c);
        if (verb == NULL)
            continue;
        if (strcmp(verb, MSG_BYE) == 0)
            break;
        if (strcmp(verb, MSG_REPORT) == 0) {
            if (handle_report(fd, wid, c) != 0)
                break;
        }                                        /* anything else: ignored */
    }

    jt_lock();
    w = sched_worker_by_id(wid);
    if (w != NULL)
        sched_worker_remove(w);                  /* its RUNNING jobs -> QUEUED (journalled) */
    jt_unlock();
    slog("server: worker %d disconnected", wid);
}

/* ------------------------------------------------------------------ */
/* one thread per connection                                           */
/* ------------------------------------------------------------------ */

static void *conn_thread(void *arg)
{
    int fd = (int)(intptr_t)arg;
    char line[PROTO_LINE_MAX + 4], *cur, *verb;
    struct timeval tv;
    int r;

    tv.tv_sec = IDLE_TIMEOUT_S;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    slog("server: client connected");

    r = proto_read_line(fd, line, sizeof line);
    if (r == -2) {
        send_err(fd, ERR_TOOLONG, "line too long");
    } else if (r < 0) {
        /* silent client, or it died half way through the line: NOTHING is
         * submitted, NOTHING is journalled. */
    } else {
        cur = line;
        verb = proto_token(&cur);
        if (verb == NULL)
            send_err(fd, ERR_BADCMD, "empty line");
        else if (strcmp(verb, MSG_SUBMIT) == 0)
            do_submit(fd, cur);
        else if (strcmp(verb, MSG_STATUS) == 0)
            do_status(fd, cur);
        else if (strcmp(verb, MSG_CANCEL) == 0)
            do_cancel(fd, cur);
        else if (strcmp(verb, MSG_FETCH) == 0)
            do_fetch(fd, cur);
        else if (strcmp(verb, MSG_HELLO) == 0)
            worker_loop(fd, cur);
        else
            send_err(fd, ERR_BADCMD, "unknown command");
    }
    close(fd);                                   /* every connection is closed: no fd leak */
    __sync_fetch_and_sub(&g_clients, 1);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

int main(int argc, char **argv)
{
    struct sigaction sa;
    pthread_attr_t attr;
    long port;
    char *end;
    int L;

    if (argc != 2) {
        fprintf(stderr, "usage: server <port>\n");
        return 1;
    }
    port = strtol(argv[1], &end, 10);
    if (*end != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "server: bad port '%s'\n", argv[1]);
        return 1;
    }

    memset(&sa, 0, sizeof sa);                   /* no SA_RESTART: SIGTERM interrupts poll() */
    sa.sa_handler = on_term;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    /* Details 2 order:  replay -> requeue RUNNING -> open journal -> ONLY NOW listen. */
    sched_init();
    if (jt_open(JOURNAL_PATH) != 0)
        return 1;
    slog("server: recovered %d job(s) from %s", jt_count(), JOURNAL_PATH);

    L = server_listen((int)port);                /* net.h */
    slog("server: listening on port %ld", port);

    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);

    while (!g_term) {
        struct pollfd pf;
        pthread_t th;
        int fd;

        pf.fd = L;
        pf.events = POLLIN;
        pf.revents = 0;
        if (poll(&pf, 1, 200) <= 0)              /* wakes every 200 ms and on a signal */
            continue;
        fd = accept(L, NULL, NULL);
        if (fd < 0) {
            if (errno == EMFILE || errno == ENFILE)
                usleep(100000);
            continue;
        }
        if (g_clients >= MAX_CLIENTS) {          /* refuse instead of running out of fds */
            close(fd);
            continue;
        }
        __sync_fetch_and_add(&g_clients, 1);
        if (pthread_create(&th, &attr, conn_thread, (void *)(intptr_t)fd) != 0) {
            __sync_fetch_and_sub(&g_clients, 1);
            close(fd);
        }
    }

    close(L);                                    /* a new server can bind at once (SO_REUSEADDR) */
    slog("server: SIGTERM received, shutting down");
    jt_close();
    _exit(0);                                    /* workers see EOF and shut down by themselves */
}
