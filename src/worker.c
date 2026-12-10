/* src/worker.c - Team 6 job-runner worker.  Owner: O'ktamov Javohir.
 *
 * Usage: ./worker <server-host> <server-port> [K]        (K = parallel jobs, default 1)
 *
 * DESIGN: ONE thread, ONE poll() loop.  poll() watches
 *   (a) the TCP socket to the server        (RUN / CANCEL lines)
 *   (b) a "self-pipe" that signal handlers write one byte to  (SIGCHLD, SIGTERM)
 *   (c) the read end of every running job's output pipe
 * and wakes up at the nearest job deadline (the timeout timer).
 * No threads means no locks and no races.
 *
 * Rules implemented here:
 *   - run_job() is the ONLY place that calls fork().
 *   - child: setpgid(0,0), stdout+stderr -> ONE pipe, exec /bin/sh -c "<cmd>".
 *   - timeout / cancel / shutdown: kill(-pid, SIGKILL) kills the whole group.
 *   - the worker REMEMBERS why it killed (j->why) because waitpid cannot tell.
 *   - every child is reaped with waitpid(-1, WNOHANG) -> zero zombies.
 *   - every fd is closed (pipes are O_CLOEXEC) -> zero leaked descriptors.
 *   - SIGTERM: kill jobs, reap, REPORT them, BYE, exit - all within 2 s.
 *
 * Wire (see Step 1):  S->W  OK <wid> | RUN <id> <timeout> <cmd...> | CANCEL <id>
 *                     W->S  HELLO <K> | REPORT <id> <state-text> <nbytes>\n<bytes> | BYE */
#define _GNU_SOURCE                 /* pipe2(), O_CLOEXEC */
#include "common.h"
#include <signal.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/wait.h>
#include <sys/time.h>

#define SLOTS 		MAX_WORKER_K    /* never more jobs than the largest legal K */
#define SOCK_BUF	(2 * PROTO_LINE_MAX)

enum { WHY_NONE = 0, WHY_TIMEOUT, WHY_CANCEL, WHY_SHUTDOWN };

typedef struct {
    int       used;                 /* slot in use */
    char      id[JOB_ID_MAX];
    pid_t     pid;                  /* also the process-group id */
    int       rfd;                  /* read end of the output pipe, -1 once closed */
    long long deadline;             /* monotonic ms when the timeout fires */
    int       why;                  /* WHY_*: reason WE killed it */
    int       reaped;               /* waitpid collected it */
    int       status;               /* raw waitpid status */
    char     *out;                  /* captured stdout+stderr (capped at MAX_OUTPUT) */
    size_t    len, cap;
} wjob_t;

static wjob_t g_jobs[SLOTS];
static int    g_sock = -1;          /* connection to the server */
static int    g_sig[2] = { -1, -1 };/* self-pipe: [0] read, [1] write */
static volatile sig_atomic_t g_term = 0;
static int    g_lost   = 0;         /* server connection lost */
static int    g_notify = 1;         /* can we still report to the server? */
static char   g_in[SOCK_BUF];       /* bytes read from the server, not yet a full line */
static size_t g_inlen = 0;

/* ------------------------------------------------------------------ */
/* small helpers                                                       */
/* ------------------------------------------------------------------ */

static void say(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void say(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    fflush(stdout);
}

static long long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Signal handler: only async-signal-safe work: set a flag, poke the self-pipe. */
static void on_signal(int sig)
{
    int saved = errno;
    char c = 1;
    ssize_t r;

    if (sig == SIGTERM || sig == SIGINT)
        g_term = 1;
    r = write(g_sig[1], &c, 1);
    (void)r;
    errno = saved;
}

static int any_used(void)
{
    int i;
    for (i = 0; i < SLOTS; i++)
        if (g_jobs[i].used)
            return 1;
    return 0;
}

/* ------------------------------------------------------------------ */
/* reporting                                                           */
/* ------------------------------------------------------------------ */

/* REPORT <id> <state-text> <nbytes>\n + raw bytes.  Best effort: if the server is
 * gone or stuck (send timeout) we stop reporting but never hang. */
static void send_report(const char *id, const char *text, const char *data, size_t len)
{
    if (!g_notify)
        return;
    if (proto_send_fmt(g_sock, "%s %s %s %zu", MSG_REPORT, id, text, len) != 0 ||
        (len > 0 && proto_write_all(g_sock, data, len) != 0)) {
        fprintf(stderr, "worker: cannot report %s to the server\n", id);
        g_notify = 0;
    }
}

/* Turn the waitpid status + the reason we killed it into the state text.
 * THE KEY LINE: "WIFSIGNALED && why == WHY_TIMEOUT" is what makes a timeout kill
 * KILLED TIMEOUT instead of "KILLED SIGNAL 9" (or a fake DONE 0). */
static void classify(const wjob_t *j, char *buf, size_t n)
{
    if (WIFSIGNALED(j->status)) {
        if (j->why == WHY_TIMEOUT)
            snprintf(buf, n, "KILLED TIMEOUT");
        else if (j->why == WHY_CANCEL)
            snprintf(buf, n, "CANCELLED");
        else                                   /* shutdown, or killed by somebody else */
            state_to_text(JS_KILLED_SIGNAL, WTERMSIG(j->status), buf, n);
    } else if (j->why == WHY_CANCEL) {
        snprintf(buf, n, "CANCELLED");         /* user asked to cancel; that is the answer */
    } else {
        state_to_text(JS_DONE, WEXITSTATUS(j->status), buf, n);
    }
}

/* ------------------------------------------------------------------ */
/* output capture                                                      */
/* ------------------------------------------------------------------ */

/* Append to the job's buffer, silently dropping anything past MAX_OUTPUT.
 * We keep READING past the cap so the child never blocks on a full pipe. */
static void out_append(wjob_t *j, const char *p, size_t n)
{
    size_t room, need, nc;
    char *np;

    if (j->len >= MAX_OUTPUT)
        return;
    room = MAX_OUTPUT - j->len;
    if (n > room)
        n = room;
    need = j->len + n;
    if (need > j->cap) {
        nc = j->cap ? j->cap : 4096;
        while (nc < need)
            nc *= 2;
        if (nc > MAX_OUTPUT)
            nc = MAX_OUTPUT;
        np = realloc(j->out, nc);
        if (np == NULL)
            return;                            /* out of memory: drop this chunk */
        j->out = np;
        j->cap = nc;
    }
    memcpy(j->out + j->len, p, n);
    j->len += n;
}

static void close_rfd(wjob_t *j)
{
    if (j->rfd >= 0) {
        close(j->rfd);
        j->rfd = -1;
    }
}

/* One read from the job's pipe (called when poll says it is readable). */
static void pump(wjob_t *j)
{
    char chunk[65536];
    ssize_t r = read(j->rfd, chunk, sizeof chunk);

    if (r > 0)
        out_append(j, chunk, (size_t)r);
    else if (r == 0)
        close_rfd(j);                          /* EOF: every writer has closed */
    else if (errno != EINTR && errno != EAGAIN)
        close_rfd(j);
}

/* Read everything that is already in the pipe, then close it.  The pipe is
 * non-blocking, so this never waits (a background grandchild holding the pipe
 * open cannot make us hang). */
static void drain(wjob_t *j)
{
    char chunk[65536];

    while (j->rfd >= 0) {
        ssize_t r = read(j->rfd, chunk, sizeof chunk);
        if (r > 0)
            out_append(j, chunk, (size_t)r);
        else if (r < 0 && errno == EINTR)
            continue;
        else
            close_rfd(j);                      /* EOF or EAGAIN: nothing more now */
    }
}

/* ------------------------------------------------------------------ */
/* job lifecycle                                                       */
/* ------------------------------------------------------------------ */

/* The child is reaped: collect the output, report, free the slot. */
static void finish_job(wjob_t *j)
{
    char text[64];

    kill(-j->pid, SIGKILL);        /* nothing the job started may outlive it (ESRCH is fine) */
    drain(j);
    classify(j, text, sizeof text);
    say("worker: %s finished: %s (%zu bytes)\n", j->id, text, j->len);
    send_report(j->id, text, j->out ? j->out : "", j->len);
    free(j->out);
    memset(j, 0, sizeof *j);       /* used = 0 */
    j->rfd = -1;
}

/* Reap EVERY finished child: waitpid(-1, WNOHANG) in a loop = zero zombies. */
static void reap_children(void)
{
    for (;;) {
        int st, i;
        pid_t p = waitpid(-1, &st, WNOHANG);

        if (p < 0 && errno == EINTR)
            continue;
        if (p <= 0)
            break;                              /* nothing left to collect */
        for (i = 0; i < SLOTS; i++) {
            if (g_jobs[i].used && !g_jobs[i].reaped && g_jobs[i].pid == p) {
                g_jobs[i].reaped = 1;
                g_jobs[i].status = st;
                finish_job(&g_jobs[i]);
                break;
            }
        }
    }
}

/* The timer: any running job whose deadline has passed gets its group killed. */
static void check_timeouts(void)
{
    long long now = now_ms();
    int i;

    for (i = 0; i < SLOTS; i++) {
        wjob_t *j = &g_jobs[i];
        if (j->used && !j->reaped && j->why == WHY_NONE && j->deadline <= now) {
            j->why = WHY_TIMEOUT;               /* remember WHY before killing */
            kill(-j->pid, SIGKILL);             /* minus sign: the whole process group */
            say("worker: %s timed out, killed\n", j->id);
        }
    }
}

/* CANCEL <id> from the server. */
static void cancel_job(const char *id)
{
    int i;

    for (i = 0; i < SLOTS; i++) {
        wjob_t *j = &g_jobs[i];
        if (j->used && !j->reaped && strcmp(j->id, id) == 0) {
            j->why = WHY_CANCEL;                /* cancel wins over a pending timeout */
            kill(-j->pid, SIGKILL);
            say("worker: %s cancelled, killed\n", j->id);
            return;
        }
    }                                           /* unknown/finished: nothing to do */
}

/* The job could not even be started: tell the server honestly (exit 127 is what a
 * shell gives for "cannot execute"). */
static void fail_job(const char *id, const char *msg)
{
    fprintf(stderr, "worker: %s: %s\n", id, msg);
    send_report(id, "DONE 127", msg, strlen(msg));
}

/* THE ONLY FUNCTION THAT CALLS fork(). */
static void run_job(const char *id, int timeout, const char *cmd)
{
    int pfd[2], i;
    pid_t pid;
    wjob_t *j = NULL;

    for (i = 0; i < SLOTS; i++)
        if (!g_jobs[i].used) { j = &g_jobs[i]; break; }
    if (j == NULL) { fail_job(id, "worker has no free slot"); return; }

    /* O_CLOEXEC: no exec'd job ever inherits our pipe ends or other jobs' pipes. */
    if (pipe2(pfd, O_CLOEXEC) < 0) { fail_job(id, "pipe failed"); return; }

    fflush(stdout);
    fflush(stderr);                             /* no duplicated buffered text in the child */
    pid = fork();
    if (pid < 0) {
        close(pfd[0]);
        close(pfd[1]);
        fail_job(id, "fork failed");
        return;
    }

    if (pid == 0) {                             /* ---------- CHILD ---------- */
        int nul;

        setpgid(0, 0);                          /* own process group: pgid == pid */
        signal(SIGPIPE, SIG_DFL);               /* we ignore it; jobs like "yes|head" need it */
        nul = open("/dev/null", O_RDONLY | O_CLOEXEC);
        if (nul >= 0)
            dup2(nul, 0);                       /* a job must not read our terminal */
        dup2(pfd[1], 1);                        /* stdout -> pipe  } same pipe, so the order  */
        dup2(pfd[1], 2);                        /* stderr -> pipe  } of lines is preserved    */
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);   /* never split the command */
        _exit(127);                             /* exec failed */
    }

    /* ---------- PARENT ---------- */
    setpgid(pid, pid);                          /* also here: no race with the child */
    close(pfd[1]);                              /* closing rule: the writer end is the child's */
    fcntl(pfd[0], F_SETFL, O_NONBLOCK);

    memset(j, 0, sizeof *j);
    j->used     = 1;
    snprintf(j->id, sizeof j->id, "%s", id);
    j->pid      = pid;
    j->rfd      = pfd[0];
    j->deadline = now_ms() + (long long)timeout * 1000;
    j->why      = WHY_NONE;
    say("worker: started %s (pid %d, timeout %ds)\n", id, (int)pid, timeout);
}

/* ------------------------------------------------------------------ */
/* messages from the server                                            */
/* ------------------------------------------------------------------ */

static void handle_line(char *line)
{
    char *cur = line;
    char *verb = proto_token(&cur);

    if (verb == NULL)
        return;
    if (strcmp(verb, MSG_RUN) == 0) {
        char *id = proto_token(&cur);
        char *to = proto_token(&cur);
        char *cmd = proto_rest(&cur);            /* the command may contain spaces */
        long t;
        char *end;

        if (id == NULL || to == NULL || *cmd == '\0') {
            fprintf(stderr, "worker: malformed RUN ignored\n");
            return;
        }
        t = strtol(to, &end, 10);
        if (*end != '\0' || t < MIN_TIMEOUT || t > MAX_TIMEOUT) {
            fail_job(id, "bad timeout in RUN");
            return;
        }
        run_job(id, (int)t, cmd);
    } else if (strcmp(verb, MSG_CANCEL) == 0) {
        char *id = proto_token(&cur);
        if (id != NULL)
            cancel_job(id);
    } else {
        fprintf(stderr, "worker: unknown message '%s' ignored\n", verb);
    }
}

/* Socket is readable: read what is there (any amount) and handle every COMPLETE
 * line.  A partial line stays in g_in until the rest arrives
 * (one write is not one read). */
static void socket_readable(void)
{
    size_t start = 0, used;
    char *nl;
    ssize_t r = read(g_sock, g_in + g_inlen, sizeof g_in - g_inlen);

    if (r == 0) { g_lost = 1; return; }          /* server closed */
    if (r < 0) {
        if (errno != EINTR && errno != EAGAIN)
            g_lost = 1;
        return;
    }
    g_inlen += (size_t)r;

    while ((nl = memchr(g_in + start, '\n', g_inlen - start)) != NULL) {
        *nl = '\0';
        handle_line(g_in + start);
        start = (size_t)(nl - g_in) + 1;
    }
    used = g_inlen - start;
    memmove(g_in, g_in + start, used);
    g_inlen = used;
    if (g_inlen == sizeof g_in) {                /* a line that never ends: protocol error */
        fprintf(stderr, "worker: line from server too long\n");
        g_lost = 1;
    }
}

/* ------------------------------------------------------------------ */
/* shutdown (SIGTERM, or the server vanished)                          */
/* ------------------------------------------------------------------ */

static void shutdown_worker(void)
{
    struct timeval tv;
    int i, tries;

    alarm(SHUTDOWN_LIMIT_SEC);                   /* backstop: we exit within 2 s no matter what */
    tv.tv_sec = 0;
    tv.tv_usec = 500000;
    setsockopt(g_sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    if (g_lost)
        g_notify = 0;                            /* nobody to report to */

    for (i = 0; i < SLOTS; i++) {                /* 1. kill every running job's group */
        wjob_t *j = &g_jobs[i];
        if (j->used && !j->reaped) {
            if (j->why != WHY_CANCEL)
                j->why = WHY_SHUTDOWN;
            kill(-j->pid, SIGKILL);
        }
    }
    for (tries = 0; tries < 150 && any_used(); tries++) {   /* 2. reap them (+ REPORT) */
        reap_children();
        if (!any_used())
            break;
        usleep(10000);
    }
    if (g_notify)                                /* 3. say goodbye */
        proto_send_fmt(g_sock, "%s", MSG_BYE);
    close(g_sock);
    say("worker: shut down\n");
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

int main(int argc, char **argv)
{
    struct sigaction sa;
    struct timeval tv;
    char line[PROTO_LINE_MAX + 4], *cur, *tok;
    long port, K = DEFAULT_K;
    char *end;
    int i, r;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: worker <server-host> <server-port> [K]\n");
        return 1;
    }
    port = strtol(argv[2], &end, 10);
    if (*end != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "worker: bad port '%s'\n", argv[2]);
        return 1;
    }
    if (argc == 4) {
        K = strtol(argv[3], &end, 10);
        if (*end != '\0' || K < 1 || K > MAX_WORKER_K) {
            fprintf(stderr, "worker: K must be 1..%d\n", MAX_WORKER_K);
            return 1;
        }
    }
    for (i = 0; i < SLOTS; i++)
        g_jobs[i].rfd = -1;

    /* self-pipe + signal handlers (before connecting, so SIGTERM is never lost) */
    if (pipe2(g_sig, O_CLOEXEC | O_NONBLOCK) < 0) {
        perror("worker: pipe2");
        return 1;
    }
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);                    /* a dead server gives EPIPE, not death */

    /* connect + handshake: HELLO <K>  ->  OK <worker-id> */
    g_sock = proto_connect(argv[1], (int)port);
    if (g_sock < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%ld\n", argv[1], port);
        return 1;
    }
    fcntl(g_sock, F_SETFD, FD_CLOEXEC);          /* jobs must not inherit the server socket */
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    setsockopt(g_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(g_sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

    if (proto_send_fmt(g_sock, "%s %ld", MSG_HELLO, K) != 0) {
        fprintf(stderr, "worker: cannot connect to %s:%ld\n", argv[1], port);
        return 1;
    }
    r = proto_read_line(g_sock, line, sizeof line);   /* byte-wise: eats nothing after the line */
    cur = line;
    tok = (r >= 0) ? proto_token(&cur) : NULL;
    if (tok == NULL || strcmp(tok, MSG_OK) != 0) {
        fprintf(stderr, "worker: server refused registration: %s\n", r >= 0 ? line : "no answer");
        close(g_sock);
        return 1;
    }
    tv.tv_sec = 0;
    setsockopt(g_sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);   /* 0 = no receive timeout */
    say("worker: connected to %s:%ld, K=%ld\n", argv[1], port, K);

    /* ---------- the event loop ---------- */
    while (!g_term && !g_lost) {
        struct pollfd pf[2 + SLOTS];
        int slot_of[2 + SLOTS];
        int n = 0, t = 1000, k;
        long long now = now_ms();

        pf[n].fd = g_sock;   pf[n].events = POLLIN; slot_of[n++] = -1;
        pf[n].fd = g_sig[0]; pf[n].events = POLLIN; slot_of[n++] = -1;
        for (k = 0; k < SLOTS; k++) {
            wjob_t *j = &g_jobs[k];
            if (!j->used)
                continue;
            if (j->rfd >= 0) {
                pf[n].fd = j->rfd; pf[n].events = POLLIN; slot_of[n++] = k;
            }
            if (!j->reaped && j->why == WHY_NONE) {       /* wake up for the nearest deadline */
                long long d = j->deadline - now;
                if (d < 0) d = 0;
                if (d < t) t = (int)d;
            }
        }

        r = poll(pf, (nfds_t)n, t);
        if (r < 0 && errno != EINTR) {
            perror("worker: poll");
            break;
        }
        if (r > 0) {
            if (pf[1].revents & POLLIN) {                  /* empty the self-pipe */
                char sink[64];
                while (read(g_sig[0], sink, sizeof sink) > 0)
                    ;
            }
            for (k = 2; k < n; k++)                        /* job output first ... */
                if (pf[k].revents & (POLLIN | POLLHUP | POLLERR))
                    pump(&g_jobs[slot_of[k]]);
            if (pf[0].revents & (POLLIN | POLLHUP | POLLERR))
                socket_readable();                         /* ... then new RUN/CANCEL */
        }
        reap_children();                                   /* every pass: cheap, no zombies */
        check_timeouts();
    }

    if (g_lost)
        say("worker: connection to server lost, stopping\n");
    else
        say("worker: SIGTERM received, stopping\n");
    shutdown_worker();
    return g_lost ? 1 : 0;
}
