/* src/journal_mgr.c - THE job table + THE journal.   Team 6.
 * Owner: Nizomxonov Javohir.
 *
 * Rules (Details 1 "three design rules" + Details 2):
 *   - All job records live in ONE table (g_jobs).
 *   - Every state change goes through ONE function: jt_set_state().
 *   - jt_set_state():  1. write the line to jobs.log (fsync)   <- FIRST
 *                      2. apply(line) to the in-memory table   <- SECOND
 *                      (the caller answers the client)         <- LAST
 *   - apply() only changes the table, it NEVER writes the journal. At start we
 *     call apply() alone on every old line, so the replay does not rewrite them.
 *   - Locking: one global mutex (jt_lock/jt_unlock). Callers hold it around
 *     every jt_* call except jt_open/jt_close, so the order of lines in the file
 *     is the order of the changes.
 *
 * Journal lines (see Step 1):  SUBMIT <id> <timeout> <prio> <command...>
 *                              STATE  <id> <state-text>
 */
#include "common.h"
#include "journal.h"          /* the course's file, unchanged */
#include <sys/stat.h>
#include <fcntl.h>

static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_cond = PTHREAD_COND_INITIALIZER;   /* "a job became terminal" */

static job_t       **g_jobs     = NULL;   /* pointers: a job_t* never moves when the table grows */
static int           g_n        = 0;
static int           g_cap      = 0;
static unsigned long g_next_seq = 1;      /* next id number; only ever grows */
static int           g_jfd      = -1;     /* journal, open for append */

void jt_lock(void)   { pthread_mutex_lock(&g_lock); }
void jt_unlock(void) { pthread_mutex_unlock(&g_lock); }

/* ------------------------------------------------------------------ */
/* the table                                                           */
/* ------------------------------------------------------------------ */

int jt_count(void) { return g_n; }

job_t *jt_at(int i)
{
    return (i >= 0 && i < g_n) ? g_jobs[i] : NULL;
}

job_t *jt_find(const char *id)
{
    unsigned long seq;
    int i;

    if (id == NULL || job_id_parse(id, &seq) != 0)
        return NULL;
    for (i = 0; i < g_n; i++)
        if (g_jobs[i]->seq == seq && strcmp(g_jobs[i]->id, id) == 0)
            return g_jobs[i];
    return NULL;
}

static job_t *table_add(unsigned long seq, int timeout, int prio, const char *cmd)
{
    job_t *j;

    if (g_n == g_cap) {
        int nc = g_cap ? g_cap * 2 : 64;
        job_t **np = realloc(g_jobs, (size_t)nc * sizeof *np);
        if (np == NULL)
            return NULL;
        g_jobs = np;
        g_cap = nc;
    }
    j = calloc(1, sizeof *j);
    if (j == NULL)
        return NULL;
    j->seq = seq;
    job_id_format(seq, j->id, sizeof j->id);
    j->timeout  = timeout;
    j->prio     = prio;
    snprintf(j->cmd, sizeof j->cmd, "%s", cmd);
    j->state    = JS_QUEUED;
    j->enq_time = now_sec();              /* aging starts now (also after a replay) */
    g_jobs[g_n++] = j;
    return j;
}

/* ------------------------------------------------------------------ */
/* apply(): journal line -> table.  Never writes the journal.          */
/* ------------------------------------------------------------------ */

static int parse_int(const char *s, long lo, long hi, long *out)
{
    char *end;
    long v;

    if (s == NULL || *s == '\0')
        return -1;
    v = strtol(s, &end, 10);
    if (*end != '\0' || v < lo || v > hi)
        return -1;
    *out = v;
    return 0;
}

static void apply(const char *line)
{
    char buf[JOURNAL_LINE], *cur = buf, *verb, *id;
    unsigned long seq;

    snprintf(buf, sizeof buf, "%s", line);
    verb = proto_token(&cur);
    id   = proto_token(&cur);
    if (verb == NULL || id == NULL || job_id_parse(id, &seq) != 0)
        return;                                         /* not understood: skipped */

    if (strcmp(verb, "SUBMIT") == 0) {
        char *to = proto_token(&cur);
        char *pr = proto_token(&cur);
        char *cmd = proto_rest(&cur);
        long t, p;

        if (parse_int(to, MIN_TIMEOUT, MAX_TIMEOUT, &t) != 0 ||
            parse_int(pr, MIN_PRIO, MAX_PRIO, &p) != 0 ||
            *cmd == '\0' || strlen(cmd) > MAX_CMD_LEN)
            return;
        if (seq >= g_next_seq)
            g_next_seq = seq + 1;                       /* ids never repeat, even after a crash */
        if (jt_find(id) == NULL)                        /* duplicate SUBMIT: ignored */
            (void)table_add(seq, (int)t, (int)p, cmd);
    } else if (strcmp(verb, "STATE") == 0) {
        job_state_t st;
        int detail;
        job_t *j = jt_find(id);

        if (j == NULL || state_from_text(proto_rest(&cur), &st, &detail) != 0)
            return;
        if (state_is_terminal(j->state))
            return;                                     /* a finished job is final */
        j->state  = st;                                 /* the ONLY place job->state is written */
        j->detail = detail;
        if (st == JS_QUEUED) {
            j->enq_time = now_sec();
            j->worker_id = 0;
            j->cancel_requested = 0;
        }
    }
}

/* ------------------------------------------------------------------ */
/* open / replay / close                                               */
/* ------------------------------------------------------------------ */

int jt_open(const char *journal_path)
{
    char line[JOURNAL_LINE];
    int r, i;

    if (mkdir(OUT_DIR, 0755) != 0 && errno != EEXIST) {
        perror("server: mkdir out");
        return -1;
    }

    /* 1. replay: read jobs.log from the top, apply() every line. No journal yet = empty table. */
    r = journal_read_open(journal_path);
    while (journal_next(r, line, sizeof line) == 1)
        apply(line);
    journal_read_close(r);

    /* 2. every RUNNING job goes back to QUEUED (in memory; it runs again from the start). */
    for (i = 0; i < g_n; i++) {
        if (g_jobs[i]->state == JS_RUNNING) {
            g_jobs[i]->state = JS_QUEUED;
            g_jobs[i]->worker_id = 0;
            g_jobs[i]->enq_time = now_sec();
        }
    }

    /* 3. only now open for appending (this also cuts off a torn last line). */
    g_jfd = journal_open(journal_path);
    if (g_jfd < 0) {
        perror("server: cannot open journal");
        return -1;
    }
    return 0;
}

void jt_close(void)
{
    if (g_jfd >= 0) {
        close(g_jfd);
        g_jfd = -1;
    }
}

/* ------------------------------------------------------------------ */
/* the two writers: submit and set_state. WRITE FIRST, THEN APPLY.     */
/* ------------------------------------------------------------------ */

job_t *jt_submit(int timeout, int prio, const char *cmd)
{
    char line[JOURNAL_LINE], id[JOB_ID_MAX];
    unsigned long seq;

    if (g_jfd < 0 || cmd == NULL || cmd[0] == '\0' || strlen(cmd) > MAX_CMD_LEN ||
        strchr(cmd, '\n') != NULL || timeout < MIN_TIMEOUT || timeout > MAX_TIMEOUT ||
        prio < MIN_PRIO || prio > MAX_PRIO)
        return NULL;

    seq = g_next_seq++;           /* consumed even if the write fails: an id is never reused */
    job_id_format(seq, id, sizeof id);
    snprintf(line, sizeof line, "SUBMIT %s %d %d %.*s", id, timeout, prio, MAX_CMD_LEN, cmd);

    if (journal_append(g_jfd, line) != 0)    /* 1. the line is on the disk ... */
        return NULL;
    apply(line);                             /* 2. ... then the table changes */
    return jt_find(id);
}

int jt_set_state(job_t *j, job_state_t st, int detail)
{
    char text[64], line[JOURNAL_LINE];

    if (j == NULL || g_jfd < 0)
        return -1;
    if (state_is_terminal(j->state))
        return -1;                           /* final: no change, nothing journalled */
    state_to_text(st, detail, text, sizeof text);
    snprintf(line, sizeof line, "STATE %s %s", j->id, text);

    if (journal_append(g_jfd, line) != 0)    /* 1. journal first */
        return -1;                           /* journal failed: table unchanged */
    apply(line);                             /* 2. then the table */
    pthread_cond_broadcast(&g_cond);         /* wakes a cancel that waits for the worker */
    return 0;
}

int jt_wait_terminal(job_t *j, int ms)
{
    struct timespec ts;

    clock_gettime(CLOCK_REALTIME, &ts);      /* pthread_cond_timedwait uses the realtime clock */
    ts.tv_sec  += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    while (!state_is_terminal(j->state))
        if (pthread_cond_timedwait(&g_cond, &g_lock, &ts) == ETIMEDOUT)
            break;
    return state_is_terminal(j->state);
}

/* ------------------------------------------------------------------ */
/* output files: out/<id>.out                                          */
/* ------------------------------------------------------------------ */

/* tmp file + fsync + rename: after a crash the file is either whole or absent. */
int jt_save_output(const job_t *j, const char *data, size_t len)
{
    char tmp[256], fin[256];
    size_t off = 0;
    int fd, dfd;

    if (len > (size_t)MAX_OUTPUT)
        len = MAX_OUTPUT;
    snprintf(fin, sizeof fin, "%s/%s.out", OUT_DIR, j->id);
    snprintf(tmp, sizeof tmp, "%s/%s.out.tmp", OUT_DIR, j->id);

    fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    while (off < len) {
        ssize_t w = write(fd, data + off, len - off);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            close(fd);
            unlink(tmp);
            return -1;
        }
        off += (size_t)w;
    }
    if (fsync(fd) != 0 || close(fd) != 0 || rename(tmp, fin) != 0) {
        unlink(tmp);
        return -1;
    }
    dfd = open(OUT_DIR, O_RDONLY);           /* make the rename itself durable */
    if (dfd >= 0) {
        fsync(dfd);
        close(dfd);
    }
    return 0;
}

long jt_load_output(const job_t *j, char **out)
{
    char path[256], *buf;
    struct stat sb;
    size_t size, off = 0;
    int fd;

    *out = NULL;
    snprintf(path, sizeof path, "%s/%s.out", OUT_DIR, j->id);
    fd = open(path, O_RDONLY);
    if (fd < 0)
        return -1;
    if (fstat(fd, &sb) != 0) {
        close(fd);
        return -1;
    }
    size = (size_t)sb.st_size;
    if (size > (size_t)MAX_OUTPUT)
        size = MAX_OUTPUT;
    buf = malloc(size + 1);
    if (buf == NULL) {
        close(fd);
        return -1;
    }
    while (off < size) {
        ssize_t r = read(fd, buf + off, size - off);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        off += (size_t)r;
    }
    close(fd);
    *out = buf;
    return (long)off;
}
