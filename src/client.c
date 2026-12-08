/* src/client.c - Team 6 job-runner client.  Owner: Nematov Nurmuhammad.
 *
 * Usage:  ./client <host> <port> submit "<command>" <timeout> [priority]
 *         ./client <host> <port> status <id>
 *         ./client <host> <port> cancel <id>
 *         ./client <host> <port> fetch  <id>
 *
 * One request, one answer, exit.  Exit codes (Details 1 §5.3):
 *   0 ok | 1 refused / not finished / already finished / bad usage
 *   2 unknown id | 3 cannot connect (or the server vanished mid-request)
 *
 * Uses our own proto_connect() and proto_read_line() from common.h instead of
 * net.h's client_connect() (it calls exit(1) on failure, but the contract
 * needs exit 3) and read_line() (it cannot tell a torn line from a whole one).
 * Build: part of the root Makefile, target "client". */
#include "common.h"
#include <signal.h>
#include <sys/time.h>

#define REPLY_MAX        (PROTO_LINE_MAX + 4)
#define RECV_TIMEOUT_SEC 30   /* a silent server must not hang us forever */
#define MAX_ID_LEN       64

static const char *g_host = "";
static int         g_port = 0;

/* ------------------------------------------------------------------ */
/* Fatal helpers                                                       */
/* ------------------------------------------------------------------ */

/* Connect failed, or the connection died mid-request: exit code 3. */
static void die_noconnect(void)
{
    fprintf(stderr, "client: cannot connect to %s:%d\n", g_host, g_port);
    exit(EXIT_NOCONNECT);
}

static void usage(void)
{
    fprintf(stderr,
        "usage: client <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "       client <host> <port> status <id>\n"
        "       client <host> <port> cancel <id>\n"
        "       client <host> <port> fetch  <id>\n");
    exit(EXIT_REFUSED);
}

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

/* Strict integer parse: whole string, within [lo, hi]. 0 ok, -1 bad. */
static int parse_long(const char *s, long lo, long hi, long *out)
{
    char *end;
    long v;

    if (s == NULL || *s == '\0')
        return -1;
    errno = 0;
    v = strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < lo || v > hi)
        return -1;
    *out = v;
    return 0;
}

/* An id must be one printable token, or it would break the one-line protocol. */
static int id_is_sane(const char *id)
{
    size_t i, n = strlen(id);

    if (n == 0 || n > MAX_ID_LEN)
        return 0;
    for (i = 0; i < n; i++)
        if ((unsigned char)id[i] <= ' ')
            return 0;
    return 1;
}

/* Write all bytes to stdout (fd 1). Plain write(): proto_write_all uses send(),
 * which only works on sockets. Returns 0 or -1. */
static int out_write_all(const char *p, size_t n)
{
    while (n > 0) {
        ssize_t w = write(STDOUT_FILENO, p, n);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* Reply handling                                                      */
/* ------------------------------------------------------------------ */

/* Read one reply line. A dead server, a torn line or a timeout means exit 3. */
static void read_reply(int fd, char *buf, int size)
{
    int r = proto_read_line(fd, buf, size);

    if (r == -1)
        die_noconnect();
    if (r == -2) {
        fprintf(stderr, "client: reply from server too long\n");
        exit(EXIT_REFUSED);
    }
}

/* Split "OK <rest>" or "ERR <code> <rest>".
 * Returns 1 for OK (*rest set), 0 for ERR (*code and *rest set),
 * -1 if the line is neither. Modifies buf in place. */
static int parse_reply(char *buf, char **code, char **rest)
{
    char *cur = buf;
    char *tok = proto_token(&cur);

    *code = (char *)"";
    *rest = (char *)"";
    if (tok == NULL)
        return -1;
    if (strcmp(tok, MSG_OK) == 0) {
        *rest = proto_rest(&cur);
        return 1;
    }
    if (strcmp(tok, MSG_ERR) == 0) {
        tok = proto_token(&cur);
        if (tok != NULL)
            *code = tok;
        *rest = proto_rest(&cur);
        return 0;
    }
    return -1;
}

/* Turn an "ERR <code> ..." reply into the exact output and exit code of the
 * contract. `id` is the id exactly as the user typed it. */
static int handle_err(const char *code, const char *rest, const char *id)
{
    if (strcmp(code, ERR_UNKNOWN) == 0) {
        printf("%s UNKNOWN\n", id);                   /* stdout, exit 2 */
        return EXIT_UNKNOWN;
    }
    if (strcmp(code, ERR_FINISHED) == 0) {
        printf("%s ALREADY FINISHED\n", id);          /* cancel of a finished job */
        return EXIT_REFUSED;
    }
    if (strcmp(code, ERR_NOTFINISHED) == 0) {
        fprintf(stderr, "%s NOT FINISHED\n", id);     /* fetch: stdout stays empty */
        return EXIT_REFUSED;
    }
    fprintf(stderr, "client: server error %s %s\n", code, rest);
    return EXIT_REFUSED;
}

static int bad_reply(void)
{
    fprintf(stderr, "client: unexpected reply from server\n");
    return EXIT_REFUSED;
}

/* ------------------------------------------------------------------ */
/* The four verbs                                                      */
/* ------------------------------------------------------------------ */

/* SUBMIT <timeout> <prio> <command...>   ->   OK <id> */
static int do_submit(int fd, long timeout, long prio, const char *cmd)
{
    char buf[REPLY_MAX], *code, *rest, *cur, *id;
    int kind;

    if (proto_send_fmt(fd, "%s %ld %ld %s", MSG_SUBMIT, timeout, prio, cmd) != 0)
        die_noconnect();
    read_reply(fd, buf, sizeof buf);
    kind = parse_reply(buf, &code, &rest);
    if (kind < 0)
        return bad_reply();
    if (kind == 0) {
        fprintf(stderr, "client: submit refused: %s %s\n", code, rest);
        return EXIT_REFUSED;
    }
    cur = rest;
    id = proto_token(&cur);
    if (id == NULL)
        return bad_reply();
    printf("%s\n", id);                               /* the id alone on one line */
    return EXIT_OK;
}

/* STATUS <id> -> OK <id> <state...>      CANCEL <id> -> OK <id> CANCELLED
 * Both just print the text after "OK ". */
static int do_idverb(int fd, const char *msg, const char *id)
{
    char buf[REPLY_MAX], *code, *rest;
    int kind;

    if (proto_send_fmt(fd, "%s %s", msg, id) != 0)
        die_noconnect();
    read_reply(fd, buf, sizeof buf);
    kind = parse_reply(buf, &code, &rest);
    if (kind < 0)
        return bad_reply();
    if (kind == 0)
        return handle_err(code, rest, id);
    printf("%s\n", rest);
    return EXIT_OK;
}

/* FETCH <id> -> "OK <nbytes>\n" + exactly nbytes raw bytes (no final newline).
 * The length prefix tells us where the answer ends; we stream it to stdout in
 * chunks, so a 1 MiB output never needs a 1 MiB buffer. */
static int do_fetch(int fd, const char *id)
{
    char buf[REPLY_MAX], *code, *rest, *end;
    char chunk[8192];
    unsigned long left;
    int kind;

    if (proto_send_fmt(fd, "%s %s", MSG_FETCH, id) != 0)
        die_noconnect();
    read_reply(fd, buf, sizeof buf);
    kind = parse_reply(buf, &code, &rest);
    if (kind < 0)
        return bad_reply();
    if (kind == 0)
        return handle_err(code, rest, id);

    errno = 0;
    left = strtoul(rest, &end, 10);
    if (errno != 0 || end == rest || *end != '\0')
        return bad_reply();

    while (left > 0) {
        size_t want = left < sizeof chunk ? (size_t)left : sizeof chunk;
        ssize_t r = read(fd, chunk, want);

        if (r == 0)
            die_noconnect();              /* server died before sending all bytes */
        if (r < 0) {
            if (errno == EINTR)
                continue;
            die_noconnect();
        }
        if (out_write_all(chunk, (size_t)r) != 0) {
            perror("client: write to stdout");
            return EXIT_REFUSED;
        }
        left -= (unsigned long)r;
    }
    return EXIT_OK;
}

/* ------------------------------------------------------------------ */
/* main: validate arguments, connect, dispatch                         */
/* ------------------------------------------------------------------ */

int main(int argc, char **argv)
{
    long port, timeout = 0, prio = DEFAULT_PRIO;
    const char *verb, *cmd = NULL, *id = NULL;
    struct timeval tv;
    int fd, rc;

    signal(SIGPIPE, SIG_IGN);       /* a closed pipe on stdout gives EPIPE, not death */

    if (argc < 4)
        usage();
    g_host = argv[1];
    if (parse_long(argv[2], 1, 65535, &port) != 0) {
        fprintf(stderr, "client: bad port '%s'\n", argv[2]);
        return EXIT_REFUSED;
    }
    g_port = (int)port;
    verb = argv[3];

    /* Validate everything BEFORE connecting, so garbage never reaches the wire. */
    if (strcmp(verb, "submit") == 0) {
        if (argc < 6 || argc > 7)
            usage();
        cmd = argv[4];
        if (cmd[0] == '\0' || strlen(cmd) > MAX_CMD_LEN || strchr(cmd, '\n') != NULL) {
            fprintf(stderr, "client: command must be 1..%d bytes, one line\n", MAX_CMD_LEN);
            return EXIT_REFUSED;
        }
        if (parse_long(argv[5], MIN_TIMEOUT, MAX_TIMEOUT, &timeout) != 0) {
            fprintf(stderr, "client: timeout must be a whole number of seconds, %d..%d\n",
                    MIN_TIMEOUT, MAX_TIMEOUT);
            return EXIT_REFUSED;
        }
        if (argc == 7 && parse_long(argv[6], MIN_PRIO, MAX_PRIO, &prio) != 0) {
            fprintf(stderr, "client: priority must be an integer %d..%d\n",
                    MIN_PRIO, MAX_PRIO);
            return EXIT_REFUSED;
        }
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        if (argc != 5)
            usage();
        id = argv[4];
        if (!id_is_sane(id)) {      /* cannot be an id we ever issued */
            printf("%s UNKNOWN\n", id);
            return EXIT_UNKNOWN;
        }
    } else {
        usage();
    }

    fd = proto_connect(g_host, g_port);
    if (fd < 0)
        die_noconnect();

    tv.tv_sec = RECV_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    if (strcmp(verb, "submit") == 0)
        rc = do_submit(fd, timeout, prio, cmd);
    else if (strcmp(verb, "status") == 0)
        rc = do_idverb(fd, MSG_STATUS, id);
    else if (strcmp(verb, "cancel") == 0)
        rc = do_idverb(fd, MSG_CANCEL, id);
    else
        rc = do_fetch(fd, id);

    close(fd);                      /* no leaked descriptor */
    return rc;
}
