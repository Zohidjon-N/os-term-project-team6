#!/usr/bin/env bash
# tests/run_tests.sh - Team 6 self-check. Owner: Pardayev Abbosbek.
#
# Runs rows 1-12 of Details 1 section 5.4 and row 13 of Details 2 section 4, unattended,
# on 127.0.0.1. Prints PASS/FAIL per check and a summary; exit status 0 = all passed.
#
#   bash tests/run_tests.sh            (from anywhere; it finds the repository root)
#   PORT=5001 bash tests/run_tests.sh  (if 5000 is busy)
#
# The server runs in a scratch directory, so jobs.log and out/ never touch the repo.
# Total run time: about 2 minutes.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-5000}"
HOST=127.0.0.1
WORK="$(mktemp -d)"
PASS=0
FAIL=0
SPID=""
WPID=""

# ---------------------------------------------------------------- helpers
cl()  { "$ROOT/client" "$HOST" "$PORT" "$@"; }          # $C in the specification
ms()  { date +%s%3N; }                                  # milliseconds
st()  { cl status "$1" 2>/dev/null | head -n1; }        # first line of status

ok()   { PASS=$((PASS + 1)); echo "  PASS  row $1: $2"; }
bad()  { FAIL=$((FAIL + 1)); echo "  FAIL  row $1: $2"; }
check() {                                               # check ROW "text" command args...
    local row="$1" text="$2"
    shift 2
    if "$@"; then ok "$row" "$text"; else bad "$row" "$text"; fi
}

# wait_state ID EXTENDED-REGEX SECONDS : poll status until it matches
wait_state() {
    local end=$(( $(ms) + $3 * 1000 ))
    while [ "$(ms)" -lt "$end" ]; do
        st "$1" | grep -Eq "$2" && return 0
        sleep 0.2
    done
    return 1
}

none_running() { ! pgrep -xf "$1" > /dev/null; }        # exact whole-command-line match

alive() {                                               # exited-but-unreaped (Z) counts as gone
    local s
    s="$(ps -o stat= -p "$1" 2>/dev/null)"
    [ -n "$s" ] && [ "${s#Z}" = "$s" ]
}

# wait_exit PID MAXMS : wait until PID has exited; sets ELAPSED (ms); reaps it
wait_exit() {
    local t0 end
    t0="$(ms)"
    end=$(( t0 + $2 ))
    while alive "$1" && [ "$(ms)" -lt "$end" ]; do sleep 0.05; done
    ELAPSED=$(( $(ms) - t0 ))
    if alive "$1"; then return 1; fi
    wait "$1" 2>/dev/null
    return 0
}

start_server() {                                        # start_server LOGFILE
    ( cd "$WORK" && exec "$ROOT/server" "$PORT" > "$1" 2>&1 ) &
    SPID=$!
}
start_worker() {                                        # start_worker LOGFILE K
    ( exec "$ROOT/worker" "$HOST" "$PORT" "$2" > "$1" 2>&1 ) &
    WPID=$!
}

count_fds()  { ls "/proc/$1/fd" 2>/dev/null | wc -l; }
zombies_of() { ps -o pid=,ppid=,stat=,comm= --ppid "$1" 2>/dev/null | awk '$3 ~ /^Z/'; }
no_zombies_of() { [ -z "$(zombies_of "$1")" ]; }
no_sh_sleep_zombies() { [ -z "$(ps -eo stat=,comm= | awk '$1 ~ /^Z/ && ($2=="sleep" || $2=="sh")')" ]; }

wait_line() {                                           # wait_line FILE TEXT SECONDS
    local end=$(( $(ms) + $3 * 1000 ))
    while [ "$(ms)" -lt "$end" ]; do
        grep -qF "$2" "$1" 2>/dev/null && return 0
        sleep 0.2
    done
    return 1
}

cleanup() {
    [ -n "$SPID" ] && kill -9 "$SPID" 2>/dev/null
    [ -n "$WPID" ] && kill -9 "$WPID" 2>/dev/null
    pkill -f "^nc $HOST $PORT" 2>/dev/null
    pkill -f "^sleep (100|30|20|12|3|2|4)$" 2>/dev/null
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "== Team 6 self-check (port $PORT, scratch dir $WORK) =="

# ---------------------------------------------------------------- row 1
echo "-- row 1: make, start server and worker"
( cd "$ROOT" && make clean > /dev/null 2>&1; make > "$WORK/make.log" 2>&1 )
check 1 "make builds server, worker and client in the root" \
    test -x "$ROOT/server" -a -x "$ROOT/worker" -a -x "$ROOT/client"
check 1 "make printed no warnings" test "$(grep -c 'warning' "$WORK/make.log")" = 0
start_server "$WORK/server.out"
check 1 "server prints 'server: listening on port $PORT'" \
    wait_line "$WORK/server.out" "server: listening on port $PORT" 3
start_worker "$WORK/worker.out" 1         # only after the server listens
check 1 "worker prints 'worker: connected to $HOST:$PORT, K=1'" \
    wait_line "$WORK/worker.out" "worker: connected to $HOST:$PORT, K=1" 3
sleep 0.5

# ---------------------------------------------------------------- row 2
echo "-- row 2: echo hello"
ID="$(cl submit "echo hello" 10)"; RC=$?
check 2 "submit prints a job id (T6-n) and exits 0" \
    bash -c "[ $RC -eq 0 ] && [[ '$ID' =~ ^T6-[0-9]+\$ ]]"
sleep 2
check 2 "status is '$ID DONE 0'" test "$(st "$ID")" = "$ID DONE 0"
cl fetch "$ID" > "$WORK/f2" 2>/dev/null
check 2 "fetch returns exactly 'hello' + newline" cmp -s "$WORK/f2" <(printf 'hello\n')

# ---------------------------------------------------------------- row 3
echo "-- row 3: exit 3 and ls /nonexistent"
I3A="$(cl submit "exit 3" 10)"
I3B="$(cl submit "ls /nonexistent" 10)"
wait_state "$I3A" ' DONE ' 6; wait_state "$I3B" ' DONE ' 6
check 3 "'exit 3' -> DONE 3" test "$(st "$I3A")" = "$I3A DONE 3"
check 3 "'ls /nonexistent' -> DONE 2" test "$(st "$I3B")" = "$I3B DONE 2"
cl fetch "$I3B" > "$WORK/f3" 2>/dev/null
check 3 "fetched output contains 'No such file' (stderr was captured)" grep -q "No such file" "$WORK/f3"
cl fetch "$I3A" > "$WORK/f3a" 2>/dev/null
check 3 "fetch of 'exit 3' is empty, exit 0" test ! -s "$WORK/f3a"

# ---------------------------------------------------------------- row 4
echo "-- row 4: timeout kills the whole process group"
I4="$(cl submit "sleep 100" 2)"
sleep 4
check 4 "status is '$I4 KILLED TIMEOUT'" test "$(st "$I4")" = "$I4 KILLED TIMEOUT"
check 4 "no 'sleep 100' left (pgrep -xf)" none_running "sleep 100"

# ---------------------------------------------------------------- row 5
echo "-- row 5: cancel a running job"
I5="$(cl submit "sleep 30" 60)"
sleep 1
check 5 "status is '$I5 RUNNING'" test "$(st "$I5")" = "$I5 RUNNING"
OUT5="$(cl cancel "$I5" 2>/dev/null | head -n1)"
check 5 "cancel prints '$I5 CANCELLED'" test "$OUT5" = "$I5 CANCELLED"
check 5 "status is '$I5 CANCELLED'" test "$(st "$I5")" = "$I5 CANCELLED"
sleep 0.5
check 5 "no 'sleep 30' left" none_running "sleep 30"
cl cancel "$I5" > /dev/null 2>&1
check 5 "cancel of a CANCELLED job is idempotent (exit 0)" test $? -eq 0
cl cancel "$ID" > "$WORK/c5" 2>/dev/null; RC5=$?
check 5 "cancel of a finished job: '$ID ALREADY FINISHED', exit 1" \
    bash -c "[ $RC5 -eq 1 ] && [ \"\$(head -n1 '$WORK/c5')\" = '$ID ALREADY FINISHED' ]"

# ---------------------------------------------------------------- row 6
echo "-- row 6: K=1, three 'sleep 3' jobs never run together"
J1="$(cl submit "sleep 3" 20)"; J2="$(cl submit "sleep 3" 20)"; J3="$(cl submit "sleep 3" 20)"
MAX=0
END=$(( $(ms) + 12000 ))
ALLDONE=0
while [ "$(ms)" -lt "$END" ]; do
    N="$(pgrep -xfc "sleep 3")"
    [ "$N" -gt "$MAX" ] && MAX="$N"
    if [ "$(st "$J1")" = "$J1 DONE 0" ] && [ "$(st "$J2")" = "$J2 DONE 0" ] && \
       [ "$(st "$J3")" = "$J3 DONE 0" ]; then ALLDONE=1; break; fi
    sleep 0.5
done
check 6 "never more than 1 'sleep 3' at once (max seen: $MAX)" test "$MAX" -le 1
check 6 "all three DONE 0 within 12 s" test "$ALLDONE" = 1

# ---------------------------------------------------------------- row 7
echo "-- row 7: eight clients in the same second"
rm -f "$WORK"/c7_*
T0="$(ms)"
PIDS7=()
for i in 1 2 3 4 5 6 7 8; do
    ( cl submit "sleep 2" 10 > "$WORK/c7_$i" 2>/dev/null ) &
    PIDS7+=($!)                 # $! = PID of the client just started
done
wait "${PIDS7[@]}"              # only the 8 clients, not server/worker
T1="$(ms)"
cat "$WORK"/c7_* > "$WORK/ids7"
check 7 "eight different ids (T6-n)" \
    bash -c "[ \$(grep -Ec '^T6-[0-9]+\$' '$WORK/ids7') -eq 8 ] && [ \$(sort -u '$WORK/ids7' | wc -l) -eq 8 ]"
check 7 "all eight submits answered within 2 s ($((T1 - T0)) ms)" test $((T1 - T0)) -le 2000
END=$(( $(ms) + 25000 ))
DONE7=0
while [ "$(ms)" -lt "$END" ]; do
    DONE7=0
    while read -r id; do
        [ "$(st "$id")" = "$id DONE 0" ] && DONE7=$((DONE7 + 1))
    done < "$WORK/ids7"
    [ "$DONE7" -eq 8 ] && break
    sleep 1
done
check 7 "all eight DONE 0 within 25 s (done: $DONE7)" test "$DONE7" -eq 8

# ---------------------------------------------------------------- row 8
echo "-- row 8: a silent client does not block others"
if command -v nc > /dev/null; then
    ( sleep 14 | nc "$HOST" "$PORT" > /dev/null 2>&1 ) &
    sleep 1
    OUT8="$(timeout 2 "$ROOT/client" "$HOST" "$PORT" submit "echo x" 10 2>/dev/null)"; RC8=$?
    check 8 "submit gets its id within 2 s while nc sits silent" \
        bash -c "[ $RC8 -eq 0 ] && [[ '$OUT8' =~ ^T6-[0-9]+\$ ]]"
    pkill -f "^nc $HOST $PORT" 2>/dev/null
else
    bad 8 "nc (netcat) is not installed: sudo apt install netcat-openbsd"
fi

# ---------------------------------------------------------------- row 9
echo "-- row 9: unknown id"
OUT9="$(cl status T6-99999 2>/dev/null)"; RC9=$?
check 9 "'T6-99999 UNKNOWN' and exit code 2" \
    bash -c "[ '$OUT9' = 'T6-99999 UNKNOWN' ] && [ $RC9 -eq 2 ]"
cl fetch T6-99999 > /dev/null 2>&1
check 9 "fetch of an unknown id exits 2" test $? -eq 2

# ---------------------------------------------------------------- row 10
echo "-- row 10: no zombies under the worker"
sleep 1
ps -o pid,ppid,stat,comm --ppid "$WPID"
check 10 "no process in state Z under the worker (pid $WPID)" no_zombies_of "$WPID"

# ---------------------------------------------------------------- row 11
echo "-- row 11: descriptors do not leak over 100 jobs"
LAST="$(cl submit "echo warmup" 10)"; wait_state "$LAST" ' DONE ' 5
sleep 1
SB="$(count_fds "$SPID")"; WB="$(count_fds "$WPID")"
for i in $(seq 1 100); do LAST="$(cl submit "echo hi" 10)"; done
wait_state "$LAST" ' DONE ' 60
sleep 2
SA="$(count_fds "$SPID")"; WA="$(count_fds "$WPID")"
echo "        server fds: before $SB, after $SA | worker fds: before $WB, after $WA"
check 11 "server: same number of open descriptors before and after" test "$SB" -eq "$SA"
check 11 "worker: same number of open descriptors before and after" test "$WB" -eq "$WA"
sleep 1
check 10 "still no zombies after 100 jobs" no_zombies_of "$WPID"

# ---------------------------------------------------------------- row 12
echo "-- row 12: SIGTERM on worker and server"
I12="$(cl submit "sleep 30" 60)"
sleep 1
kill -TERM "$WPID"
if wait_exit "$WPID" 4000; then
    check 12 "worker exited within 2 s of SIGTERM (took ${ELAPSED} ms; script allows 4 s)" test "$ELAPSED" -le 4000
else
    bad 12 "worker did not exit within 4 s"
fi
sleep 1
check 12 "status is '$I12 KILLED SIGNAL 9'" test "$(st "$I12")" = "$I12 KILLED SIGNAL 9"
check 12 "nothing running ('sleep 30')" none_running "sleep 30"
check 12 "no sh/sleep zombies left" no_sh_sleep_zombies
kill -TERM "$SPID"
if wait_exit "$SPID" 4000; then
    check 12 "server exited within 2 s of SIGTERM (took ${ELAPSED} ms; script allows 4 s)" test "$ELAPSED" -le 4000
else
    bad 12 "server did not exit within 4 s"
fi
check 12 "server printed a line on SIGTERM" grep -q "SIGTERM" "$WORK/server.out"
start_server "$WORK/server2.out"
sleep 1
check 12 "new server on the same port starts at once" wait_line "$WORK/server2.out" "listening on port $PORT" 2
check 12 "no 'Address already in use'" bash -c "! grep -qi 'already in use' '$WORK/server2.out'"
kill -TERM "$SPID"; wait_exit "$SPID" 4000

# ---------------------------------------------------------------- row 13
echo "-- row 13 (Details 2): crash recovery with kill -9"
rm -rf "$WORK/jobs.log" "$WORK/out"
start_server "$WORK/s13a.out"
wait_line "$WORK/s13a.out" "listening on port $PORT" 3
start_worker "$WORK/w13a.out" 1
wait_line "$WORK/w13a.out" "connected to" 4
A="$(cl submit "echo a" 10)"
sleep 2
B="$(cl submit "sleep 4" 20)"
Cc="$(cl submit "echo c" 10)"
sleep 1
kill -9 "$SPID"; kill -TERM "$WPID"
wait "$SPID" 2>/dev/null; wait_exit "$WPID" 4000
check 13 "jobs.log exists and has lines" test -s "$WORK/jobs.log"
start_server "$WORK/s13b.out"
sleep 1
start_worker "$WORK/w13b.out" 1
echo "        waiting 12 s for B to run again from the start ..."
sleep 12
check 13 "A is '$A DONE 0'"  test "$(st "$A")"  = "$A DONE 0"
check 13 "B is '$B DONE 0' (was RUNNING, ran again)" test "$(st "$B")" = "$B DONE 0"
check 13 "C is '$Cc DONE 0'" test "$(st "$Cc")" = "$Cc DONE 0"
cl fetch "$A" > "$WORK/f13a" 2>/dev/null
cl fetch "$Cc" > "$WORK/f13c" 2>/dev/null
check 13 "fetch of A still returns 'a'" cmp -s "$WORK/f13a" <(printf 'a\n')
check 13 "fetch of C returns 'c'" cmp -s "$WORK/f13c" <(printf 'c\n')
D="$(cl submit "echo d" 10)"
check 13 "D ($D) differs from A, B and C (ids continue)" \
    bash -c "[ '$D' != '$A' ] && [ '$D' != '$B' ] && [ '$D' != '$Cc' ] && [[ '$D' =~ ^T6-[0-9]+\$ ]]"
check 13 "ids never repeat in jobs.log" \
    bash -c "[ \$(grep '^SUBMIT' '$WORK/jobs.log' | awk '{print \$2}' | sort | uniq -d | wc -l) -eq 0 ]"

# ---------------------------------------------------------------- summary
echo
echo "== $PASS passed, $FAIL failed =="
[ "$FAIL" -eq 0 ]
