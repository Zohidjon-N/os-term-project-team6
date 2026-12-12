# Team 6 — Distributed Job Runner (SOC 3010 Operating Systems, Inha University in Tashkent)

- **Team Number:** Team 6
- **Team Leader:** Najmiddinov Zohidjon (U2410158)

## Component Ownership

| Component | Owner | Student ID | Files |
|---|---|---|---|
| Protocol and client | Nematov Nurmuhammad | U2410164 | `src/client.c` |
| Scheduler and policy | Ochilov Madaminbek | U2410174 | `src/scheduler.c`, `src/scheduler.h` |
| Worker and limits | O'ktamov Javohir | U2410178 | `src/worker.c` |
| Durability and recovery | Nizomxonov Javohir | U2410167 | `src/server.c`, `src/journal_mgr.c` |
| Operations and report | Najmiddinov Zohidjon | U2410158 | `Makefile`, `.gitignore`, `README.md`, `report.pdf` |
| Testing and load | Pardayev Abbosbek | U2410187 | `tests/run_tests.sh` |

## Build and Run (Ubuntu 22.04 / 24.04, `build-essential` only)

    make                                         # produces ./server ./worker ./client
    ./server 5000 &                              # on laptop / VM A
    ./worker <server-ip> 5000 [K]                # on laptop / VM B
    ./client <server-ip> 5000 submit "<cmd>" <timeout> [priority 0-9]
    ./client <server-ip> 5000 status|cancel|fetch T6-1
    make clean

- Job IDs are `T6-1`, `T6-2`, ... and never repeat, even after a crash.
- Scheduling policy: priority with aging (`effective_priority = priority + floor(waited_seconds / 10)`).
- Journal: `jobs.log` (replayed at startup for crash recovery).

## Tests

    bash tests/run_tests.sh                      # runs rows 1-13 (47 checks total)
