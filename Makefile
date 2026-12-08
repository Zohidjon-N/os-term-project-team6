# Team 6 - Distributed Job Runner
CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -g -pthread
LDFLAGS = -pthread
HDRS    = $(wildcard src/*.h)

all: server worker client

server: src/server.c src/journal_mgr.c src/scheduler.c $(HDRS)
	$(CC) $(CFLAGS) -o server src/server.c src/journal_mgr.c src/scheduler.c $(LDFLAGS)

worker: src/worker.c $(HDRS)
	$(CC) $(CFLAGS) -o worker src/worker.c $(LDFLAGS)

client: src/client.c $(HDRS)
	$(CC) $(CFLAGS) -o client src/client.c $(LDFLAGS)

clean:
	rm -f server worker client

.PHONY: all clean