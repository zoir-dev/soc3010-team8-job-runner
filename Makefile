CC = gcc
CFLAGS = -Wall -O2 -pthread
HEADERS = src/common.h src/net.h src/journal.h

all: server worker client

server: src/server.c $(HEADERS)
	$(CC) $(CFLAGS) -o server src/server.c

worker: src/worker.c $(HEADERS)
	$(CC) $(CFLAGS) -o worker src/worker.c

client: src/client.c $(HEADERS)
	$(CC) $(CFLAGS) -o client src/client.c

test: all
	./tests/check.sh

clean:
	rm -f server worker client

.PHONY: all test clean
