#define _GNU_SOURCE
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/time.h>
#include "net.h"
#include "common.h"
#include "journal.h"

#define MAX_WORKERS 64
#define AGE_STEP 5
#define CLIENT_IDLE 30

enum { QUEUED, RUNNING, DONE, KILLED_TIMEOUT, KILLED_SIGNAL, CANCELLED };
enum { FIFO, SJF, PRIO };

struct job {
	char id[32];
	int timeout;
	int prio;
	int state;
	int code;
	int worker;
	time_t since;
	char *cmd;
};

struct worker {
	int id;
	int fd;
	int k;
	int busy;
	int dead;
};

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static struct job **jobs;
static int cap;
static int next_id = 1;
static struct worker *workers[MAX_WORKERS];
static int next_worker = 1;
static int jfd = -1;
static int policy = PRIO;
static volatile sig_atomic_t stop;

static const char *policy_name[] = { "fifo", "sjf", "prio" };

static void on_term(int sig)
{
	(void)sig;
	stop = 1;
}

static int id_number(const char *id)
{
	const char *d = strrchr(id, '-');
	char *end;
	long n;

	if (!d || id[0] != 'T')
		return -1;
	n = strtol(d + 1, &end, 10);
	if (end == d + 1 || *end || n <= 0 || n > 100000000)
		return -1;
	return (int)n;
}

static struct job *find_job(const char *id)
{
	int n = id_number(id);

	if (n < 0 || n >= cap || !jobs[n])
		return NULL;
	return strcmp(jobs[n]->id, id) == 0 ? jobs[n] : NULL;
}

static int grow(int n)
{
	int c = cap ? cap : 64;
	struct job **p;

	if (n < cap)
		return 0;
	while (c <= n)
		c *= 2;
	p = realloc(jobs, c * sizeof *p);
	if (!p)
		return -1;
	memset(p + cap, 0, (c - cap) * sizeof *p);
	jobs = p;
	cap = c;
	return 0;
}

static void apply(const char *line)
{
	char id[32], word[16];
	const char *rest;
	struct job *j;
	int a, b, n, off = 0;

	if (sscanf(line, "SUBMIT %31s %d %d %n", id, &a, &b, &off) == 3 && off > 0) {
		n = id_number(id);
		if (n < 0 || grow(n) < 0 || jobs[n])
			return;
		j = calloc(1, sizeof *j);
		if (!j)
			return;
		j->cmd = strdup(line + off);
		if (!j->cmd) {
			free(j);
			return;
		}
		strcpy(j->id, id);
		j->timeout = a;
		j->prio = b;
		j->state = QUEUED;
		j->worker = -1;
		j->since = time(NULL);
		jobs[n] = j;
		if (n >= next_id)
			next_id = n + 1;
		return;
	}

	if (sscanf(line, "STATE %31s %15s", id, word) != 2 || !(j = find_job(id)))
		return;
	rest = line + strlen("STATE ") + strlen(id) + 1 + strlen(word);
	while (*rest == ' ')
		rest++;

	if (!strcmp(word, "QUEUED")) {
		j->state = QUEUED;
		j->since = time(NULL);
	} else if (!strcmp(word, "RUNNING")) {
		j->state = RUNNING;
	} else if (!strcmp(word, "DONE") && sscanf(rest, "%d", &a) == 1) {
		j->state = DONE;
		j->code = a;
	} else if (!strcmp(word, "KILLED") && !strcmp(rest, "TIMEOUT")) {
		j->state = KILLED_TIMEOUT;
	} else if (!strcmp(word, "KILLED") && sscanf(rest, "SIGNAL %d", &a) == 1) {
		j->state = KILLED_SIGNAL;
		j->code = a;
	} else if (!strcmp(word, "CANCELLED")) {
		j->state = CANCELLED;
	}
}

static int record(const char *line)
{
	if (journal_append(jfd, line) < 0) {
		printf("server: journal write failed: %s\n", line);
		return -1;
	}
	apply(line);
	return 0;
}

static int set_state(struct job *j, const char *what)
{
	char line[128];

	snprintf(line, sizeof line, "STATE %s %s", j->id, what);
	return record(line);
}

static void state_text(const struct job *j, char *buf, size_t size)
{
	switch (j->state) {
	case QUEUED:
		snprintf(buf, size, "%s QUEUED", j->id);
		break;
	case RUNNING:
		snprintf(buf, size, "%s RUNNING", j->id);
		break;
	case DONE:
		snprintf(buf, size, "%s DONE %d", j->id, j->code);
		break;
	case KILLED_TIMEOUT:
		snprintf(buf, size, "%s KILLED TIMEOUT", j->id);
		break;
	case KILLED_SIGNAL:
		snprintf(buf, size, "%s KILLED SIGNAL %d", j->id, j->code);
		break;
	default:
		snprintf(buf, size, "%s CANCELLED", j->id);
		break;
	}
}

static long score(const struct job *j, time_t now)
{
	long waited = (long)(now - j->since);

	if (policy == SJF)
		return waited - j->timeout;
	if (policy == PRIO)
		return j->prio + waited / AGE_STEP;
	return 0;
}

static struct job *pick(time_t now)
{
	struct job *best = NULL;
	long s, bs = 0;
	int n;

	for (n = 1; n < cap; n++) {
		if (!jobs[n] || jobs[n]->state != QUEUED)
			continue;
		s = score(jobs[n], now);
		if (!best || s > bs) {
			best = jobs[n];
			bs = s;
		}
	}
	return best;
}

static struct worker *free_worker(void)
{
	struct worker *w, *best = NULL;
	int i;

	for (i = 0; i < MAX_WORKERS; i++) {
		w = workers[i];
		if (!w || w->dead || w->busy >= w->k)
			continue;
		if (!best || w->k - w->busy > best->k - best->busy)
			best = w;
	}
	return best;
}

static struct worker *worker_by_id(int id)
{
	int i;

	for (i = 0; i < MAX_WORKERS; i++)
		if (workers[i] && workers[i]->id == id)
			return workers[i];
	return NULL;
}

static void dispatch(void)
{
	char msg[MAX_LINE + 64];
	struct worker *w;
	struct job *j;
	time_t now;
	long s, waited;
	int n;

	for (;;) {
		now = time(NULL);
		w = free_worker();
		if (!w || !(j = pick(now)))
			return;
		s = score(j, now);
		waited = (long)(now - j->since);
		if (set_state(j, "RUNNING") < 0)
			return;
		j->worker = w->id;
		w->busy++;
		printf("server: job sent %s -> worker %d (policy %s, prio %d, timeout %d, waited %lds, score %ld, slots %d/%d)\n",
		       j->id, w->id, policy_name[policy], j->prio, j->timeout, waited, s, w->busy, w->k);
		n = snprintf(msg, sizeof msg, "RUN %s %d %s\n", j->id, j->timeout, j->cmd);
		if (write_all(w->fd, msg, n) < 0) {
			w->dead = 1;
			shutdown(w->fd, SHUT_RDWR);
		}
	}
}

static int save_output(const struct job *j, const char *out, size_t len)
{
	char path[64], tmp[72];
	int fd, rc = 0;

	snprintf(path, sizeof path, "out/%s", j->id);
	snprintf(tmp, sizeof tmp, "out/%s.tmp", j->id);
	fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if (fd < 0)
		return -1;
	if (write_all(fd, out, len) < 0 || fsync(fd) < 0)
		rc = -1;
	close(fd);
	if (rc == 0 && rename(tmp, path) < 0)
		rc = -1;
	return rc;
}

static void job_report(struct worker *w, const char *id, const char *result,
		       const char *out, size_t len)
{
	struct job *j = find_job(id);

	if (!j || j->worker != w->id)
		return;
	j->worker = -1;
	w->busy--;
	if (j->state != RUNNING) {
		printf("server: worker %d stopped %s\n", w->id, j->id);
		return;
	}
	if (save_output(j, out, len) < 0)
		printf("server: cannot save the output of %s\n", j->id);
	if (set_state(j, result) == 0 && j->state != RUNNING) {
		printf("server: job finished %s %s\n", j->id, result);
		return;
	}
	printf("server: bad report for %s: %s\n", j->id, result);
	set_state(j, "QUEUED");
}

static void drop_worker(struct worker *w)
{
	struct job *j;
	int i, n;

	for (i = 0; i < MAX_WORKERS; i++)
		if (workers[i] == w)
			workers[i] = NULL;
	for (n = 1; n < cap; n++) {
		j = jobs[n];
		if (!j || j->worker != w->id)
			continue;
		j->worker = -1;
		if (j->state == RUNNING && set_state(j, "QUEUED") == 0)
			printf("server: %s back to QUEUED, worker %d is gone\n", j->id, w->id);
	}
	printf("server: worker %d disconnected\n", w->id);
	dispatch();
}

static void serve_worker(int fd, int k)
{
	struct timeval tv = { 0, 0 };
	char line[MAX_LINE], id[32];
	struct worker *w;
	size_t len;
	char *out;
	int i, off;

	w = calloc(1, sizeof *w);
	if (!w) {
		close(fd);
		return;
	}
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

	pthread_mutex_lock(&mu);
	for (i = 0; i < MAX_WORKERS && workers[i]; i++)
		;
	if (i == MAX_WORKERS) {
		pthread_mutex_unlock(&mu);
		printf("server: too many workers\n");
		close(fd);
		free(w);
		return;
	}
	w->id = next_worker++;
	w->fd = fd;
	w->k = k;
	workers[i] = w;
	printf("server: worker %d connected, K=%d\n", w->id, k);
	dispatch();
	pthread_mutex_unlock(&mu);

	while (recv_line(fd, line, sizeof line) >= 0) {
		off = 0;
		if (sscanf(line, "REPORT %zu %31s %n", &len, id, &off) != 2 || off == 0 ||
		    len > MAX_OUTPUT)
			break;
		out = malloc(len + 1);
		if (!out || read_full(fd, out, len) < 0) {
			free(out);
			break;
		}
		pthread_mutex_lock(&mu);
		job_report(w, id, line + off, out, len);
		dispatch();
		pthread_mutex_unlock(&mu);
		free(out);
	}

	pthread_mutex_lock(&mu);
	drop_worker(w);
	pthread_mutex_unlock(&mu);
	close(fd);
	free(w);
}

static void send_output(int fd, const char *id)
{
	char path[96], buf[8192], head[64];
	struct stat st;
	long long left = 0;
	ssize_t n;
	int f;

	snprintf(path, sizeof path, "out/%s", id);
	f = open(path, O_RDONLY);
	if (f >= 0 && fstat(f, &st) == 0)
		left = st.st_size;
	snprintf(head, sizeof head, "0 %lld\n", left);
	if (write_all(fd, head, strlen(head)) == 0) {
		while (left > 0) {
			n = read(f, buf, left < (long long)sizeof buf ? (size_t)left : sizeof buf);
			if (n <= 0 || write_all(fd, buf, n) < 0)
				break;
			left -= n;
		}
	}
	if (f >= 0)
		close(f);
}

static void serve_client(int fd, const char *line)
{
	char reply[MAX_LINE + 64], rec[MAX_LINE], id[64], text[128], msg[64];
	struct worker *w;
	struct job *j;
	int t, p, n, off = 0, fetch = 0, was_running;

	printf("server: client connected\n");
	pthread_mutex_lock(&mu);

	if (sscanf(line, "SUBMIT %d %d %n", &t, &p, &off) == 2 && off > 0) {
		if (t < 1 || p < 0 || p > 9 || !line[off] || strlen(line + off) > MAX_CMD) {
			snprintf(reply, sizeof reply, "4 server: bad submit\n");
		} else {
			n = next_id;
			snprintf(rec, sizeof rec, "SUBMIT T%d-%d %d %d %s", TEAM, n, t, p, line + off);
			if (record(rec) == 0) {
				snprintf(reply, sizeof reply, "0 T%d-%d\n", TEAM, n);
				printf("server: job accepted T%d-%d (timeout %d, prio %d): %s\n",
				       TEAM, n, t, p, line + off);
				dispatch();
			} else {
				snprintf(reply, sizeof reply, "5 server: cannot write the journal\n");
			}
		}
	} else if (sscanf(line, "STATUS %63s", id) == 1) {
		if (!(j = find_job(id))) {
			snprintf(reply, sizeof reply, "2 %s UNKNOWN\n", id);
		} else {
			state_text(j, text, sizeof text);
			snprintf(reply, sizeof reply, "0 %s\n", text);
		}
	} else if (sscanf(line, "CANCEL %63s", id) == 1) {
		if (!(j = find_job(id))) {
			snprintf(reply, sizeof reply, "2 %s UNKNOWN\n", id);
		} else if (j->state >= DONE) {
			snprintf(reply, sizeof reply, "1 %s ALREADY FINISHED\n", j->id);
		} else {
			was_running = j->state == RUNNING;
			if (set_state(j, "CANCELLED") < 0) {
				snprintf(reply, sizeof reply, "5 server: cannot write the journal\n");
			} else {
				if (was_running && (w = worker_by_id(j->worker)) && !w->dead) {
					n = snprintf(msg, sizeof msg, "CANCEL %s\n", j->id);
					write_all(w->fd, msg, n);
				}
				printf("server: job cancelled %s\n", j->id);
				snprintf(reply, sizeof reply, "0 %s CANCELLED\n", j->id);
			}
		}
	} else if (sscanf(line, "FETCH %63s", id) == 1) {
		if (!(j = find_job(id)))
			snprintf(reply, sizeof reply, "2 %s UNKNOWN\n", id);
		else if (j->state < DONE)
			snprintf(reply, sizeof reply, "1 %s NOT FINISHED\n", j->id);
		else
			fetch = 1;
	} else {
		snprintf(reply, sizeof reply, "4 server: unknown request\n");
	}

	pthread_mutex_unlock(&mu);

	if (fetch)
		send_output(fd, id);
	else
		write_all(fd, reply, strlen(reply));
}

static void *connection(void *arg)
{
	int fd = (int)(long)arg;
	char line[MAX_LINE];
	int k;

	if (recv_line(fd, line, sizeof line) >= 0) {
		if (sscanf(line, "HELLO %d", &k) == 1 && k >= 1) {
			serve_worker(fd, k);
			return NULL;
		}
		serve_client(fd, line);
	}
	close(fd);
	return NULL;
}

static void load_journal(void)
{
	char line[JOURNAL_LINE];
	int r, n, count = 0;

	r = journal_read_open("jobs.log");
	while (journal_next(r, line, sizeof line) == 1)
		apply(line);
	journal_read_close(r);

	jfd = journal_open("jobs.log");
	if (jfd < 0) {
		perror("server: jobs.log");
		exit(1);
	}
	for (n = 1; n < cap; n++) {
		if (!jobs[n])
			continue;
		count++;
		if (jobs[n]->state == RUNNING && set_state(jobs[n], "QUEUED") == 0)
			printf("server: %s was RUNNING, back to QUEUED\n", jobs[n]->id);
	}
	printf("server: policy %s, %d job(s) read from jobs.log, next id T%d-%d\n",
	       policy_name[policy], count, TEAM, next_id);
}

int main(int argc, char *argv[])
{
	struct sigaction sa;
	struct timeval tv = { CLIENT_IDLE, 0 };
	struct pollfd pf;
	pthread_attr_t attr;
	pthread_t t;
	int port, L, c, i;

	setvbuf(stdout, NULL, _IOLBF, 0);
	if (argc < 2 || argc > 3 || (port = atoi(argv[1])) <= 0 || port > 65535) {
		fprintf(stderr, "usage: %s <port> [fifo|sjf|prio]\n", argv[0]);
		return 1;
	}
	if (argc == 3) {
		for (i = 0; i < 3 && strcmp(argv[2], policy_name[i]); i++)
			;
		if (i == 3) {
			fprintf(stderr, "server: unknown policy %s\n", argv[2]);
			return 1;
		}
		policy = i;
	}

	memset(&sa, 0, sizeof sa);
	sa.sa_handler = on_term;
	sigemptyset(&sa.sa_mask);
	sigaction(SIGTERM, &sa, NULL);
	sigaction(SIGINT, &sa, NULL);
	signal(SIGPIPE, SIG_IGN);
	mkdir("out", 0755);

	L = server_listen(port);
	printf("server: listening on port %d\n", port);
	load_journal();

	pthread_attr_init(&attr);
	pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);

	while (!stop) {
		pf.fd = L;
		pf.events = POLLIN;
		pf.revents = 0;
		if (poll(&pf, 1, 200) <= 0)
			continue;
		c = accept(L, NULL, NULL);
		if (c < 0)
			continue;
		setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
		if (pthread_create(&t, &attr, connection, (void *)(long)c) != 0)
			close(c);
	}

	printf("server: SIGTERM received, shutting down\n");
	close(L);
	fflush(stdout);
	_exit(0);
}
