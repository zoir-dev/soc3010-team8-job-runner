#define _GNU_SOURCE
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include "common.h"

#define MAX_RUNS 64

enum { WHY_NONE, WHY_TIMEOUT, WHY_CANCEL, WHY_TERM };

struct run {
	int used;
	char id[32];
	pid_t pid;
	int fd;
	int why;
	long long deadline;
	char *out;
	size_t len;
	size_t cap;
};

static struct run runs[MAX_RUNS];
static int sfd = -1;
static int wake[2] = { -1, -1 };
static volatile sig_atomic_t term;
static int lost;

static void on_signal(int sig)
{
	int e = errno;
	ssize_t w;

	if (sig != SIGCHLD)
		term = 1;
	w = write(wake[1], "x", 1);
	(void)w;
	errno = e;
}

static long long now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000;
}

static void report(const char *id, const char *result, const char *out, size_t len)
{
	char head[128];
	int n;

	if (sfd < 0)
		return;
	n = snprintf(head, sizeof head, "REPORT %zu %s %s\n", len, id, result);
	if (write_all(sfd, head, n) < 0 || (len && write_all(sfd, out, len) < 0)) {
		close(sfd);
		sfd = -1;
	}
}

static void keep(struct run *r, const char *buf, size_t n)
{
	size_t c;
	char *p;

	if (r->len + n > MAX_OUTPUT)
		n = MAX_OUTPUT - r->len;
	if (n == 0)
		return;
	if (r->len + n > r->cap) {
		c = r->cap ? r->cap : 4096;
		while (c < r->len + n)
			c *= 2;
		p = realloc(r->out, c);
		if (!p)
			return;
		r->out = p;
		r->cap = c;
	}
	memcpy(r->out + r->len, buf, n);
	r->len += n;
}

static void drain(struct run *r, int rounds)
{
	char buf[8192];
	ssize_t n;

	while (r->fd >= 0 && rounds-- > 0) {
		n = read(r->fd, buf, sizeof buf);
		if (n > 0) {
			keep(r, buf, n);
			continue;
		}
		if (n < 0 && errno == EINTR)
			continue;
		if (n == 0) {
			close(r->fd);
			r->fd = -1;
		}
		break;
	}
}

static void kill_job(struct run *r, int why)
{
	if (r->why == WHY_NONE)
		r->why = why;
	kill(-r->pid, SIGKILL);
}

static void complete(struct run *r, int status)
{
	char result[64];

	drain(r, 256);
	if (r->fd >= 0)
		close(r->fd);

	if (WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL && r->why == WHY_TIMEOUT)
		snprintf(result, sizeof result, "KILLED TIMEOUT");
	else if (WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL && r->why == WHY_CANCEL)
		snprintf(result, sizeof result, "CANCELLED");
	else if (WIFEXITED(status))
		snprintf(result, sizeof result, "DONE %d", WEXITSTATUS(status));
	else
		snprintf(result, sizeof result, "KILLED SIGNAL %d", WTERMSIG(status));

	printf("worker: finished %s %s (%zu bytes of output)\n", r->id, result, r->len);
	report(r->id, result, r->out, r->len);
	free(r->out);
	memset(r, 0, sizeof *r);
	r->fd = -1;
}

static struct run *find_run(const char *id)
{
	int i;

	for (i = 0; i < MAX_RUNS; i++)
		if (runs[i].used && !strcmp(runs[i].id, id))
			return &runs[i];
	return NULL;
}

static void start_job(const char *id, int timeout, const char *cmd)
{
	struct run *r = NULL;
	sigset_t none;
	pid_t pid;
	int p[2], nul, i;

	for (i = 0; i < MAX_RUNS && !r; i++)
		if (!runs[i].used)
			r = &runs[i];
	if (!r || pipe2(p, O_CLOEXEC) < 0) {
		report(id, "DONE 126", "", 0);
		return;
	}

	pid = fork();
	if (pid < 0) {
		close(p[0]);
		close(p[1]);
		report(id, "DONE 126", "", 0);
		return;
	}
	if (pid == 0) {
		setpgid(0, 0);
		signal(SIGPIPE, SIG_DFL);
		signal(SIGTERM, SIG_DFL);
		signal(SIGINT, SIG_DFL);
		signal(SIGCHLD, SIG_DFL);
		sigemptyset(&none);
		sigprocmask(SIG_SETMASK, &none, NULL);
		nul = open("/dev/null", O_RDONLY);
		if (nul > 0) {
			dup2(nul, 0);
			close(nul);
		}
		dup2(p[1], 1);
		dup2(p[1], 2);
		execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
		_exit(127);
	}

	setpgid(pid, pid);
	close(p[1]);
	fcntl(p[0], F_SETFL, O_NONBLOCK);
	memset(r, 0, sizeof *r);
	r->used = 1;
	snprintf(r->id, sizeof r->id, "%s", id);
	r->pid = pid;
	r->fd = p[0];
	r->why = WHY_NONE;
	r->deadline = now_ms() + timeout * 1000LL;
	printf("worker: started %s pid %d timeout %ds: %s\n", id, (int)pid, timeout, cmd);
}

static void from_server(void)
{
	char line[MAX_LINE], id[32];
	struct run *r;
	int t, off = 0;

	if (recv_line(sfd, line, sizeof line) < 0) {
		printf("worker: the server closed the connection\n");
		close(sfd);
		sfd = -1;
		lost = 1;
		return;
	}
	if (sscanf(line, "RUN %31s %d %n", id, &t, &off) == 2 && off > 0) {
		start_job(id, t, line + off);
	} else if (sscanf(line, "CANCEL %31s", id) == 1) {
		r = find_run(id);
		if (r) {
			kill_job(r, WHY_CANCEL);
			printf("worker: cancel %s, killed group %d\n", id, (int)r->pid);
		}
	}
}

static void reap(void)
{
	pid_t pid;
	int st, i;

	while ((pid = waitpid(-1, &st, WNOHANG)) > 0)
		for (i = 0; i < MAX_RUNS; i++)
			if (runs[i].used && runs[i].pid == pid) {
				complete(&runs[i], st);
				break;
			}
}

static void check_timeouts(void)
{
	long long now = now_ms();
	int i;

	for (i = 0; i < MAX_RUNS; i++)
		if (runs[i].used && runs[i].why == WHY_NONE && now >= runs[i].deadline) {
			kill_job(&runs[i], WHY_TIMEOUT);
			printf("worker: timeout %s, killed group %d\n", runs[i].id, (int)runs[i].pid);
		}
}

static int next_wait(void)
{
	long long now = now_ms(), best = -1, d;
	int i;

	for (i = 0; i < MAX_RUNS; i++) {
		if (!runs[i].used || runs[i].why != WHY_NONE)
			continue;
		d = runs[i].deadline - now;
		if (d < 0)
			d = 0;
		if (best < 0 || d < best)
			best = d;
	}
	if (best > 1000000)
		best = 1000000;
	return (int)best;
}

static void stop_all(void)
{
	pid_t w;
	int i, st, n = 0;

	for (i = 0; i < MAX_RUNS; i++)
		if (runs[i].used) {
			kill_job(&runs[i], WHY_TERM);
			n++;
		}
	printf("worker: %s, %d job(s) killed\n", lost ? "stopping" : "SIGTERM received", n);
	for (i = 0; i < MAX_RUNS; i++) {
		if (!runs[i].used)
			continue;
		do
			w = waitpid(runs[i].pid, &st, 0);
		while (w < 0 && errno == EINTR);
		if (w < 0)
			st = SIGKILL;
		complete(&runs[i], st);
	}
	while (waitpid(-1, NULL, WNOHANG) > 0)
		;
	if (sfd >= 0)
		close(sfd);
	printf("worker: exit\n");
}

int main(int argc, char *argv[])
{
	struct pollfd pf[MAX_RUNS + 2];
	struct sigaction sa;
	char buf[64], hello[32];
	int map[MAX_RUNS + 2];
	int k = 1, n, si, i, ready;

	setvbuf(stdout, NULL, _IOLBF, 0);
	if (argc < 3 || argc > 4 || (argc == 4 && ((k = atoi(argv[3])) < 1 || k > MAX_RUNS))) {
		fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
		return 1;
	}

	if (pipe2(wake, O_CLOEXEC | O_NONBLOCK) < 0) {
		perror("worker: pipe");
		return 1;
	}
	memset(&sa, 0, sizeof sa);
	sa.sa_handler = on_signal;
	sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
	sigemptyset(&sa.sa_mask);
	sigaction(SIGCHLD, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);
	sigaction(SIGINT, &sa, NULL);
	signal(SIGPIPE, SIG_IGN);
	for (i = 0; i < MAX_RUNS; i++)
		runs[i].fd = -1;

	sfd = tcp_connect(argv[1], argv[2]);
	if (sfd < 0) {
		fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
		return 1;
	}
	n = snprintf(hello, sizeof hello, "HELLO %d\n", k);
	if (write_all(sfd, hello, n) < 0) {
		fprintf(stderr, "worker: cannot talk to %s:%s\n", argv[1], argv[2]);
		return 1;
	}
	printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], k);

	while (!term && !lost) {
		n = 0;
		pf[n].fd = wake[0];
		pf[n++].events = POLLIN;
		si = n;
		pf[n].fd = sfd;
		pf[n++].events = POLLIN;
		for (i = 0; i < MAX_RUNS; i++)
			if (runs[i].used && runs[i].fd >= 0) {
				pf[n].fd = runs[i].fd;
				pf[n].events = POLLIN;
				map[n++] = i;
			}
		for (i = 0; i < n; i++)
			pf[i].revents = 0;

		ready = poll(pf, n, next_wait());
		if (ready < 0 && errno != EINTR)
			break;

		if (pf[0].revents)
			while (read(wake[0], buf, sizeof buf) > 0)
				;
		for (i = si + 1; i < n; i++)
			if (pf[i].revents)
				drain(&runs[map[i]], 16);
		if (pf[si].revents)
			from_server();
		reap();
		check_timeouts();
	}

	stop_all();
	return 0;
}
