#define _GNU_SOURCE
#include <signal.h>
#include "common.h"

static void usage(const char *me)
{
	fprintf(stderr,
		"usage: %s <server-host> <server-port> submit \"<command>\" <timeout> [priority]\n"
		"       %s <server-host> <server-port> status|cancel|fetch <id>\n",
		me, me);
	exit(4);
}

static int number(const char *s, int lo, int hi, int *out)
{
	char *end;
	long v;

	errno = 0;
	v = strtol(s, &end, 10);
	if (errno || end == s || *end || v < lo || v > hi)
		return -1;
	*out = (int)v;
	return 0;
}

static int copy_output(int fd, unsigned long long len)
{
	char buf[8192];
	ssize_t n;

	while (len > 0) {
		n = read(fd, buf, len < sizeof buf ? len : sizeof buf);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return -1;
		fwrite(buf, 1, n, stdout);
		len -= n;
	}
	fflush(stdout);
	return 0;
}

int main(int argc, char *argv[])
{
	char req[MAX_LINE + 64], line[MAX_LINE], *text;
	const char *verb;
	int fd, t, p = 0, code, fetch = 0;

	if (argc < 5)
		usage(argv[0]);
	verb = argv[3];

	if (!strcmp(verb, "submit")) {
		if (argc < 6 || argc > 7)
			usage(argv[0]);
		if (number(argv[5], 1, 1000000, &t) < 0) {
			fprintf(stderr, "client: timeout must be a whole number of seconds, at least 1\n");
			return 4;
		}
		if (argc == 7 && number(argv[6], 0, 9, &p) < 0) {
			fprintf(stderr, "client: priority must be 0 to 9\n");
			return 4;
		}
		if (!argv[4][0] || strchr(argv[4], '\n') || strlen(argv[4]) > MAX_CMD) {
			fprintf(stderr, "client: the command must be one line of at most %d bytes\n", MAX_CMD);
			return 4;
		}
		snprintf(req, sizeof req, "SUBMIT %d %d %s\n", t, p, argv[4]);
	} else if (!strcmp(verb, "status") || !strcmp(verb, "cancel") || !strcmp(verb, "fetch")) {
		if (argc != 5 || strlen(argv[4]) > 60 || strpbrk(argv[4], " \t\n"))
			usage(argv[0]);
		fetch = !strcmp(verb, "fetch");
		snprintf(req, sizeof req, "%s %s\n",
			 fetch ? "FETCH" : verb[0] == 's' ? "STATUS" : "CANCEL", argv[4]);
	} else {
		usage(argv[0]);
	}

	signal(SIGPIPE, SIG_IGN);
	fd = tcp_connect(argv[1], argv[2]);
	if (fd < 0) {
		fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
		return 3;
	}
	if (write_all(fd, req, strlen(req)) < 0 || recv_line(fd, line, sizeof line) < 0) {
		fprintf(stderr, "client: the server closed the connection\n");
		close(fd);
		return 3;
	}

	code = (int)strtol(line, &text, 10);
	if (*text == ' ')
		text++;

	if (fetch && code == 0) {
		if (copy_output(fd, strtoull(text, NULL, 10)) < 0) {
			fprintf(stderr, "client: output cut short\n");
			close(fd);
			return 3;
		}
	} else if (fetch && code == 1) {
		fprintf(stderr, "%s\n", text);
	} else {
		printf("%s\n", text);
	}
	close(fd);
	return code;
}
