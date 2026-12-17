#!/bin/bash

cd "$(dirname "$0")/.." || exit 1
ROOT=$PWD
PORT=${PORT:-5000}
TEAM=$(awk '/#define TEAM /{print $3}' src/common.h)

make -s || { echo "make failed"; exit 1; }

if (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null; then
	echo "port $PORT is busy, stop the old server first"
	exit 1
fi

WORK=$(mktemp -d)
cd "$WORK" || exit 1
C="$ROOT/client 127.0.0.1 $PORT"
SPID=
WPID=
pass=0
fail=0

cleanup() {
	[ -n "$WPID" ] && kill -TERM "$WPID" 2>/dev/null
	[ -n "$SPID" ] && kill -TERM "$SPID" 2>/dev/null
	wait 2>/dev/null
	cd / && rm -rf "$WORK"
}
trap cleanup EXIT

result() {
	if [ "$2" = ok ]; then
		echo "row $1: PASS"
		pass=$((pass + 1))
	else
		echo "row $1: FAIL - $3"
		fail=$((fail + 1))
	fi
}

start_server() {
	"$ROOT/server" "$PORT" >>server.out 2>&1 &
	SPID=$!
	sleep 0.5
}

start_worker() {
	"$ROOT/worker" 127.0.0.1 "$PORT" "${1:-1}" >>worker.out 2>&1 &
	WPID=$!
	sleep 0.5
}

first() { "$@" 2>/dev/null | head -n 1; }

wait_state() {
	local id=$1 want=$2 limit=$3 i
	for ((i = 0; i < limit * 4; i++)); do
		[ "$(first $C status "$id")" = "$id $want" ] && return 0
		sleep 0.25
	done
	return 1
}

start_server
start_worker 1
if grep -q "^server: listening on port $PORT" server.out &&
	grep -q "^worker: connected to 127.0.0.1:$PORT, K=1" worker.out &&
	[ -x "$ROOT/server" ] && [ -x "$ROOT/worker" ] && [ -x "$ROOT/client" ]; then
	result 1 ok
else
	result 1 bad "start lines missing"
fi

id=$($C submit "echo hello" 10)
sleep 2
s=$(first $C status "$id")
f=$($C fetch "$id")
if [ "$s" = "$id DONE 0" ] && [ "$f" = hello ]; then result 2 ok; else result 2 bad "'$s' '$f'"; fi

a=$($C submit "exit 3" 10)
b=$($C submit "ls /nonexistent" 10)
sleep 2
sa=$(first $C status "$a")
sb=$(first $C status "$b")
fb=$($C fetch "$b")
if [ "$sa" = "$a DONE 3" ] && [ "$sb" = "$b DONE 2" ] && [[ $fb == *"No such file"* ]]; then
	result 3 ok
else
	result 3 bad "'$sa' '$sb' '$fb'"
fi

id=$($C submit "sleep 100" 2)
sleep 4
s=$(first $C status "$id")
if [ "$s" = "$id KILLED TIMEOUT" ] && ! pgrep -xf "sleep 100" >/dev/null; then
	result 4 ok
else
	result 4 bad "'$s' $(pgrep -xf 'sleep 100')"
fi

id=$($C submit "sleep 30" 60)
sleep 1
s1=$(first $C status "$id")
c=$(first $C cancel "$id")
sleep 0.5
s2=$(first $C status "$id")
if [ "$s1" = "$id RUNNING" ] && [ "$c" = "$id CANCELLED" ] && [ "$s2" = "$id CANCELLED" ] &&
	! pgrep -xf "sleep 30" >/dev/null; then
	result 5 ok
else
	result 5 bad "'$s1' '$c' '$s2'"
fi

ids=()
for i in 1 2 3; do ids+=("$($C submit "sleep 3" 10)"); done
max=0
alldone=no
for ((i = 0; i < 24; i++)); do
	n=$(pgrep -xfc "sleep 3")
	((n > max)) && max=$n
	d=0
	for x in "${ids[@]}"; do [ "$(first $C status "$x")" = "$x DONE 0" ] && d=$((d + 1)); done
	if [ $d -eq 3 ]; then alldone=yes; break; fi
	sleep 0.5
done
if [ $max -le 1 ] && [ $alldone = yes ]; then result 6 ok; else result 6 bad "max $max, all done: $alldone"; fi

t0=$(date +%s%N)
for i in 1 2 3 4 5 6 7 8; do $C submit "sleep 2" 10 >"id.$i" & done
wait $(jobs -p | grep -v -e "^$SPID\$" -e "^$WPID\$") 2>/dev/null
t1=$(date +%s%N)
uniq=$(cat id.* | sort -u | grep -c .)
ok7=yes
for i in 1 2 3 4 5 6 7 8; do wait_state "$(cat id.$i)" "DONE 0" 25 || ok7=no; done
fast=0
(((t1 - t0) / 1000000 < 2000)) && fast=1
if [ "$uniq" -eq 8 ] && [ $ok7 = yes ] && [ "$fast" = 1 ]; then result 7 ok; else result 7 bad "ids $uniq, done $ok7"; fi

exec 7<>/dev/tcp/127.0.0.1/$PORT
id=$(timeout 2 $C submit "echo x" 10)
exec 7>&-
if [[ $id == T$TEAM-* ]]; then result 8 ok; else result 8 bad "no id within 2 s"; fi

s=$($C status "T$TEAM-99999")
rc=$?
if [ "$s" = "T$TEAM-99999 UNKNOWN" ] && [ $rc -eq 2 ]; then result 9 ok; else result 9 bad "'$s' rc $rc"; fi

z=$(ps -o pid,ppid,stat,comm --ppid "$WPID" | awk 'NR > 1 && $3 ~ /Z/')
if [ -z "$z" ]; then result 10 ok; else result 10 bad "$z"; fi

sf1=$(ls /proc/"$SPID"/fd | wc -l)
wf1=$(ls /proc/"$WPID"/fd | wc -l)
for i in $(seq 100); do last=$($C submit "echo hi" 10); done
wait_state "$last" "DONE 0" 30
sleep 0.5
sf2=$(ls /proc/"$SPID"/fd | wc -l)
wf2=$(ls /proc/"$WPID"/fd | wc -l)
if [ "$sf1" = "$sf2" ] && [ "$wf1" = "$wf2" ]; then
	result 11 ok
else
	result 11 bad "server $sf1->$sf2, worker $wf1->$wf2"
fi

id=$($C submit "sleep 30" 60)
sleep 1
kill -TERM "$WPID"
sleep 2
s=$(first $C status "$id")
wgone=no
kill -0 "$WPID" 2>/dev/null || wgone=yes
wait "$WPID" 2>/dev/null
WPID=
kill -TERM "$SPID"
for ((i = 0; i < 20; i++)); do kill -0 "$SPID" 2>/dev/null || break; sleep 0.1; done
sgone=no
kill -0 "$SPID" 2>/dev/null || sgone=yes
wait "$SPID" 2>/dev/null
before=$(grep -c "Address already in use" server.out)
start_server
after=$(grep -c "Address already in use" server.out)
if [ "$s" = "$id KILLED SIGNAL 9" ] && ! pgrep -xf "sleep 30" >/dev/null && [ $wgone = yes ] &&
	[ $sgone = yes ] && [ "$before" = "$after" ] && kill -0 "$SPID" 2>/dev/null; then
	result 12 ok
else
	result 12 bad "'$s' worker gone $wgone, server gone $sgone"
fi

kill -TERM "$SPID"
wait "$SPID" 2>/dev/null
rm -rf jobs.log out
start_server
start_worker 1
A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
CC=$($C submit "echo c" 10)
sleep 1
kill -9 "$SPID"
kill -TERM "$WPID" 2>/dev/null
wait "$SPID" "$WPID" 2>/dev/null
start_server
start_worker 1
sleep 12
sa=$(first $C status "$A")
sb=$(first $C status "$B")
sc=$(first $C status "$CC")
fa=$($C fetch "$A")
fc=$($C fetch "$CC")
D=$($C submit "echo d" 10)
if [ "$sa" = "$A DONE 0" ] && [ "$sb" = "$B DONE 0" ] && [ "$sc" = "$CC DONE 0" ] &&
	[ "$fa" = a ] && [ "$fc" = c ] && [ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] &&
	[ "$D" != "$CC" ]; then
	result 13 ok
else
	result 13 bad "'$sa' '$sb' '$sc' '$fa' '$fc' '$D'"
fi

echo
echo "passed $pass of 13"
if [ $fail -ne 0 ]; then
	echo "--- server log ---"
	tail -n 40 server.out
	echo "--- worker log ---"
	tail -n 40 worker.out
fi
[ $fail -eq 0 ]
