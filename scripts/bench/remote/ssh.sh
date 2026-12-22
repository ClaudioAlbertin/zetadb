# Reaching the benchmark servers: shared by scripts/bench/do.sh and
# remote/docker.sh. BENCH_REMOTE is the state directory, which holds
# `hosts` (one line per server: role, public IP, private IP; the roles are
# client, db1, db2 and db3), SSH's known hosts and its connection sockets.
# It lives under bench-results/tmp, which git ignores.

BENCH_REMOTE=${BENCH_REMOTE:-"$PWD/bench-results/tmp/do"}
# A key used only for the benchmark servers. It has no passphrase, so that
# runs need no one at the keyboard; it opens nothing but those servers.
BENCH_KEY=${BENCH_KEY:-"$HOME/.ssh/zeta-bench"}
SSH_OPTS=(-i "$BENCH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10
  -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$BENCH_REMOTE/known_hosts"
  -o ControlMaster=auto -o ControlPath="$BENCH_REMOTE/ssh-%h" -o ControlPersist=10m
  -o ServerAliveInterval=15 -o LogLevel=ERROR)

# The public (or with `private`, the private) address of a role.
host_ip() {
  local col=2
  [ "${2:-}" != private ] || col=3
  awk -v r="$1" -v c=$col '$1 == r { print $c }' "$BENCH_REMOTE/hosts"
}

# Every server's public address.
all_hosts() {
  awk '{ print $2 }' "$BENCH_REMOTE/hosts"
}

# Run a command as root on a server: remote ADDRESS COMMAND [ARGS...].
# Each argument reaches the remote command unchanged.
remote() {
  local h=$1
  shift
  ssh "${SSH_OPTS[@]}" "root@$h" "$(printf '%q ' "$@")"
}
