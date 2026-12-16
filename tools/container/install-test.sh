#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# deploy/install.sh on Amazon Linux 2023, as on a replicator host: run as root in
# public.ecr.aws/amazonlinux/amazonlinux:2023 by tests/container/test_install_al2023.py, with
# /in holding dfr.bundle (a commit of the working tree), this script and the systemctl stand-in.
#
#   bash /in/install-test.sh <the bundle's commit, 12 digits>
#
# The clone belongs to ssm-user, not root, as on a host where the operator cloned the repository:
# git refuses a plain rev-parse there, which is what the build hook must get past. It prints one
# "ok:" line per check and "install-test: all passed" at the end; the first failed check prints
# "FAIL:" with what install.sh printed, and exits 1. It runs under bash 3.2 as well.
set -euo pipefail

EXPECT=${1:?usage: install-test.sh <commit>}
CLONE=/home/ssm-user/dfr
VENV=/opt/dsql-fallback-replicator
WORK=/tmp/install-test
READ_BUILD='from dsql_fallback_replicator import version; print(version.text())'
mkdir -p "$WORK"

fail() {
  echo "FAIL: $*" >&2
  for f in "$WORK"/out "$WORK"/err; do
    if [ -s "$f" ]; then echo "--- $f" >&2; cat "$f" >&2; fi
  done
  exit 1
}
pass() { echo "ok: $*"; }
# install.sh as the operator runs it (from a Session Manager shell's /usr/bin), its exit code in CODE.
install_sh() {
  CODE=0
  (cd /usr/bin && sh "$CLONE/deploy/install.sh" "$@") > "$WORK/out" 2> "$WORK/err" || CODE=$?
  echo "--- install.sh $* (exit $CODE)"
  cat "$WORK/out"
  if [ -s "$WORK/err" ]; then sed 's/^/stderr: /' "$WORK/err"; fi
}
# What install.sh printed, as one line. grep -q reads it from a here-string, never from a pipe:
# under pipefail, a grep -q that stops at its first match could fail the writer with SIGPIPE.
joined() { tr '\n' ' ' < "$WORK/out"; }
mode() { stat -c '%a %U:%G' "$1"; }
expect_mode() {
  got=$(mode "$1")
  [ "$got" = "$2" ] || fail "$1 is $got, not $2"
  pass "$1 is $2"
}
quiet_screen() {
  # One line per step, the verdict and next: nothing of pip's or dnf's.
  noise='collecting|downloading|requirement already|successfully installed|last metadata|complete!'
  if grep -E -i "$noise|warning: running pip" "$WORK/out" "$WORK/err" > /dev/null; then
    fail "pip's or dnf's own output is on the screen"
  fi
  pass "nothing from pip or dnf on the screen"
}

dnf install -y -q git shadow-utils util-linux findutils > "$WORK/dnf" 2>&1 ||
  { cat "$WORK/dnf" >&2; fail "dnf install git"; }
useradd -m ssm-user
runuser -u ssm-user -- git clone -q -b main /in/dfr.bundle "$CLONE"
HEAD=$(runuser -u ssm-user -- git -C "$CLONE" rev-parse --short=12 HEAD)
[ "$HEAD" = "$EXPECT" ] || fail "the clone's HEAD is $HEAD, not $EXPECT"
# Root cannot read the tree with a plain git (another user's): the case the hook has to handle.
if git -C "$CLONE" rev-parse HEAD > /dev/null 2>&1; then
  echo "note: git here does not refuse another user's tree; the safe.directory case is not exercised"
fi
install -m 0755 /in/systemctl /usr/local/sbin/systemctl
hash -r
[ "$(command -v systemctl)" = /usr/local/sbin/systemctl ] || fail "the systemctl stand-in is not first on PATH"

# 1. A first install from the clone: installed, with the clone's commit.
install_sh
[ "$CODE" = 0 ] || fail "the first install exited $CODE"
grep -q "installed: dsql-fallback-replicator [^ ]* (build $EXPECT, " <<< "$(joined)" ||
  fail "no installed: line with $EXPECT"
if grep -E 'unknown|\+dirty' "$WORK/out" > /dev/null; then fail "the build is unknown or dirty"; fi
pass "installed: names the clone's commit $EXPECT"
[ ! -s "$WORK/err" ] || fail "the first install wrote to stderr"
quiet_screen
grep -q '^next: write the configuration' "$WORK/out" || fail "no next: for the configuration"
runuser -u dfr -- "$VENV/bin/dsql-fallback-replicator" --version > /dev/null || fail "--version does not run as dfr"
pass "the replicator runs as dfr"
TEXT=$(cd / && runuser -u dfr -- "$VENV/bin/python" -I -c "$READ_BUILD")
case "$TEXT" in *"(build $EXPECT, "*) pass "version.text(): $TEXT" ;; *) fail "version.text() is $TEXT" ;; esac
psql --version > /dev/null || fail "psql is not installed"
pass "psql: $(psql --version)"
expect_mode /etc/dsql-fallback-replicator/config.d "750 root:dfr"
expect_mode "$VENV" "755 root:root"
expect_mode /var/lib/dsql-fallback-replicator "755 dfr:dfr"
expect_mode /var/log/dsql-fallback-replicator "750 dfr:dfr"
expect_mode /var/log/dsql-fallback-replicator/activity.log "640 dfr:dfr"
LAST=$(tail -n 1 /var/log/dsql-fallback-replicator/activity.log)
grep -q "  install.sh  → installed [^ ]* ($EXPECT)$" <<< "$LAST" || fail "the activity line: $LAST"
pass "the activity log has the install"
if grep -E ' (enable|start|restart)( |$)' /tmp/systemctl.log > /dev/null; then
  fail "install.sh started or enabled the unit"
fi
pass "nothing enabled or started"
# Root built in ssm-user's clone: nothing in it is root's (no _build.py, no index git refreshed).
ROOTS=$(find "$CLONE" -user root | head -n 5)
[ -z "$ROOTS" ] || fail "root wrote into the clone: $ROOTS"
pass "nothing in the clone is root's"

# 2. A stale _build.py in the tree (root's, another commit): never trusted outside an sdist.
STALE=$CLONE/src/dsql_fallback_replicator/_build.py
printf "COMMIT = '0123456789ab'\nDIRTY = False\nBUILT = '2020-01-01'\n" > "$STALE"
install_sh
[ "$CODE" = 0 ] || fail "the reinstall exited $CODE"
# The build goes to the next line, 2 columns in, when it does not fit beside the verdict.
grep -Eq "reinstalled, the same build: dsql-fallback-replicator [^ ]+ +\(build $EXPECT, [^)]*\)" <<< "$(joined)" ||
  fail "no reinstalled, the same build: ... with $EXPECT"
if grep -q 0123456789ab "$WORK/out"; then fail "the stale _build.py was used"; fi
pass "the stale _build.py is ignored: reinstalled with $EXPECT"
quiet_screen

# 3. The MariaDB client on request.
install_sh --with-mysql-client
[ "$CODE" = 0 ] || fail "the install with --with-mysql-client exited $CODE"
command -v mariadb > /dev/null || command -v mysql > /dev/null || fail "neither mariadb nor mysql is installed"
pass "the MariaDB client is installed"
quiet_screen

# 4. A unit that is activating (a restart after a crash) is refused like a running one.
echo activating > /tmp/systemctl-state
install_sh
rm -f /tmp/systemctl-state
[ "$CODE" = 1 ] || fail "an activating unit: exit $CODE, not 1"
grep -q "the service is activating: stop it first" <<< "$(tr '\n' ' ' < "$WORK/err")" ||
  fail "no refusal for activating"
grep -q '^    dfr stop$' "$WORK/err" || fail "the refusal does not name dfr stop on a line of its own"
pass "an activating unit is refused"

echo "install-test: all passed"
