#!/bin/sh
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# install.sh: install or upgrade dsql-fallback-replicator on the replicator
# host, from the checkout of the repository this file is in (getting started,
# Install on the host). As root, with psql for dfr shell (the default):
#
#     sudo sh ~/dfr/deploy/install.sh
#
# With psql and the MariaDB client (a MySQL target), or with no SQL client:
#
#     sudo sh ~/dfr/deploy/install.sh --with-mysql-client
#     sudo sh ~/dfr/deploy/install.sh --no-sql-clients
#
# It installs python3.11 if missing (dnf), creates the service user dfr and
# its home (the service's state directory), installs the dependencies with
# their pinned hashes (requirements.lock.txt) and the replicator into
# /opt/dsql-fallback-replicator, the runbook and the getting-started guides
# (/opt/dsql-fallback-replicator/docs), the dfr wrapper
# (/usr/local/bin/dfr, which runs each command as root or as dfr) and the
# systemd unit, and creates the configuration's drop-in directory
# (/etc/dsql-fallback-replicator/config.d). Last, the SQL clients dfr shell
# opens: psql (postgresql17, else postgresql16), and with --with-mysql-client
# the MariaDB client (mariadb1011). A client that dnf cannot install is a
# warning with the command to run later, never a failed install.
#
# It never writes the configuration or the env file (dfr configure does), and
# it neither enables nor starts the service (dfr start does, after its
# checks). To upgrade: git pull (or check out a release's tag), dfr stop, run
# it again, then dfr start (runbook, Upgrading the replicator). It refuses
# while the service runs, and while a resync in the background (dfr admin
# resync) runs: let that end. It refuses a build whose _dfr_meta schema is
# older than the installed build's: once that build has migrated the target,
# this one's dfr start refuses it. The option --allow-older-schema installs
# it all the same, for a target the installed build never started on.
#
# It prints a line for each step that installs a package, then what it did:
# installed; upgraded or downgraded (from the build that was there before to
# this one, by their commits' history in this checkout, else by their
# versions), or changed to another build when neither follows the other or the
# two cannot be ordered; or reinstalled; with the build's commit. After that,
# whether this build's init migrates a _dfr_meta at the installed build's
# schema (one way: the build before cannot read it after; this script cannot
# read the target), a note when the checkout is not at a release tag (only
# where the repository has release tags), and the next step: dfr configure
# with no configuration yet, dfr start after an upgrade of a service started
# before, else dfr (it reads the host's state and names what is left to do).
# pip's and dnf's own output shows only when they fail. The activity log
# (dfr logs --activity) gets one line for the run.
#
# A host without access to the repository installs from a bundle built
# elsewhere instead (runbook, Infrastructure): with a
# dist/dsql_fallback_replicator-*.whl here, that wheel is installed and
# SHA256SUMS, when present, is checked first.
set -eu
# The service and the dfr wrapper run the installed files as dfr: readable by all, whatever
# umask sudo kept from the caller (027 on a hardened host).
umask 022

ROOT=${DFR_INSTALL_ROOT:-}       # empty: the host itself (a directory for the tests)
VENV=$ROOT/opt/dsql-fallback-replicator
STATE=$ROOT/var/lib/dsql-fallback-replicator
ETC=$ROOT/etc/dsql-fallback-replicator
LOGS=$ROOT/var/log/dsql-fallback-replicator
ACTIVITY=$LOGS/activity.log      # observability.activity_log's default
UNIT=dsql-fallback-replicator.service
NAME=dsql-fallback-replicator
SOURCE=$(cd "$(dirname "$0")/.." && pwd)
PYTHON=${PYTHON:-python3.11}
PSQL_PACKAGES="postgresql17 postgresql16"     # the newest first: an older AL2023 release may lack 17
MYSQL_PACKAGE=mariadb1011
# The installed build, as dfr --version names it (the version module; an older build has none).
READ_BUILD='from dsql_fallback_replicator import version; print(version.text())'

# Text wrapped at 76 columns between words, as the tool's screens, the lines after the first at
# $1, spaces (a verdict's 2; a note's none, as say). A word longer than that stays whole, and words
# glued (glued) stay on one line: a build, or a citation, is never split (the 2026-12-07 output
# review, finding INST-4).
GLUE=$(printf '\037')
glued() { printf '%s\n' "$1" | tr ' ' "$GLUE"; }
hung() {
  hg_pad=$1
  shift
  hg_out=""
  set -f
  # shellcheck disable=SC2048  # the text split into words (set -f: no globbing)
  for hg_word in $*; do
    if [ -z "$hg_out" ]; then
      hg_out=$hg_word
    elif [ $(( ${#hg_out} + 1 + ${#hg_word} )) -le 76 ]; then
      hg_out="$hg_out $hg_word"
    else
      printf '%s\n' "$hg_out" | tr "$GLUE" ' '
      hg_out=$hg_pad$hg_word
    fi
  done
  set +f
  printf '%s\n' "$hg_out" | tr "$GLUE" ' '
}
say() { hung "" "$@"; }
# A command on lines of its own, to paste as it is: indent 4, at most 76 columns, " \" at the end
# of every line but the last and the rest at indent 6. Each argument is one word, quoted for the
# shell (a word longer than the line stays whole).
command_lines() {
  cl_line=""
  for cl_word in "$@"; do
    if [ -z "$cl_line" ]; then
      cl_line="    $cl_word"
    elif [ $(( ${#cl_line} + 1 + ${#cl_word} + 2 )) -le 76 ]; then
      cl_line="$cl_line $cl_word"
    else
      printf '%s \\\n' "$cl_line"
      cl_line="      $cl_word"
    fi
  done
  printf '%s\n' "$cl_line"
}
# The command lines read from stdin as one block to copy (R-A of the 2026-12-08 output batch, as
# the tool's screens do it): from 2 lines on, between "-- copy from here: N lines" and "-- to
# here", each "-" up to column 76 (ASCII: a box-drawing line is two columns a character wide on a
# CJK terminal). A marker pasted by mistake is harmless: "--: command not found".
copy_block() {
  cb_text=""
  cb_count=0
  while IFS= read -r cb_line; do
    cb_text="$cb_text$cb_line
"
    cb_count=$((cb_count + 1))
  done
  if [ "$cb_count" -ge 2 ]; then marker "  -- copy from here: $cb_count lines "; fi
  printf '%s' "$cb_text"
  if [ "$cb_count" -ge 2 ]; then marker "  -- to here "; fi
}
marker() {
  mk_line=$1
  while [ ${#mk_line} -lt 76 ]; do mk_line="$mk_line-"; done
  printf '%s\n' "$mk_line"
}
# Ownership, on the host. Under DFR_INSTALL_ROOT (the tests, not root) it is noted in $ROOT/owners.
own() {
  if [ -z "$ROOT" ]; then
    chown "$@"
  else
    echo "chown $*" >> "$ROOT/owners"
  fi
}
# One line in the activity log, as every dfr command writes one. It never fails the install: no
# log directory yet (a first install that stopped early) writes nothing. A missing file is created
# as dfr's (0640), so that root never owns the file dfr's commands append to.
record() {
  [ -d "$LOGS" ] || return 0
  if [ ! -e "$ACTIVITY" ]; then
    (umask 137 && : > "$ACTIVITY") 2> /dev/null || return 0
    own dfr:dfr "$ACTIVITY" 2> /dev/null || true
  fi
  rc_user=${SUDO_USER:-}
  if [ -z "$rc_user" ]; then rc_user=$(id -un 2> /dev/null) || rc_user=""; fi
  rc_now=$(date -u +%Y-%m-%dT%H:%M:%SZ 2> /dev/null) || rc_now="?"
  # \342\206\222: the arrow of the activity log's lines, in UTF-8
  printf '%s  %s  %s  \342\206\222 %s\n' "$rc_now" "${rc_user:-?}" "install.sh$ARGS" "$1" >> "$ACTIVITY" \
    2> /dev/null || true
}

# A failure names the step it stopped at and why, then the house next: line with the step's remedy
# (none: run it again) and the command (the 2026-12-07 output review, finding INST-3), after one
# blank line as every screen's first next: (F7 of the review of 2026-12-08); a refusal (exit
# before anything changed) says why itself.
STEP=""
HINT=""
FIX=""
OUT=""
ARGS=""
SCRIPT=$0
step() { STEP=$1; HINT=$2; FIX=${3:-}; }
again() {     # the command to run this again
  # shellcheck disable=SC2086  # the options: one word each
  command_lines sudo sh "$SCRIPT" $ARGS
}
stopped() {
  code=$?
  if [ -n "$OUT" ]; then rm -f "$OUT"; fi
  if [ "$code" != 0 ] && [ -n "$STEP" ]; then
    say "install.sh stopped at $STEP: $HINT; nothing was started" >&2
    echo >&2
    say "next: ${FIX:+$FIX, then }run it again:" >&2
    again | copy_block >&2
    record "stopped at $STEP"
  fi
}
trap stopped EXIT
# Why, then the commands that follow it, each on lines of its own (AGAIN: the command to run this
# again). A word that starts with "then: " is the label of the next block: the command before it
# asks (dfr stop), so it is the last line of its block; pasted with the line after it, it read
# that line as its answer.
refuse() {
  STEP=""
  say "install.sh: $1" >&2
  shift
  rf_block=""
  for line in "$@"; do
    case "$line" in
      "then: "*) printf '%s' "$rf_block" | copy_block >&2; rf_block=""; say "$line" >&2 ;;
      AGAIN) rf_block="$rf_block$(again)
" ;;
      *) rf_block="$rf_block$(command_lines "$line")
" ;;
    esac
  done
  printf '%s' "$rf_block" | copy_block >&2
  exit 1
}
# A step's command whose own output shows only when it fails (pip's notes, dnf's progress).
quietly() {
  qt_code=0
  "$@" > "$OUT" 2>&1 || qt_code=$?
  if [ "$qt_code" != 0 ]; then cat "$OUT" >&2; fi
  return "$qt_code"
}
has() { command -v "$1" > /dev/null 2>&1; }
# An item under the verdict, at indent 2 and its text's column after a wrap (4): "! ..." for what
# needs a decision, else a fact.
aside() { hung "    " "$GLUE$GLUE$1"; }

# The newest _dfr_meta schema a build's meta/schema.py (on stdin) names: its largest
# "Migration(N,", read as text, so that no build's code runs as root (the benchmark review of
# 2026-12-09, rank 14); every build since the first names its migrations so, on lines of their
# own or in one tuple. Nothing when it names none: cannot tell, which is never refused. At most 9
# digits, so that test's numbers never overflow.
schema_of() {
  sed -n -e 's/^Migration(\([0-9]\{1,9\}\),.*/\1/p' -e 's/^.*[^A-Za-z0-9_]Migration(\([0-9]\{1,9\}\),.*/\1/p' | {
    so_max=""
    while IFS= read -r so_n; do
      if [ -z "$so_max" ] || [ "$so_n" -gt "$so_max" ]; then so_max=$so_n; fi
    done
    printf '%s\n' "$so_max"
  }
}
# A wheel's meta/schema.py, read by the system's python as a zip member (-I: nothing of this
# directory or the environment is imported); nothing when it cannot be read.
READ_SCHEMA='import sys, zipfile
sys.stdout.write(zipfile.ZipFile(sys.argv[1]).read("dsql_fallback_replicator/meta/schema.py").decode("utf-8", "replace"))'

# git in the checkout this runs from (the benchmark review of 2026-12-09, rank 14), as the build
# hook runs it: never above it (a tree without .git inside another repository is not that one's),
# with no optional lock and nothing pointing elsewhere; on the host as the checkout's owner, never
# as root in another user's clone (its configuration could run a command). 125: no .git here, no
# git, or no such owner.
in_git() {
  [ -e "$SOURCE/.git" ] && has git || return 125
  ig_owner=root
  if [ -z "$ROOT" ]; then
    ig_owner=$(stat -c %U "$SOURCE" 2> /dev/null) || return 125
  fi
  (
    unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_OBJECT_DIRECTORY
    GIT_CEILING_DIRECTORIES=$(dirname "$SOURCE")
    GIT_OPTIONAL_LOCKS=0
    export GIT_CEILING_DIRECTORIES GIT_OPTIONAL_LOCKS
    if [ "$ig_owner" = root ]; then
      exec git -C "$SOURCE" "$@"
    fi
    has runuser || exit 125
    exec runuser -u "$ig_owner" -- git -C "$SOURCE" "$@"
  )
}

SQL_CLIENTS=psql
OLDER_SCHEMA=""
for arg in "$@"; do
  case "$arg" in
    --with-mysql-client) SQL_CLIENTS="psql mysql" ;;
    --no-sql-clients) SQL_CLIENTS=none ;;
    --allow-older-schema) OLDER_SCHEMA=yes ;;
    -h|--help) sed -n '/^# install.sh:/,/^set -eu$/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'; exit 0 ;;
    *) refuse "unknown option $arg (it takes --with-mysql-client, --no-sql-clients or --allow-older-schema)" ;;
  esac
  ARGS="$ARGS $arg"
done
case "$ARGS" in
  *--no-sql-clients*--with-mysql-client*|*--with-mysql-client*--no-sql-clients*)
    refuse "--with-mysql-client and --no-sql-clients exclude each other: give one" ;;
esac
# The path in the command to run it again, quoted for the shell when it holds more than safe
# characters.
SCRIPT=$SOURCE/deploy/install.sh
case "$SCRIPT" in
  *[!A-Za-z0-9_./+:@%-]*) SCRIPT="'$(printf '%s\n' "$SCRIPT" | sed "s/'/'\\\\''/g")'" ;;
esac

if [ -z "$ROOT" ] && [ "$(id -u)" != 0 ]; then
  refuse "it needs root; run it with sudo:" AGAIN
fi
cd "$SOURCE"
for f in requirements.lock.txt deploy/dfr deploy/$UNIT docs/runbook.md; do
  if [ ! -f "$f" ]; then
    refuse "$SOURCE/$f is missing: run it from a complete checkout of the repository"
  fi
done
WHEEL=""
set -- dist/dsql_fallback_replicator-*.whl
if [ -f "$1" ]; then
  if [ "$#" != 1 ]; then
    refuse "expected one dist/dsql_fallback_replicator-*.whl in $SOURCE, found: $*"
  fi
  WHEEL=$1
elif [ ! -f pyproject.toml ] || [ ! -f requirements.build.txt ]; then
  refuse "$SOURCE has neither the source (pyproject.toml, requirements.build.txt) nor a wheel in dist/"
fi
# Replacing the files under a running run could mix two versions in one process. Only inactive
# or failed is stopped: activating (a start, or a restart after a crash) is refused like active.
SERVICE=$(systemctl show --property=ActiveState --value "$UNIT" 2> /dev/null || true)
case "$SERVICE" in
  inactive|failed) ;;
  "") refuse "systemctl cannot tell whether $UNIT runs (systemctl show $UNIT); install.sh needs systemd" ;;
  *) refuse "the service is $SERVICE: stop it first (it asks):" "dfr stop" "then: run this again:" AGAIN ;;
esac
# A resync in the background (a transient unit of its own) runs the installed files too: refused
# the same way. No stop is offered: a resync stopped part way leaves its tables half-reloaded
# (status BROKEN, resync_unfinished) until the same resync runs again; dfr status follows it.
RESYNC_UNIT=$NAME-resync
RESYNC=$(systemctl show --property=ActiveState --value "$RESYNC_UNIT" 2> /dev/null || true)
case "$RESYNC" in
  inactive|failed) ;;
  "") refuse "systemctl cannot tell whether $RESYNC_UNIT runs (systemctl show $RESYNC_UNIT); install.sh needs systemd" ;;
  *) refuse "a resync is $RESYNC ($RESYNC_UNIT): let it end first (a resync stopped part way leaves its tables half-reloaded until it runs again); see it with:" \
       "dfr status" "then: run this again:" AGAIN ;;
esac
OUT=$(mktemp "${TMPDIR:-/tmp}/dfr-install.XXXXXX")
# A bundle's checksums, when they came with it: a copy cut short or changed on the way stops here.
if [ -n "$WHEEL" ] && [ -f SHA256SUMS ]; then
  step "the bundle's checksums" "a file differs from SHA256SUMS" "copy the bundle over once more"
  sha256sum --check --quiet SHA256SUMS
fi

# The installed build, run through "$@" (nothing, or as_dfr): the version module's text; else
# --version's, as "(build unknown)" (a build from before the version module); else nothing.
installed_build() {
  ib_text=$("$@" "$VENV/bin/python" -I -c "$READ_BUILD" 2> /dev/null) || ib_text=""
  if [ -z "$ib_text" ]; then
    ib_text=$("$@" "$VENV/bin/dsql-fallback-replicator" --version 2> /dev/null) || ib_text=""
    case "$ib_text" in
      ""|*"(build "*) ;;
      *) ib_text="$ib_text (build unknown)" ;;
    esac
  fi
  printf '%s\n' "$ib_text"
}
# The build there before, for the upgraded line: nothing for a first install.
OLD=""
if [ -x "$VENV/bin/python" ] && [ -x "$VENV/bin/dsql-fallback-replicator" ]; then
  OLD=$(cd / && installed_build)
fi
# The _dfr_meta schema of the build there before (its installed meta/schema.py) and of this one
# (the source's, or the wheel's), before anything is replaced; only for an upgrade. Empty: cannot
# tell.
OLD_SCHEMA=""
NEW_SCHEMA=""
if [ -n "$OLD" ]; then
  set -- "$VENV"/lib/python3*/site-packages/dsql_fallback_replicator/meta/schema.py
  if [ "$#" = 1 ] && [ -f "$1" ]; then OLD_SCHEMA=$(schema_of < "$1"); fi
  if [ -n "$WHEEL" ]; then
    if has "$PYTHON"; then NEW_SCHEMA=$("$PYTHON" -I -c "$READ_SCHEMA" "$WHEEL" 2> /dev/null | schema_of); fi
  elif [ -f src/dsql_fallback_replicator/meta/schema.py ]; then
    NEW_SCHEMA=$(schema_of < src/dsql_fallback_replicator/meta/schema.py)
  fi
fi
# A build older than the installed one's _dfr_meta, before anything changed (the benchmark review
# of 2026-12-09, rank 14): on a target the installed build started, _dfr_meta is at its schema,
# which this build's dfr start refuses (it cannot read it), and the fallback would be left with a
# build that cannot start. The way past it is typed, never a line to copy. Nothing on the target
# changes either way.
if [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ] && [ "$NEW_SCHEMA" -lt "$OLD_SCHEMA" ] && [ -z "$OLDER_SCHEMA" ]; then
  record "refused: older schema $NEW_SCHEMA < $OLD_SCHEMA"
  refuse "this build uses _dfr_meta schema $NEW_SCHEMA, older than the installed build's $OLD_SCHEMA: on a\
 target that build started, this one's dfr start refuses; nothing was installed: install a build with\
 schema $OLD_SCHEMA or later, or $(glued "add --allow-older-schema") only if the installed build never\
 started on this target $(glued "(runbook, Upgrading the replicator)")"
fi

if ! command -v "$PYTHON" > /dev/null 2>&1; then
  step "python3.11" "dnf could not install it (its output is above)" \
    "give the host access to the Amazon Linux repositories"
  echo "installing python3.11 (dnf)"
  quietly dnf install -y -q python3.11
fi
step "the service user dfr" "useradd could not create it (its message is above)"
if ! id dfr > /dev/null 2>&1; then
  useradd --system --shell /sbin/nologin --home /var/lib/dsql-fallback-replicator dfr
fi
# dfr's home and the unit's StateDirectory= (0755, owned by dfr), for the commands run through
# dfr before the first start; systemd creates it only then.
step "the state directory" "it could not create $STATE"
if [ ! -d "$STATE" ]; then
  install -d -m 0755 "$STATE"
  own dfr:dfr "$STATE"
fi
step "the virtual environment" "$PYTHON -m venv could not create $VENV (its output is above)"
if [ ! -x "$VENV/bin/pip" ]; then
  quietly "$PYTHON" -m venv "$VENV"
fi
pip_install() { quietly "$VENV/bin/pip" install --quiet --disable-pip-version-check "$@"; }
# pip's steps are the longest and print nothing of their own: a line, as for each dnf install
# (the 2026-12-07 output review, finding INST-1).
echo "installing the replicator and its dependencies (pip)"
step "the dependencies" "pip could not install requirements.lock.txt (its output is above)" \
  "give the host access to PyPI (or set PIP_INDEX_URL to a mirror)"
pip_install --require-hashes -r requirements.lock.txt
step "the replicator" "pip could not install it (its output is above)"
if [ -n "$WHEEL" ]; then
  pip_install --no-deps --force-reinstall "$WHEEL"
else
  # From the source: the build backend pinned like the dependencies, not fetched by pip unchecked.
  # Its hook records the checkout's commit (hatch_build.py). hatchling imports the hook from the
  # checkout: without bytecode, so that no root-owned __pycache__ is left in the operator's clone.
  pip_install --require-hashes -r requirements.build.txt
  (export PYTHONDONTWRITEBYTECODE=1 && pip_install --no-deps --no-build-isolation --force-reinstall .)
fi
# An install made before under a stricter umask: readable by dfr again.
chmod -R u+rwX,go+rX "$VENV"

step "the files" "the runbook, a guide, the dfr wrapper, the unit or a directory could not be installed"
install -d "$ETC" "$VENV/docs" "$ROOT/usr/local/bin" "$ROOT/etc/systemd/system"
# The configuration's drop-ins (dfr config set, and the clone's script through it): root's,
# readable by dfr.
install -d -m 0750 "$ETC/config.d"
own root:dfr "$ETC/config.d"
# The activity log's directory (the unit's LogsDirectory=), for the commands run through dfr.
install -d -m 0750 "$LOGS"
own dfr:dfr "$LOGS"
install -m 0644 docs/runbook.md "$VENV/docs/"
# The getting-started guides, next to the runbook (dfr --help names the directory); a checkout
# without one leaves no copy of an older install behind.
for f in getting-started.md getting-started.ko.md; do
  if [ -f "docs/$f" ]; then install -m 0644 "docs/$f" "$VENV/docs/"; else rm -f "$VENV/docs/$f"; fi
done
install -m 0755 deploy/dfr "$ROOT/usr/local/bin/dfr"
# The unit there before, kept when it may hold an edit. One whose settings (the lines that are not a
# comment, # or ;, and not blank: what systemd reads) are this version's is replaced silently,
# whatever its comments, its sha256 or the record say, and with no sha256sum too (re-test Q-13); a
# grep that cannot read it prints nothing, so the record decides. Of the others, one the last
# install recorded (install.sha256, below) unchanged is replaced silently too; one changed since,
# or with no record to tell (an install of an earlier version, a host without sha256sum), is moved
# to $UNIT.dfr-old (replacing an older one, the last install's) before this version's is installed,
# and said under the verdict. An edit belongs in a drop-in, which an upgrade never touches (sudo
# systemctl edit). A deviation from the plan, written down: with no record a unit whose settings
# differ is kept too, not replaced with a note only: no setting that may be an edit is lost; an
# edit of comments only is replaced (re-test Q-13).
settings() { grep -v -e '^[[:space:]]*[#;]' -e '^[[:space:]]*$' "$1" 2> /dev/null; }
sum_of() { so_sum=$(sha256sum < "$1" 2> /dev/null) && printf '%s\n' "${so_sum%% *}"; }
recorded() {     # the sha256 install.sha256 has for the path $1 (sha256sum's "HASH  PATH" lines)
  [ -f "$VENV/install.sha256" ] || return 0
  while IFS=' ' read -r rd_sum rd_path; do
    if [ "$rd_path" = "$1" ]; then printf '%s\n' "$rd_sum"; return 0; fi
  done < "$VENV/install.sha256"
}
UNIT_FILE=$ROOT/etc/systemd/system/$UNIT
KEPT=""
if [ -f "$UNIT_FILE" ] && [ "$(settings "$UNIT_FILE")" != "$(settings "deploy/$UNIT")" ]; then
  HAD=$(sum_of "$UNIT_FILE") || HAD=""
  WAS=$(recorded "$UNIT_FILE")
  if [ -z "$HAD" ] || [ "$HAD" != "$WAS" ]; then
    mv -f "$UNIT_FILE" "$UNIT_FILE.dfr-old"
    KEPT=unknown
    if [ -n "$HAD" ] && [ -n "$WAS" ]; then KEPT=edited; fi
  fi
fi
install -m 0644 "deploy/$UNIT" "$ROOT/etc/systemd/system/"
# What dfr --version --verbose compares the wrapper and the unit with: their sha256 as
# installed here, as sha256sum prints them, read as dfr (umask 022: 0644). A diagnostic: without
# sha256sum the install goes on and an older record goes, so dfr says "not recorded", not a
# wrong "as installed".
if ! sha256sum "$ROOT/usr/local/bin/dfr" "$ROOT/etc/systemd/system/$UNIT" > "$VENV/install.sha256" 2> /dev/null; then
  rm -f "$VENV/install.sha256"
fi
step "systemd" "systemctl daemon-reload failed"
systemctl daemon-reload
# As dfr on the host, as the service and the wrapper run it: files dfr cannot read stop here.
as_dfr() {
  if [ -z "$ROOT" ]; then
    (cd / && runuser -u dfr -- "$@")
  else
    (cd / && "$@")
  fi
}
step "the version" "the installed replicator does not run as dfr (its message is above)" \
  "check the modes under $VENV"
VERSION=$(as_dfr "$VENV/bin/dsql-fallback-replicator" --version)
NEW=$(installed_build as_dfr)
if [ -z "$NEW" ]; then NEW="$VERSION (build unknown)"; fi
STEP=""

# The SQL clients: optional. A failure warns with the command to run later and the install goes on.
found() { has "$1" || { [ "$1" = mysql ] && has mariadb; }; }     # dfr shell also runs mariadb for mysql
client() {    # the command, then the packages that provide it, the preferred first
  name=$1
  shift
  if found "$name"; then return 0; fi
  if ! has dnf; then
    say "warning: $name is not installed and this host has no dnf; dfr shell needs it" >&2
    return 0
  fi
  echo "installing $name (dnf)"
  hint=""
  tried=""
  dnf_said=""     # dnf's lines, shown under the warning only: a fallback that installs hides them
  for package in "$@"; do
    if said=$(dnf install -y -q "$package" 2>&1 > /dev/null); then
      if found "$name"; then return 0; fi
      say "warning: dnf installed $package, but this host still has no $name command; dfr shell needs it" >&2
      return 0
    fi
    [ -z "$said" ] || dnf_said="$dnf_said
$(printf '%s\n' "$said" | sed "s/^/  dnf ($package): /")"
    hint="${hint:+$hint || }sudo dnf install -y $package"
    tried="${tried:+$tried or }$package"
  done
  # Every package in turn, the newest first: the one this release has installs. One warning per
  # client, its command, then dnf's own lines (the 2026-12-07 output review, finding INST-2).
  say "warning: $name is not installed (dfr shell needs it): dnf could not install $tried; to install" \
    "it later, on this host:" >&2
  # shellcheck disable=SC2086  # one word each
  command_lines $hint >&2
  [ -z "$dnf_said" ] || printf '%s\n' "${dnf_said#?}" >&2
}
# shellcheck disable=SC2086  # the packages: one word each
case "$SQL_CLIENTS" in *psql*) client psql $PSQL_PACKAGES ;; esac
case "$SQL_CLIENTS" in *mysql*) client mysql "$MYSQL_PACKAGE" ;; esac

# What it did, in one line, and the same in the activity log with the builds alone:
# "dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)" is "0.1.0 (7f3e2a1c9b04)" there.
brief() { printf '%s\n' "$1" | sed -e "s/^$NAME //" -e 's/(build \([^,)]*\)[^)]*)/(\1)/'; }
# A build's text with its "(build ...)" glued, so that a wrap never splits it.
glued_build() {
  gb_head=${1%%"(build "*}
  printf '%s%s\n' "$gb_head" "$(glued "${1#"$gb_head"}")"
}
# The verdict at hang 2, its build on a line of its own when it does not fit; an upgrade's new
# build on the next, after the screens' arrow (the 2026-12-07 output review, finding INST-4).
verdict() { hung "  " "$1"; }
# A build's commit and version, from its text: nothing when it has none (build unknown).
commit_of() { printf '%s\n' "$1" | sed -n 's/.*(build \([0-9a-f]\{7,40\}\)\(+dirty\)\{0,1\}[,)].*/\1/p'; }
version_of() { printf '%s\n' "$1" | sed -n "s/^$NAME \([^ ]*\).*/\1/p"; }
# Which way the build changed (the benchmark review of 2026-12-09, rank 14): upgraded when the old
# commit is an ancestor of the new one, downgraded the other way round, from this checkout's git
# when it knows both; else by the versions (sort -V), plain release numbers only: sort -V does not
# order a pre-release, dev, post or local part as PEP 440 does (0.2.0rc1 before 0.2.0). Commits
# neither of which follows the other, one commit built twice (one of them dirty), equal or
# unreadable versions, and a version with anything but digits and dots: changed to another build.
direction() {
  dr_old=$(commit_of "$OLD")
  dr_new=$(commit_of "$NEW")
  if [ -n "$dr_old" ] && [ -n "$dr_new" ] && [ "$dr_old" != "$dr_new" ] \
      && in_git cat-file -e "$dr_old^{commit}" > /dev/null 2>&1 && in_git cat-file -e "$dr_new^{commit}" > /dev/null 2>&1; then
    if in_git merge-base --is-ancestor "$dr_old" "$dr_new" > /dev/null 2>&1; then
      echo upgraded
    elif in_git merge-base --is-ancestor "$dr_new" "$dr_old" > /dev/null 2>&1; then
      echo downgraded
    else
      echo "changed to another build"
    fi
    return 0
  fi
  dr_old=$(version_of "$OLD")
  dr_new=$(version_of "$NEW")
  dr_first=""
  if [ -n "$dr_old" ] && [ -n "$dr_new" ] && [ "$dr_old" != "$dr_new" ]; then
    case "$dr_old$dr_new" in
      *[!0-9.]*) ;;
      *) dr_first=$(printf '%s\n%s\n' "$dr_new" "$dr_old" | sort -V 2> /dev/null | sed -n 1p) ;;
    esac
  fi
  case "$dr_first" in
    "") echo "changed to another build" ;;
    "$dr_old") echo upgraded ;;
    *) echo downgraded ;;
  esac
}
SAME=""
# Two schemas read and different: two builds, whatever their texts say (a tarball's, an export's
# or a bundle's build is unknown on both sides: batch C's review, C-UX-2).
SCHEMAS_DIFFER=""
if [ -n "$OLD" ] && [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ] && [ "$OLD_SCHEMA" != "$NEW_SCHEMA" ]; then
  SCHEMAS_DIFFER=yes
fi
if [ -z "$OLD" ]; then
  verdict "installed: $(glued_build "$NEW")"
  record "installed $(brief "$NEW")"
elif [ "$(brief "$OLD")" = "$(brief "$NEW")" ] && [ -z "$SCHEMAS_DIFFER" ]; then
  # The same version and commit: the same build, whatever day each was built on. With no commit
  # (build unknown) or a dirty one, the same version and schema cannot tell two builds apart, so
  # the verdict claims no more than reinstalled: (re-test Q-14; batch C's C-UX-2 still holds:
  # never "the same build").
  case "$NEW" in
    *"(build unknown)"*|*+dirty*) verdict "reinstalled: $(glued_build "$NEW")" ;;
    *) verdict "reinstalled, the same build: $(glued_build "$NEW")"; SAME=yes ;;
  esac
  record "reinstalled $(brief "$NEW")"
else
  CHANGED=$(direction)
  verdict "$CHANGED: $(glued_build "$OLD")"
  # \342\206\222: the arrow, in UTF-8
  printf '  \342\206\222 %s\n' "${NEW#"$NAME "}"
  record "$CHANGED $(brief "$OLD") -> $(brief "$NEW")"
fi
# The unit kept before this version's replaced it (above): where, and where an edit
# belongs.
case "$KEPT" in
  edited) aside "! the unit was edited since the last install: that one is kept as $UNIT_FILE.dfr-old;\
 put the edit in a drop-in, which upgrades keep $(glued "(sudo systemctl edit $NAME)")" ;;
  unknown) aside "! the unit was not this version's, and no record says whether it was edited: it is kept\
 as $UNIT_FILE.dfr-old; put any edit in a drop-in $(glued "(sudo systemctl edit $NAME)")" ;;
esac
# A checkout that is not at a release tag, where the repository has release tags (the benchmark
# review of 2026-12-09, rank 14): a git pull takes the default branch's newest commit, which is no
# release. Never for a wheel (the bundle's build is not the checkout's), a tarball or an export
# without .git; never a refusal.
if [ -z "$WHEEL" ] && [ -n "$(in_git tag -l 'v*' 2> /dev/null)" ] \
    && ! in_git describe --tags --exact-match --match 'v*' HEAD > /dev/null 2>&1; then
  AT=$(in_git describe --tags --match 'v*' --always HEAD 2> /dev/null) || AT=""
  aside "! this checkout is not at a release tag${AT:+ ($AT)}: to pin a release, check out its tag\
 $(glued "(runbook, Upgrading the replicator)")"
fi
# What this build does to _dfr_meta (the benchmark review of 2026-12-09, rank 14), after an
# upgrade: its init (which dfr start runs when it is needed) migrates one at the schema before,
# one way, when this build's schema is newer. Said as the build's fact, not the target's, which
# this script cannot read: the target may have no _dfr_meta yet (a re-run during the
# preparation), or need dfr init alone (after a rollback; batch C's review, C-UX-4). None for a
# first install, nor for the same build when a schema cannot be read (it changes nothing); the
# same schema says nothing (re-test Q-15): MIGRATES=no only picks next:.
MIGRATES=""
if [ -n "$OLD" ]; then
  if [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ]; then
    if [ "$NEW_SCHEMA" -gt "$OLD_SCHEMA" ]; then
      MIGRATES=yes
      aside "! this build's init, $(glued "which dfr start runs,") migrates a _dfr_meta at schema $OLD_SCHEMA to\
 $NEW_SCHEMA, one way: the build before cannot read it after $(glued "(runbook, Upgrading the replicator)")"
    elif [ "$NEW_SCHEMA" -eq "$OLD_SCHEMA" ]; then
      MIGRATES=no
    else
      MIGRATES=older
      aside "! this build uses _dfr_meta schema $NEW_SCHEMA, older than the build before's $OLD_SCHEMA, so\
 $(glued "its dfr start") refuses a target that build migrated (--allow-older-schema)"
    fi
  elif [ -z "$SAME" ]; then
    aside "_dfr_meta: cannot tell whether this build changes it; $(glued "dfr start") says so before it asks"
  fi
fi
# The next step from the state, one command: no configuration yet (dfr configure installs it
# itself); a service that was started before (dfr start enables it), stopped for this upgrade
# (dfr start joins init when this version migrates _dfr_meta); else a re-run during the
# preparation, or a service no longer enabled at boot (after a rollback): dfr reads the host's
# state, changes nothing and names the step. One blank line before it (F7 of the review of
# 2026-12-08).
echo
if [ ! -f "$ETC/config.yaml" ]; then
  say "next: write the configuration (getting started, Write the configuration):"
  command_lines "dfr configure"
elif [ "$(systemctl is-enabled "$UNIT" 2> /dev/null || true)" = enabled ]; then
  case "$MIGRATES" in
    yes) say "next: start replication again; it checks, says what it changes on the target (_dfr_meta," \
           "one way) and asks first $(glued "(runbook, Upgrading the replicator):")" ;;
    no) say "next: start replication again; it checks and asks first:" ;;
    # Installed with --allow-older-schema (batch C's review, C-UX-3): its start goes on only on a
    # _dfr_meta the build before never migrated.
    older) say "next: start replication again; it checks and asks first, and refuses a _dfr_meta the build" \
             "before migrated $(glued "(runbook, Upgrading the replicator):")" ;;
    *) say "next: start replication again; it checks and asks first, and updates its tables on the" \
         "target (_dfr_meta) when this version needs it $(glued "(runbook, Upgrading the replicator):")" ;;
  esac
  command_lines "dfr start"
else
  say "next: see what is left to do (it reads the host's state, changes nothing):"
  command_lines "dfr"
fi
