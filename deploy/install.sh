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
# the MariaDB client (mariadb1011). A client that dnf cannot install is never
# a failed install: dfr shell names it, with the command that installs it.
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
# On a terminal, one line shows the step that runs (dnf, pip) and its time,
# erased when the step ends. The screen is then what was installed, with the
# build's commit, and the next step: dfr configure with no configuration yet,
# dfr start after an upgrade of a service started before, else dfr (it reads
# the host's state and names what is left to do). A refusal says why, and a
# stop says what is done and what is left; each gives the line to run.
#
# The rest goes to /var/log/dsql-fallback-replicator/install.log (root's; the
# run before is install.log.1): each step and its time, the last lines of
# pip's or dnf's output when it fails, the build there before and which way
# it changed (upgraded, downgraded, changed to another build, or
# reinstalled), whether this build's init migrates the installed build's
# _dfr_meta (one way), a note when the checkout is not at a release tag, and
# the SQL clients dnf could not install. The activity log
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
# install.log once it is open (below); until then nothing is kept.
exec 4> /dev/null

ROOT=${DFR_INSTALL_ROOT:-}       # empty: the host itself (a directory for the tests)
VENV=$ROOT/opt/dsql-fallback-replicator
STATE=$ROOT/var/lib/dsql-fallback-replicator
ETC=$ROOT/etc/dsql-fallback-replicator
LOGS=$ROOT/var/log/dsql-fallback-replicator
ACTIVITY=$LOGS/activity.log      # observability.activity_log's default
LOG=$LOGS/install.log
UNIT=dsql-fallback-replicator.service
NAME=dsql-fallback-replicator
SOURCE=$(cd "$(dirname "$0")/.." && pwd)
PYTHON=${PYTHON:-python3.11}
PSQL_PACKAGES="postgresql17 postgresql16"     # the newest first: an older AL2023 release may lack 17
MYSQL_PACKAGE=mariadb1011
# The installed build, as dfr --version names it (the version module; an older build has none),
# and its whole id and day (12 digits and +dirty, which the screen's 7 cannot tell apart from
# another build's; "/" when none is recorded): the comparisons read the id, never the text.
READ_BUILD='from dsql_fallback_replicator import version; print(version.text())'
READ_ID='from dsql_fallback_replicator import version; b = version.build(); print((version.build_id(b) or "") + "/" + (b.built or ""))'
START=$(date +%s)

# Text wrapped at 76 columns between words, the lines after the first at $1, spaces (an item's
# 4; a note's none, as say). A word longer than that stays whole, and words glued (glued) stay
# on one line: a build, or a command, is never split (the 2026-12-07 output review, INST-4).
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
# A command on lines of its own, to paste as it is: at $1 (indent 4, or 6 after "dfr stop &&"),
# at most 76 columns, " \" at the end of every line but the last and the rest at indent 6. Each
# argument after it is one word, quoted for the shell (a word longer than the line stays whole).
indented() {
  cl_line=""
  cl_lead=$1
  shift
  for cl_word in "$@"; do
    if [ -z "$cl_line" ]; then
      cl_line="$cl_lead$cl_word"
    elif [ $(( ${#cl_line} + 1 + ${#cl_word} + 2 )) -le 76 ]; then
      cl_line="$cl_line $cl_word"
    else
      printf '%s \\\n' "$cl_line"
      cl_line="      $cl_word"
    fi
  done
  printf '%s\n' "$cl_line"
}
command_lines() { indented "    " "$@"; }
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
# Lines for the screen (out: standard output; err: standard error) and the same in install.log;
# note: install.log only. Writing the log never fails the install.
keep() { printf '%s\n' "$@" >&4 2> /dev/null || true; }
out() { printf '%s\n' "$@"; keep "$@"; }
err() { printf '%s\n' "$@" >&2; keep "$@"; }
note() { keep "$@"; }
# Seconds as the tool's screens say a duration (output.format_duration): its two most
# significant units, "45s", "1m 5s", "2h 3m"; and a run's total, " (1m 5s)" from a minute on
# (output.total), else nothing.
duration() {
  du_left=$1
  du_out=""
  du_n=0
  for du_unit in d:86400 h:3600 m:60 s:1; do
    du_size=${du_unit#*:}
    du_amount=$((du_left / du_size))
    du_left=$((du_left % du_size))
    if [ "$du_amount" -gt 0 ] && [ "$du_n" -lt 2 ]; then
      du_out="${du_out:+$du_out }$du_amount${du_unit%%:*}"
      du_n=$((du_n + 1))
    fi
  done
  printf '%s\n' "${du_out:-0s}"
}
elapsed() { el_now=$(date +%s) && printf '%s\n' $((el_now - START)); }
total() {
  tt_s=$(elapsed) || return 0
  if [ "$tt_s" -ge 60 ]; then printf ' (%s)\n' "$(duration "$tt_s")"; fi
}
# Ownership, on the host. Under DFR_INSTALL_ROOT (the tests, not root) it is noted in $ROOT/owners.
own() {
  if [ -z "$ROOT" ]; then
    chown "$@"
  else
    echo "chown $*" >> "$ROOT/owners"
  fi
}
BY=${SUDO_USER:-}
if [ -z "$BY" ]; then BY=$(id -un 2> /dev/null) || BY=""; fi
# One line in the activity log, in the form of every dfr command's ("→ exit N · <took> ·
# <result>", which activity.parse_line reads): its exit code ($1) and result ($2). It never fails
# the install. A missing file is created as dfr's (0640), so that root never owns the file dfr's
# commands append to: before the user dfr exists (a first install that stopped early) nothing is
# written, and install.log holds the run. Never through a link put in dfr's directory.
record() {
  [ -d "$LOGS" ] || return 0
  if [ ! -e "$ACTIVITY" ] && [ ! -L "$ACTIVITY" ]; then
    (set -C && umask 137 && : > "$ACTIVITY") 2> /dev/null || return 0
    own dfr:dfr "$ACTIVITY" 2> /dev/null || { rm -f "$ACTIVITY"; return 0; }
  fi
  [ -f "$ACTIVITY" ] && [ ! -L "$ACTIVITY" ] || return 0
  rc_now=$(date -u +%Y-%m-%dT%H:%M:%SZ 2> /dev/null) || rc_now="?"
  rc_took=$(duration "$(elapsed)") || rc_took="?"
  # \342\206\222 and \302\267: the arrow and the middle dot of the activity log's lines, in UTF-8
  printf '%s  %s  %s  \342\206\222 exit %s \302\267 %s \302\267 %s\n' "$rc_now" "${BY:-?}" "install.sh$ARGS" "$1" \
    "$rc_took" "$2" >> "$ACTIVITY" 2> /dev/null || true
}
# install.log (the screens' details, canonical 3 of 2026-12-18): this run, written from its
# first line to a file of its own in $LOGS, renamed over install.log when it ends (the one before
# becomes install.log.1). $LOGS is dfr's once the files step gave it, so nothing in it is opened
# through a name dfr could have linked: the file is created new (set -C: never an existing name
# or a link), held open on fd 4, and renamed with mv -T (GNU) or -h (BSD), which replace a link at
# install.log instead of following it. Readable by root only (umask 077): it can hold pip's text.
LOG_TMP=""
open_log() {
  install -d -m 0750 "$LOGS" 2> /dev/null || return 0
  ol_name=$(mktemp -u "$LOGS/.install.log.XXXXXXXXXX" 2> /dev/null) || return 0
  ol_mask=$(umask)
  umask 077
  set -C
  if { command exec 4> "$ol_name"; } 2> /dev/null; then LOG_TMP=$ol_name; fi
  set +C
  umask "$ol_mask"
}
renamed() { mv -fT "$1" "$2" 2> /dev/null || mv -fh "$1" "$2" 2> /dev/null; }
close_log() {
  [ -n "$LOG_TMP" ] || return 0
  exec 4> /dev/null
  if [ -e "$LOG" ] || [ -L "$LOG" ]; then renamed "$LOG" "$LOG.1" || true; fi
  renamed "$LOG_TMP" "$LOG" || true
  LOG_TMP=""
}
DETAILS="details: sudo cat $LOG"

# The live line (STYLE's progress rule, as dfr's screens draw it): while a step runs, on standard
# error and only on a terminal (not TERM=dumb), "  ◌ <what>, <elapsed>" redrawn every second by a
# ticker in the background, erased when the step ends. The step runs in the foreground, so that
# Ctrl-C reaches pip and dnf (a job in the background of a non-interactive sh ignores SIGINT: the
# ticker does). LIVE_FROM: when the line began, for one line over several steps (pip's). Its ◌
# dim and its time cyan (SGR 36, not bold), but with NO_COLOR set, as the host's live lines
# (live_line.painted, decision C of 2026-12-20; the retest guide check of 2026-12-21). sudo drops
# an exported NO_COLOR (env_reset), so it counts here only given after sudo: sudo NO_COLOR=1 sh
# ~/dfr/deploy/install.sh (deploy/dfr passes it on by name for the host's own lines).
TICKER=""
LIVE_FROM=""
LAST_TOOK=""
ticker() {     # $1: the text, $2: when it began; until killed, or until install.sh is gone
  trap 'kill "$tk_sleep" 2> /dev/null; exit 0' TERM
  tk_sleep=""
  while kill -0 "$$" 2> /dev/null; do
    tk_now=$(date +%s) || tk_now=$2
    tk_took=$(duration $((tk_now - $2)))
    # \342\227\214: the live line's mark (U+25CC), in UTF-8
    if [ -n "${NO_COLOR:-}" ]; then
      printf '\r\033[K  \342\227\214 %s, %s' "$1" "$tk_took" >&2
    else
      printf '\r\033[K  \033[2m\342\227\214\033[m %s, \033[36m%s\033[m' "$1" "$tk_took" >&2
    fi
    sleep 1 &
    tk_sleep=$!
    wait "$tk_sleep" 2> /dev/null || true
  done
}
stop_ticker() {
  [ -n "$TICKER" ] || return 0
  kill "$TICKER" 2> /dev/null || true
  wait "$TICKER" 2> /dev/null || true
  TICKER=""
  printf '\r\033[K' >&2
}
live() {     # TEXT CMD...: CMD under the live line; LAST_TOOK: how long it took
  lv_text=$1
  shift
  lv_began=$(date +%s)
  if [ -t 2 ] && [ "${TERM:-dumb}" != dumb ]; then
    ticker "$lv_text" "${LIVE_FROM:-$lv_began}" &
    TICKER=$!
  fi
  lv_code=0
  "$@" || lv_code=$?
  stop_ticker
  LAST_TOOK=$(duration $(($(date +%s) - ${LIVE_FROM:-$lv_began})))
  return "$lv_code"
}

# A stop names the step it stopped at and why, what is done and what is left, then the house
# next: line with the step's remedy (none: run it again) and the command (the 2026-12-07 output
# review, INST-3), and the details line. A refusal (exit before anything changed) says why itself.
# STEP: the step running (the rows' name for it); HINT and FIX: why it would stop, and what to do.
STEP=""
HINT=""
FIX=""
MORE=""         # the full remedy, for install.log only
OUT=""
ARGS=""
INTERRUPTED=""
DONE=""         # the steps passed, by the rows' names, | between them
step() { STEP=$1; HINT=$2; FIX=${3:-}; MORE=""; }
passed() { DONE="${DONE:+$DONE|}$1"; STEP=""; }
# The steps this run has, in order: the clients only when asked for and not there yet.
steps() {
  st_list="python3.11|the user dfr|the virtual environment|the dependencies|the replicator|the files|systemd"
  for st_client in psql mysql; do
    case "$SQL_CLIENTS" in *"$st_client"*) found "$st_client" || st_list="$st_list|$st_client" ;; esac
  done
  printf '%s\n' "$st_list"
}
to_do() {     # the steps not passed, in order
  td_left=""
  td_ifs=$IFS
  IFS='|'
  set -f
  for td_step in $(steps); do
    case "|$DONE|" in *"|$td_step|"*) ;; *) td_left="${td_left:+$td_left|}$td_step" ;; esac
  done
  set +f
  IFS=$td_ifs
  printf '%s\n' "$td_left"
}
# "  done   a, b, c", or past 76 columns its first and last and the count: "  done   python3.11
# to systemd (7 steps)"; nothing for no step.
row() {
  [ -n "$2" ] || return 0
  rw_list=""
  rw_first=""
  rw_last=""
  rw_n=0
  rw_ifs=$IFS
  IFS='|'
  set -f
  for rw_step in $2; do
    rw_n=$((rw_n + 1))
    [ -n "$rw_first" ] || rw_first=$rw_step
    rw_last=$rw_step
    rw_list="${rw_list:+$rw_list, }$rw_step"
  done
  set +f
  IFS=$rw_ifs
  rw_line=$(printf '  %-5s  %s' "$1" "$rw_list")
  if [ ${#rw_line} -gt 76 ]; then rw_line=$(printf '  %-5s  %s to %s (%s steps)' "$1" "$rw_first" "$rw_last" "$rw_n"); fi
  printf '%s\n' "$rw_line"
}
SCRIPT=$SOURCE/deploy/install.sh
# The path in the command to run it again, quoted for the shell when it holds more than safe
# characters.
case "$SCRIPT" in
  *[!A-Za-z0-9_./+:@%-]*) SCRIPT="'$(printf '%s\n' "$SCRIPT" | sed "s/'/'\\\\''/g")'" ;;
esac
again() {     # the command to run this again, at indent $1 (4)
  # shellcheck disable=SC2086  # the options: one word each
  indented "${1:-    }" sudo sh "$SCRIPT" $ARGS
}
stopped() {
  code=$?
  sp_live=$TICKER
  stop_ticker
  # Ctrl-C during a step with no live line (the files, systemd, useradd, the checks before the
  # first step): the cursor is after the terminal's "^C" echo, so line 1 starts on a line of its
  # own (conventions 8, the newline first at Ctrl-C). stop_ticker erased a live line, ^C with it.
  if [ "$code" != 0 ] && [ -n "$INTERRUPTED" ] && [ -z "$sp_live" ] && [ -t 2 ]; then printf '\n' >&2; fi
  if [ -n "$OUT" ]; then rm -f "$OUT"; fi
  sp_first=""
  if [ "$code" != 0 ] && [ -n "$INTERRUPTED" ]; then
    if [ -z "$STEP" ] && [ -z "$DONE" ]; then
      err "$(printf 'stopped (Ctrl-C): nothing changed\n\nnext: [host] to go ahead after all, run it again:\n'
             again | copy_block)"
    else
      sp_first="stopped (Ctrl-C)${STEP:+ at $STEP}"
      sp_next="next: [host] to go on from there, run it again:"
      record "$code" "$sp_first"
      # From a minute on, line 1 ends with the run's total, as a failed step's does; the record
      # keeps the words alone (its own field holds the time). Line 1 never wraps.
      sp_total=$(total)
      if [ $(( ${#sp_first} + ${#sp_total} )) -le 76 ]; then sp_first=$sp_first$sp_total; fi
    fi
  elif [ "$code" != 0 ] && [ -n "$STEP" ]; then
    sp_first="stopped at $STEP: $HINT"
    sp_total=$(total)
    # Line 1 never wraps: a total that does not fit is left out.
    if [ $(( ${#sp_first} + ${#sp_total} )) -le 76 ]; then sp_first=$sp_first$sp_total; fi
    sp_next="next: [host] ${FIX:+$FIX, then }run it again:"
    record "$code" "stopped at $STEP"
  fi
  if [ -n "$sp_first" ]; then
    err "$(printf '%s\n' "$sp_first"; row "done" "$DONE"; row "to do" "$(to_do)"; echo; printf '%s\n' "$sp_next"
           again | copy_block)"
    if [ -n "$MORE" ]; then note "$MORE"; fi
    if [ -n "$LOG_TMP" ]; then printf '\n%s\n' "$DETAILS" >&2; fi
  fi
  close_log
}
trap stopped EXIT
trap 'INTERRUPTED=yes; exit 130' INT
trap 'HINT="it was terminated"; FIX=""; exit 143' TERM HUP
# refused: why ($1), then next: [host] the fix ($2), over a block of the lines after them: AGAIN
# (the command to run this again), STOP_AGAIN (dfr stop && that command, one line to paste: dfr
# stop asks nothing), HELP (its --help), or a line as it is. Exit 1: nothing changed.
refuse() {
  STEP=""
  rf_why=$1
  rf_fix=$2
  shift 2
  rf_block=""
  for line in "$@"; do
    case "$line" in
      AGAIN) rf_block="$rf_block$(again)
" ;;
      STOP_AGAIN) rf_block="$rf_block    dfr stop && \\
$(again "      ")
" ;;
      HELP) rf_block="$rf_block$(command_lines sh "$SCRIPT" --help)
" ;;
      *) rf_block="$rf_block$(command_lines "$line")
" ;;
    esac
  done
  err "$(printf 'refused: %s\n\nnext: [host] %s:\n' "$rf_why" "$rf_fix"; printf '%s' "$rf_block" | copy_block)"
  exit 1
}
# A step's command whose own output goes to install.log, and only when it fails (pip's notes,
# dnf's progress): its last 200 lines, a URL's user and password masked.
quietly() {
  qt_code=0
  "$@" > "$OUT" 2>&1 || qt_code=$?
  if [ "$qt_code" != 0 ]; then
    note "${1##*/} ended with exit $qt_code; the last of its output:"
    tail -n 200 "$OUT" | sed 's#://[^/@ ]*:[^/@ ]*@#://***@#g' >&4 2> /dev/null || true
  fi
  return "$qt_code"
}
has() { command -v "$1" > /dev/null 2>&1; }
found() { has "$1" || { [ "$1" = mysql ] && has mariadb; }; }     # dfr shell also runs mariadb for mysql
# An item for install.log, at indent 2 and its text's column after a wrap (4).
aside() { hung "    " "$GLUE$GLUE$1" >&4 2> /dev/null || true; }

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
    *) refuse "unknown option $arg" "see the options it takes" HELP ;;
  esac
  ARGS="$ARGS $arg"
done
case "$ARGS" in
  *--no-sql-clients*--with-mysql-client*|*--with-mysql-client*--no-sql-clients*)
    refuse "--with-mysql-client and --no-sql-clients exclude each other" "see the options it takes" HELP ;;
esac

if [ -z "$ROOT" ] && [ "$(id -u)" != 0 ]; then
  refuse "it needs root" "run it with sudo" AGAIN
fi
open_log
note "$(date -u '+%Y-%m-%d %H:%M:%S UTC' 2> /dev/null || echo '?')  install.sh$ARGS  (by ${BY:-?})"
cd "$SOURCE"
for f in requirements.lock.txt deploy/dfr deploy/$UNIT docs/runbook.md; do
  if [ ! -f "$f" ]; then
    note "$SOURCE/$f is missing: install.sh runs from a complete checkout of the repository"
    refuse "the checkout has no $f" "restore it in the checkout, then run it again" AGAIN
  fi
done
WHEEL=""
set -- dist/dsql_fallback_replicator-*.whl
if [ -f "$1" ]; then
  if [ "$#" != 1 ]; then
    note "the wheels in $SOURCE/dist: $*"
    refuse "dist/ has more than one wheel" "keep one wheel in dist/, then run it again" AGAIN
  fi
  WHEEL=$1
elif [ ! -f pyproject.toml ] || [ ! -f requirements.build.txt ]; then
  note "$SOURCE has neither the source (pyproject.toml, requirements.build.txt) nor a wheel in dist/"
  refuse "there is no source and no wheel to install" "restore the checkout, then run it again" AGAIN
fi
if [ -n "$WHEEL" ]; then
  note "source: the bundle $SOURCE, $WHEEL"
else
  AT=$(in_git rev-parse --short=7 HEAD 2> /dev/null) || AT=""
  note "source: the checkout $SOURCE${AT:+ at $AT}"
fi
# Replacing the files under a running replicator could mix two versions in one process. Only
# inactive or failed is stopped: activating (a start, or a restart after a crash) is refused like
# active.
SERVICE=$(systemctl show --property=ActiveState --value "$UNIT" 2> /dev/null || true)
case "$SERVICE" in
  inactive|failed) ;;
  "") note "systemctl show $UNIT answered nothing: install.sh needs systemd"
      refuse "systemctl cannot tell whether $UNIT runs" "run it again on a host with systemd" AGAIN ;;
  deactivating) note "refused: the service is stopping (systemctl: $SERVICE)"
                refuse "the service is stopping" "once it has stopped, run the install again" AGAIN ;;
  *) note "refused: the service is running (systemctl: $SERVICE)"
     refuse "the service is running" "stop it, then run the install again" STOP_AGAIN ;;
esac
# A resync in the background (a transient unit of its own) runs the installed files too: refused
# the same way. No stop is offered: a resync stopped part way leaves its tables half-reloaded
# (status BROKEN, resync_unfinished) until the same resync runs again; dfr status follows it.
RESYNC_UNIT=$NAME-resync
RESYNC=$(systemctl show --property=ActiveState --value "$RESYNC_UNIT" 2> /dev/null || true)
case "$RESYNC" in
  inactive|failed) ;;
  "") note "systemctl show $RESYNC_UNIT answered nothing: install.sh needs systemd"
      refuse "systemctl cannot tell whether $RESYNC_UNIT runs" "run it again on a host with systemd" AGAIN ;;
  *) note "a resync is $RESYNC ($RESYNC_UNIT): a resync stopped part way leaves its tables half-reloaded until it runs again"
     refuse "a resync is running" "once the resync has ended, run the install again" AGAIN ;;
esac
OUT=$(mktemp "${TMPDIR:-/tmp}/dfr-install.XXXXXX")
# A bundle's checksums, when they came with it: a copy cut short or changed on the way stops here.
if [ -n "$WHEEL" ] && [ -f SHA256SUMS ]; then
  step "the bundle's checksums" "a file differs from SHA256SUMS" "copy the bundle over once more"
  quietly sha256sum --check --quiet SHA256SUMS
  STEP=""
fi

# A build's id (12 digits, +dirty) and version, from its text: nothing when it has none.
id_of() {
  printf '%s\n' "$1" | sed -n -e 's/.*(build \([0-9a-f]\{7,40\}\(+dirty\)\{0,1\}\)[,)].*/\1/p' \
    -e 's/.*(commit \([0-9a-f]\{7,40\}\(+dirty\)\{0,1\}\)[,)].*/\1/p'
}
version_of() { printf '%s\n' "$1" | sed -n "s/^$NAME \([^ ]*\).*/\1/p"; }
# The build installed now, read through "$@" (nothing, or as_dfr): BT, its text as dfr --version
# prints it (a build from before the version module: its --version, "(commit not recorded)"); BI,
# its whole id, else the one its text names; BB, the day it was built. BT empty: no build there.
read_build() {
  BT=$(cd / && "$@" "$VENV/bin/python" -I -c "$READ_BUILD" 2> /dev/null) || BT=""
  BI=""
  BB=""
  if rb_id=$(cd / && "$@" "$VENV/bin/python" -I -c "$READ_ID" 2> /dev/null); then
    case "$rb_id" in */*) ;; *) rb_id="$rb_id/" ;; esac
    BI=${rb_id%%/*}
    BB=${rb_id#*/}
  fi
  if [ -z "$BT" ]; then
    BT=$(cd / && "$@" "$VENV/bin/dsql-fallback-replicator" --version 2> /dev/null) || BT=""
    case "$BT" in
      ""|*"(build "*|*"(commit "*) ;;
      *) BT="$BT (commit not recorded)" ;;
    esac
  fi
  if [ -z "$BI" ]; then BI=$(id_of "$BT"); fi
  # Only an id and a day as the build writes them: anything else is no record.
  printf '%s\n' "$BI" | grep -qx '[0-9a-f]\{7,40\}\(+dirty\)\{0,1\}' || BI=""
  printf '%s\n' "$BB" | grep -qx '[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}' || BB=""
}
# The build there before, for install.log: nothing for a first install.
OLD=""
OLD_ID=""
if [ -x "$VENV/bin/python" ] && [ -x "$VENV/bin/dsql-fallback-replicator" ]; then
  read_build
  OLD=$BT
  OLD_ID=$BI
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
# build that cannot start. The way past it is typed, never a line to copy: the runbook's
# Upgrading the replicator says it. Nothing on the target changes either way.
if [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ] && [ "$NEW_SCHEMA" -lt "$OLD_SCHEMA" ] && [ -z "$OLDER_SCHEMA" ]; then
  record 1 "refused: older schema $NEW_SCHEMA < $OLD_SCHEMA"
  say "this build uses _dfr_meta schema $NEW_SCHEMA, older than the installed build's $OLD_SCHEMA: on a\
 target that build started, this one's dfr start refuses; nothing was installed: install a build with\
 schema $OLD_SCHEMA or later, or $(glued "add --allow-older-schema") only if the installed build never\
 started on this target" >&4 2> /dev/null || true
  refuse "this build's _dfr_meta schema $NEW_SCHEMA is older than the installed $OLD_SCHEMA" "read what to do" \
    "dfr help Upgrading the replicator"
fi

if has "$PYTHON"; then
  passed python3.11
  note "python3.11: there already"
else
  step "python3.11" "dnf could not install it" "let dnf reach the Amazon Linux repositories"
  live "installing python3.11" quietly dnf install -y -q python3.11
  note "installing python3.11 (dnf): $LAST_TOOK"
  passed python3.11
fi
step "the user dfr" "useradd could not create it"
if id dfr > /dev/null 2>&1; then
  note "the user dfr: there already"
else
  quietly useradd --system --shell /sbin/nologin --home /var/lib/dsql-fallback-replicator dfr
  note "the user dfr: created"
fi
# dfr's home and the unit's StateDirectory= (0755, owned by dfr), for the commands run through
# dfr before the first start; systemd creates it only then.
step "the user dfr" "it could not create its home, $STATE"
if [ ! -d "$STATE" ]; then
  install -d -m 0755 "$STATE"
  own dfr:dfr "$STATE"
  note "its home: created ($STATE)"
fi
passed "the user dfr"
step "the virtual environment" "python could not create it"
if [ -x "$VENV/bin/pip" ]; then
  note "the virtual environment: there already"
else
  quietly "$PYTHON" -m venv "$VENV"
  note "the virtual environment: created"
fi
passed "the virtual environment"
pip_install() { quietly "$VENV/bin/pip" install --quiet --disable-pip-version-check "$@"; }
pip_from_source() { (export PYTHONDONTWRITEBYTECODE=1 && pip_install --no-deps --no-build-isolation --force-reinstall .); }
# A pip that failed for the network: its words in pip's output (urllib3's, requests').
NETWORK='Max retries exceeded|NewConnectionError|ConnectTimeoutError|Could not fetch URL|Temporary failure in name resolution|Network is unreachable|Read timed out'
pip_failed() {
  pf_code=$1
  note "installing the replicator and its dependencies (pip): stopped after $LAST_TOOK"
  if grep -q -i -E "$NETWORK" "$OUT" 2> /dev/null; then
    HINT="pip could not reach PyPI"
    FIX="give the host access to PyPI"
    # shellcheck disable=SC2086  # the options: one word each
    MORE=$(echo "or give it a mirror of PyPI, then run it again:"; indented "    " sudo "PIP_INDEX_URL=<mirror>" sh \
      "$SCRIPT" $ARGS)
  fi
  exit "$pf_code"
}
# pip's steps are the longest and print nothing of their own: one live line over them (the
# 2026-12-07 output review, INST-1).
LIVE_FROM=$(date +%s)
PIP="installing the replicator and its dependencies"
step "the dependencies" "pip could not install them" "fix what pip reported"
live "$PIP" pip_install --require-hashes -r requirements.lock.txt || pip_failed $?
passed "the dependencies"
if [ -n "$WHEEL" ]; then
  step "the replicator" "pip could not install the wheel" "fix what pip reported"
  live "$PIP" pip_install --no-deps --force-reinstall "$WHEEL" || pip_failed $?
else
  # From the source: the build backend pinned like the dependencies, not fetched by pip unchecked.
  # Its hook records the checkout's commit (hatch_build.py). hatchling imports the hook from the
  # checkout: without bytecode, so that no root-owned __pycache__ is left in the operator's clone.
  step "the replicator" "pip could not build it from the checkout" "fix what pip reported"
  live "$PIP" pip_install --require-hashes -r requirements.build.txt || pip_failed $?
  live "$PIP" pip_from_source || pip_failed $?
fi
LIVE_FROM=""
note "installing the replicator and its dependencies (pip): $LAST_TOOK"
# An install made before under a stricter umask: readable by dfr again.
chmod -R u+rwX,go+rX "$VENV"
passed "the replicator"

step "the files" "a file or a directory could not be installed"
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
# and said under the screen's first line. An edit belongs in a drop-in, which an upgrade never
# touches (sudo systemctl edit). A deviation from the plan, written down: with no record a unit
# whose settings differ is kept too, not replaced with a note only: no setting that may be an edit
# is lost; an edit of comments only is replaced (re-test Q-13).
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
note "the files: installed (the runbook, the guides, the dfr wrapper, the unit)"
passed "the files"
step "systemd" "systemctl daemon-reload failed"
quietly systemctl daemon-reload
passed systemd
# As dfr on the host, as the service and the wrapper run it: files dfr cannot read stop here.
as_dfr() {
  if [ -z "$ROOT" ]; then
    (cd / && runuser -u dfr -- "$@")
  else
    (cd / && "$@")
  fi
}
step "the version check" "the replicator does not run as dfr" "fix the modes of the installed files"
if ! VERSION=$(as_dfr "$VENV/bin/dsql-fallback-replicator" --version 2> "$OUT"); then
  note "$VENV/bin/dsql-fallback-replicator --version, as dfr, said:"
  tail -n 200 "$OUT" >&4 2> /dev/null || true
  exit 1
fi
read_build as_dfr
NEW=$BT
NEW_ID=$BI
NEW_BUILT=$BB
if [ -z "$NEW" ]; then NEW="$VERSION (commit not recorded)"; fi
STEP=""

# The SQL clients: optional. A client dnf cannot install is a warning in install.log, with the
# command to run later: dfr shell names it when it needs it (the 2026-12-18 conventions, 7).
dnf_try() { dnf install -y -q "$1" 2> "$OUT" > /dev/null; }
client() {    # the command, the live line's words, then the packages that provide it, the preferred first
  name=$1
  words=$2
  shift 2
  if found "$name"; then note "$name: there already"; return 0; fi
  if ! has dnf; then
    say "warning: $name is not installed and this host has no dnf; dfr shell needs it" >&4 2> /dev/null || true
    return 0
  fi
  hint=""
  tried=""
  dnf_said=""     # dnf's lines, kept only when no package installs
  LIVE_FROM=$(date +%s)
  for package in "$@"; do
    if live "$words" dnf_try "$package"; then
      LIVE_FROM=""
      note "installing $name (dnf): $package, $LAST_TOOK"
      if found "$name"; then return 0; fi
      say "warning: dnf installed $package, but this host still has no $name command; dfr shell needs it" >&4 \
        2> /dev/null || true
      return 0
    fi
    said=$(cat "$OUT" 2> /dev/null) || said=""
    [ -z "$said" ] || dnf_said="$dnf_said
$(printf '%s\n' "$said" | sed "s/^/  dnf ($package): /")"
    hint="${hint:+$hint || }sudo dnf install -y $package"
    tried="${tried:+$tried or }$package"
  done
  LIVE_FROM=""
  note "installing $name (dnf): $LAST_TOOK"
  # Every package in turn, the newest first: the one this release has installs. One warning per
  # client, its command, then dnf's own lines (the 2026-12-07 output review, INST-2).
  {
    say "warning: $name is not installed (dfr shell needs it): dnf could not install $tried; to install" \
      "it later, on this host:"
    # shellcheck disable=SC2086  # one word each
    command_lines $hint
    [ -z "$dnf_said" ] || printf '%s\n' "${dnf_said#?}"
  } >&4 2> /dev/null || true
}
# shellcheck disable=SC2086  # the packages: one word each
case "$SQL_CLIENTS" in
  *psql*)
    STEP=psql
    client psql "installing psql" $PSQL_PACKAGES
    if found psql; then passed psql; fi ;;
esac
case "$SQL_CLIENTS" in
  *mysql*)
    STEP=mysql
    client mysql "installing the MySQL client (MariaDB)" "$MYSQL_PACKAGE"
    if found mysql; then passed mysql; fi ;;
esac
STEP=""

# What it did, for install.log, with both builds as they read; the same in the activity log as
# the version and the commit alone, as the screen names them: "installed 0.1.0 (7f3e2a1)".
# A build's text with its name and version glued, and its "(build ...)" or "(commit ...)", so that
# a wrap never splits either.
glued_build() {
  gb_head=${1%%" ("*}
  if [ "$gb_head" = "$1" ]; then glued "$1"; return 0; fi
  printf '%s %s\n' "$(glued "$gb_head")" "$(glued "${1#"$gb_head "}")"
}
verdict() { hung "  " "$1" >&4 2> /dev/null || true; }
# The commit as the screen names it: its first 7 digits, and +dirty (STYLE's version detail).
commit_words() {
  case "$1" in
    "") echo "commit not recorded" ;;
    *+dirty) printf 'commit %.7s+dirty\n' "$1" ;;
    *) printf 'commit %.7s\n' "$1" ;;
  esac
}
short_id() {
  case "$1" in
    "") echo "commit not recorded" ;;
    *+dirty) printf '%.7s+dirty\n' "$1" ;;
    *) printf '%.7s\n' "$1" ;;
  esac
}
OLD_VERSION=$(version_of "$OLD")
NEW_VERSION=$(version_of "$NEW")
if [ -z "$NEW_VERSION" ]; then NEW_VERSION=$(version_of "$VERSION"); fi
# Which way the build changed (the benchmark review of 2026-12-09, rank 14): upgraded when the old
# commit is an ancestor of the new one, downgraded the other way round, from this checkout's git
# when it knows both; else by the versions (sort -V), plain release numbers only: sort -V does not
# order a pre-release, dev, post or local part as PEP 440 does (0.2.0rc1 before 0.2.0). Commits
# neither of which follows the other, one commit built twice (one of them dirty), equal or
# unreadable versions, and a version with anything but digits and dots: changed to another build.
direction() {
  dr_old=${OLD_ID%+dirty}
  dr_new=${NEW_ID%+dirty}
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
  dr_old=$OLD_VERSION
  dr_new=$NEW_VERSION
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
BUILT=${NEW_BUILT:+, built $NEW_BUILT}
SAME=""
# Two schemas read and different: two builds, whatever their texts say (a tarball's, an export's
# or a bundle's build is unknown on both sides: batch C's review, C-UX-2).
SCHEMAS_DIFFER=""
if [ -n "$OLD" ] && [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ] && [ "$OLD_SCHEMA" != "$NEW_SCHEMA" ]; then
  SCHEMAS_DIFFER=yes
fi
if [ -z "$OLD" ]; then
  verdict "installed: $(glued_build "$NEW")$BUILT"
elif [ "$OLD_VERSION ${OLD_ID:-unknown}" = "$NEW_VERSION ${NEW_ID:-unknown}" ] && [ -z "$SCHEMAS_DIFFER" ]; then
  # The same version and id: the same build, whatever day each was built on and however its text
  # names it (the 12 digits before this version, the 7 since). With no commit or a dirty one, the
  # same version and schema cannot tell two builds apart, so the verdict claims no more than
  # reinstalled: (re-test Q-14; batch C's C-UX-2 still holds: never "the same build").
  case "$NEW_ID" in
    ""|*+dirty) verdict "reinstalled: $(glued_build "$NEW")$BUILT" ;;
    *) verdict "reinstalled, the same build: $(glued_build "$NEW")$BUILT"; SAME=yes ;;
  esac
else
  CHANGED=$(direction)
  verdict "$CHANGED: $(glued_build "$OLD")"
  # \342\206\222: the arrow, in UTF-8
  note "$(printf '  \342\206\222 %s%s' "${NEW#"$NAME "}" "$BUILT")"
fi
record 0 "installed $NEW_VERSION ($(short_id "$NEW_ID"))"
# The unit kept before this version's replaced it (above): where, and where an edit belongs. The
# screen keeps one row: what the user does before dfr start may change.
ROWS=""
case "$KEPT" in
  edited) aside "! the unit was edited since the last install: that one is kept as $UNIT_FILE.dfr-old;\
 put the edit in a drop-in, which upgrades keep $(glued "(sudo systemctl edit $NAME)")" ;;
  unknown) aside "! the unit was not this version's, and no record says whether it was edited: it is kept\
 as $UNIT_FILE.dfr-old; put any edit in a drop-in $(glued "(sudo systemctl edit $NAME)")" ;;
esac
if [ -n "$KEPT" ]; then ROWS="  ! the unit you had is kept as $UNIT.dfr-old"; fi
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
# upgrade, for install.log: its init (which dfr start runs when it is needed) migrates one at the
# schema before, one way, when this build's schema is newer. dfr start says so and asks before it
# migrates (the 2026-12-18 conventions, 7: a warning goes where the decision is made). Said as
# the build's fact, not the target's, which this script cannot read. None for a first install,
# nor for the same build when a schema cannot be read (it changes nothing).
if [ -n "$OLD" ]; then
  if [ -n "$OLD_SCHEMA" ] && [ -n "$NEW_SCHEMA" ]; then
    if [ "$NEW_SCHEMA" -gt "$OLD_SCHEMA" ]; then
      aside "! this build's init, $(glued "which dfr start runs,") migrates _dfr_meta from schema $OLD_SCHEMA to\
 $NEW_SCHEMA, one way: the build before cannot read it after"
    elif [ "$NEW_SCHEMA" -eq "$OLD_SCHEMA" ]; then
      note "_dfr_meta: schema $NEW_SCHEMA, as before"
    else
      aside "! this build uses _dfr_meta schema $NEW_SCHEMA, older than the build before's $OLD_SCHEMA, so\
 $(glued "its dfr start") refuses a target that build migrated (--allow-older-schema)"
    fi
  elif [ -z "$SAME" ]; then
    aside "_dfr_meta: cannot tell whether this build changes it; $(glued "dfr start") says so before it asks"
  fi
fi
# The screen: what was installed, the row above, and the next step from the state, one command:
# no configuration yet (dfr configure installs it itself); a service that was started before (dfr
# start enables it), stopped for this upgrade (dfr start asks first when this build's init
# migrates _dfr_meta); else a re-run during the preparation, or a service no longer enabled at
# boot (after a rollback): dfr reads the host's state and names the step. One blank line before
# it (F7 of the review of 2026-12-08).
FIRST="done: installed $NEW_VERSION, $(commit_words "$NEW_ID")"
TOOK=$(total)
if [ $(( ${#FIRST} + ${#TOOK} )) -le 76 ]; then FIRST=$FIRST$TOOK; fi
if [ ! -f "$ETC/config.yaml" ]; then
  NEXT="next: [host] write the configuration:"
  THEN="dfr configure"
elif [ "$(systemctl is-enabled "$UNIT" 2> /dev/null || true)" = enabled ]; then
  NEXT="next: [host] start replication again:"
  THEN="dfr start"
else
  NEXT="next: [host] see what is left to do:"
  THEN="dfr"
fi
out "$FIRST"
if [ -n "$ROWS" ]; then out "$ROWS"; fi
out "" "$NEXT" "$(command_lines "$THEN")"
