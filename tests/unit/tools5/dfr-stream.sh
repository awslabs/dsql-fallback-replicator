#!/usr/bin/env bash
# dsql-fallback-replicator 0.1.0: a new CDC stream for /etc/dsql-fallback-replicator/config.yaml
# Printed by dfr setup stream on 2026-12-12 10:29 UTC.
# Run it when the CDC stream FAILED (runbook, CDC stream FAILED): it creates a new one into the same
# Kinesis stream. DELETE_FAILED=yes deletes the FAILED ones; CDC_ROLE=<name> takes another role.
# VERBOSE=yes shows each aws call.
# Without its last line (dfr-end) the script was cut short, and runs nothing.
# The replicator host's role, dfr-host, needs no change for it.
set -euo pipefail
main() {
REGION="${REGION:-ap-northeast-2}"
DSQL_CLUSTER="${DSQL_CLUSTER:-exampleclusterid0123456789}"
# the CDC role; empty: the newest stream's, else the deployment's
CDC_ROLE="${CDC_ROLE:-}"
# yes: the FAILED streams into the Kinesis stream are deleted
DELETE_FAILED="${DELETE_FAILED:-}"
KINESIS_ARN=arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc
exec 3>&2
DFR_TTY=1; [ -t 4 ] || { [ -t 2 ] && exec 4>&2; } || DFR_TTY=; STEP_AT=$SECONDS B=
[[ ${TERM-} != dumb ]] || DFR_TTY='' DFR_COLOR=
Z=${DFR_COLOR:+$'\e['}; AT="before anything was created"
live() { [[ -z $DFR_TTY || -z $1${LIVE-} ]] ||
  { LIVE=$1; printf '\r\e[K%s' "${1:+  ${Z:+${Z}2m}◌${Z:+${Z}m} ${1:0:72}}" >&4; }; }
dur() { local o=() n=$1 u v; for u in 86400d 3600h 60m 1s; do v=${u%?}; ((n < v)) ||
  { o+=("$((n / v))${u: -1}"); n=$((n % v)); }; done; echo "${o[0]:-0s}${o[1]:+ ${o[1]}}"; }
aws() {
  [[ ${VERBOSE-} != yes ]] || printf '+ aws %s\n' "$*" >&3
  command aws "$@" 2>dfr-aws.err || { local s=$?; say "" "" "$(tr '\n' ' ' <dfr-aws.err)" >&2; return $s; }
}
wrap() { local l=$1 p=$2 m=$3 w f=; shift 3
  for w; do if [[ $f ]] && ((${#l} + ${#w} + ${#m} > 75)); then
    printf '%s%s\n' "${l/// }" "$m"; l=$p; f=; fi; l+="${f:+ }$w"; f=1; done
  printf '%s\n' "${l/// }"; }
say() { local w=() t l=; B=; live ""; read -r -a w <<<"$3"; t=$(wrap "$1" "$2" "" ${w[@]+"${w[@]}"})
  [[ -z $Z ]] || { case $t in next:*|then:*) l="${Z}1;36m${t:0:5}${Z}m" t=${t:5};;
  *) [[ $1 != *"→ " && $1 != *"then: " ]] || l=${1% } t=${t#"${1% }"} l=${l/then:/${Z}1;36mthen:${Z}m};; esac
  [[ $t != " [host]"* ]] || t=" ${Z}1;34m[host]${Z}m${t:7}"; }; echo "$l$t"; }
step() { local d=$((SECONDS - STEP_AT)) t=$2 k=2; B=; [[ $1 == · ]] || STEP_AT=$SECONDS
  [[ $1 != ✓ ]] || ((d < 10)) || t+=" ($(dur $d | tr ' ' ''))"
  t=$(say "  $1 " "    " "$t"); case $1 in ✓)k=32;;✗)k=31;;!)k=33;;esac
  echo "${t/"$1"/${Z:+$Z${k}m}$1${Z:+${Z}m}}"; }
cmd() { local l; wrap "    " "      " " \\" "$@" | while IFS= read -r l; do
  echo "${l%%[! ]*}${Z:+${Z}1m}${l#"${l%%[! ]*}"}${Z:+${Z}m}"; done; }
mark() { local t="-- to here "; [[ -z ${1-} ]] || t="-- copy from here: $1 lines "
  while ((${#t} < 74)); do t+=-; done; printf '  %s\n' "${Z:+${Z}2m}$t${Z:+${Z}m}"; }
blk() { local n=${1//[!$'\n']/}; n=$((${#n} + 1)); ((n < 2)) || mark $n; printf '%s\n' "$1"; ((n < 2)) || mark; }
guard() { local n; for n; do [[ ${!n} != "<"* ]] ||
  { NEXT="fill in $n on the run line, then run it again" KEEP=("$n='${!n}'"); exit 1; }; done; }
exists() {
  local err; err=$(aws "$@" 2>&1 >/dev/null) && return 0
  case $err in
    *"(ResourceNotFoundException)"*|*"(NoSuchEntity)"*) return 1;;
  esac
  failed "could not ask AWS about ${4:-it} (this step changed nothing):" "$err"
}
failed() { step ✗ "$1" >&2; say "    " "    " "${2//$'\n'/ }" >&2; exit 1; }
wait_until() {
  local m=$1 p=$2 what=$3 x s i=0 b=$SECONDS at=$AT t; shift 3
  while :; do
    x=$("$@"); s=${x//$'\t'/, }
    AT="while $what was$s"
    # shellcheck disable=SC2254
    case $x in
      $p) live ""; AT=$at; return 0;;
      FAILED*|DELETING*|DELETED*)
        say "" "" "$what is $s: it will not become ready" >&2; exit 1;;
    esac
    t=$(dur $((SECONDS - b)))
    ((i < m * 6)) || { say "" "" "$what is still $s after $t: nothing failed" >&2
      NEXT="run it again to go on waiting"; exit 1; }
    if ((i && i % 12 == 0)); then
      ((i > 12)) || t+="; safe to stop (Ctrl-C): running it again continues from here"
      step · "$what: $s, $t"
    fi
    ((++i))
    if [[ -z $DFR_TTY ]]; then sleep 10; else
      for _ in {1..10}; do sleep 1; live "$what: $s, $(dur $((SECONDS - b)))"; done
    fi
  done
}
end() {
  [[ $1 != 0 && -z ${VERDICT-} ]] || return 0; local t f
  ! grep -sqE 'xpiredToken|has expired|ClientTokenId|nrecognizedClient|locate cred' dfr-aws.err || NEXT="renew this shell's AWS credentials, then run it again"
  ! grep -sqE 'ignature (expired|not yet)' dfr-aws.err || NEXT="set this shell's clock right (it reads $(date -u +%H:%M)UTC), then run it again"
  [[ $1$B = 1301 ]] || echo; say "" "" "next: ${NEXT:-fix the error above, then run it again} (${4:-itcontinuesfromthere}):"
  blk "$(cmd cd \~/dfr-setup "&&" ${KEEP[@]+"${KEEP[@]}"} ./dfr-run "${AGAIN:-$3}")"
  [[ -z ${OR-} ]] || echo "$OR"
  echo; t=$(say "" "" "$2: stopped${STOPPED:+ (Ctrl-C)} $AT"); f="not ${2##* not }"
  echo "${t/"$f"/${Z:+${Z}1;31m}$f${Z:+${Z}m}}"
} >&2
trap 'LIVE=1 live ""; STOPPED=1 NEXT="run it again"; exit 130' INT
trap 'end $? "CDC stream not ready" stream' EXIT; :>dfr-aws.err
get() {   # VAR AWS-ARGS: VAR is the answer; 1 only when AWS says it is not there
  local name=$1 out err; shift
  if out=$(aws "$@" 2>/dev/null); then printf -v "$name" '%s' "$out"; return 0; fi
  err=$(<dfr-aws.err)
  printf -v "$name" '%s' ""
  case $err in
    *"(ResourceNotFoundException)"*|*"(NoSuchEntity)"*|\
    *"(ValidationError)"*"does not exist"*) return 1;;
  esac
  failed "could not ask AWS about ${WHAT:-${4:-it}} (this step changed nothing):" "$err"
}
given() { [[ -n $1 && $1 != None ]]; }

say "" "" "$(basename "$0"): a CDC stream of $DSQL_CLUSTER into Kinesis dfr-cdc ($REGION)"
echo; B=1
if [[ -n $DELETE_FAILED && $DELETE_FAILED != yes ]]; then
  say "" "" "DELETE_FAILED takes only yes (or leave it out)" >&2; exit 1
fi
if ! exists kinesis describe-stream-summary --stream-name dfr-cdc --region "$REGION"; then
  say "" "" "the Kinesis stream dfr-cdc is not there: the preparation creates it (gettingstarted,CreatetheAWSresources); this step changed nothing" >&2
  NEXT="run the preparation first, then this script again" AGAIN=prepare; exit 1
fi
#    The streams into the Kinesis stream: the FAILED ones, a live one, the newest one's role.
FAILED=""; LIVE=""; NEWEST=""; NEWEST_ROLE=""
get LISTED dsql list-streams --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" --query 'streams[].[streamIdentifier,status,creationTime]' \
  --output text || LISTED=""
while read -r S STATUS CREATED; do
  if ! given "$S" || [[ $STATUS == DELETING || $STATUS == DELETED ]]; then continue; fi
  get INTO dsql get-stream --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" --stream-identifier "$S" \
    --query '[targetDefinition.kinesis.streamArn,targetDefinition.kinesis.roleArn]' --output text || continue
  read -r ARN ROLE_ARN <<< "$INTO" || true
  if [[ $ARN != "$KINESIS_ARN" ]]; then continue; fi
  if [[ -z $NEWEST || $CREATED > "$NEWEST" ]]; then NEWEST=$CREATED; NEWEST_ROLE=$ROLE_ARN; fi
  if [[ $STATUS == FAILED ]]; then FAILED="$FAILED $S"; elif [[ -z $LIVE ]]; then LIVE=$S; fi
done <<< "$LISTED"
for S in $FAILED; do
  if [[ ${DELETE_FAILED-} == yes ]]; then
    AT="at the FAILED CDC stream $S"
    aws dsql delete-stream --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" --stream-identifier "$S" >/dev/null
    aws dsql wait stream-not-exists --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" --stream-identifier "$S"
    step ✓ "the FAILED CDC stream $S deleted"
  else
    step ! "the CDC stream $S FAILED; it stays until you delete it:"
    blk "$(cmd aws dsql delete-stream --cluster-identifier "${DSQL_CLUSTER}" --stream-identifier "${S}" --region "${REGION}")"
  fi
done
if [[ -n $FAILED && ${DELETE_FAILED-} != yes ]]; then
  say "    " "    " "or run it again with DELETE_FAILED=yes:"
  blk "$(cmd cd \~/dfr-setup '&&' DELETE_FAILED=yes ./dfr-run stream)"
fi
#    The role: CDC_ROLE, the newest stream's, the deployment's, or the legacy one.
AT="at the CDC role"
if [[ -n $CDC_ROLE ]]; then
  ROLE_ARN="arn:aws:iam::111122223333:role/$CDC_ROLE"
elif given "$NEWEST_ROLE"; then
  ROLE_ARN=$NEWEST_ROLE
elif exists iam get-role --role-name dfr-dsql-cdc-c3611d53; then
  ROLE_ARN="arn:aws:iam::111122223333:role/dfr-dsql-cdc-c3611d53"
elif exists iam get-role --role-name dfr-dsql-cdc; then
  ROLE_ARN="arn:aws:iam::111122223333:role/dfr-dsql-cdc"
else
  say "" "" "the CDC role dfr-dsql-cdc-c3611d53 is not there: the preparation creates it (gettingstarted,CreatetheAWSresources); this step changed nothing" >&2
  NEXT="run the preparation first, then this script again" AGAIN=prepare; exit 1
fi
AT="at the CDC stream"
if [[ -n $LIVE ]]; then
  STREAM_ID=$LIVE; MARK=·; HOW="there already"; USING=""
else
  STREAM_ID=""; MARK=✓; HOW=created; USING=", with the role ${ROLE_ARN##*/}"
  for TRY in {1..9}; do
    if OUT=$(aws dsql create-stream --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" \
        --target-definition '{"kinesis": {"streamArn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc", "roleArn": "'"$ROLE_ARN"'"}}' \
        --ordering UNORDERED --format JSON --query streamIdentifier --output text 2>/dev/null); then
      STREAM_ID="$OUT"; break
    fi
    ERR=$(<dfr-aws.err)
    case "$ERR" in
      *"IAM role"*) step · "DSQL cannot use the role ${ROLE_ARN##*/} yet (IAM takes up to a minute to pass it on): retrying in 20s ($TRY/9)"
                    sleep 20;;
      *) failed "the CDC stream was not created:" "$ERR";;
    esac
  done
  if [[ -z $STREAM_ID ]]; then say "" "" "create-stream kept failing on the role ${ROLE_ARN##*/}" >&2; exit 1; fi
fi
wait_until 10 ACTIVE "the CDC stream $STREAM_ID" aws dsql get-stream --cluster-identifier "$DSQL_CLUSTER" --region "$REGION" \
  --stream-identifier "$STREAM_ID" \
  --query status --output text
step "$MARK" "the CDC stream $STREAM_ID: $HOW, ACTIVE; into dfr-cdc$USING"
VERDICT=1; echo
W=next
if [[ -n $LIVE ]]; then
  say "" "" "$W: [host] only if the replicator says the CDC stream was replaced, accept $LIVE and load every table again (runbook,CDCstreamFAILED):"
else
  say "" "" "$W: [host] if replication never started, nothing else is needed; if it had started on the old stream, accept the new one and load every table again (runbook,CDCstreamFAILED):"
fi
blk "$(cmd dfr admin checkpoint reset --all --to oldest --accept-stream-replaced)"
say "" "" "then: [host] start replication:"
blk "$(cmd dfr start)"
say "" "" "then: [host] load every table from DSQL:"
blk "$(cmd dfr admin resync --all)"
echo $'\n'"CDC stream ready: $STREAM_ID"
}
main "$@"  # dfr-end
