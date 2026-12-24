# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Resolve target database credentials. Values never reach logs (requirement 15-3).

A secret that cannot be read is said in the compact form, built here once for every command
(the 2026-12-07 output review, STYLE rule 6; findings F2, S2, E1, E5): what, then AWS's denial
in its parts (``role dfr-example-host lacks secretsmanager:GetSecretValue on secret
dsql-migrator/app-original-AbCdEf: no policy of the role allows it``), and a note chosen by the
code. AccessDenied is the clone's script's to grant when ``target.clone_of`` says it made the
target (its target policy holds the secret, ``setup_cmd.target_policy``): ``./dfr-run clone`` again
(it is safe to run again). AWS applies what the script wrote over minutes, the same read allowed and
denied by turns (the test of 2026-12-24), so such a denial is read again a few times first
(``DENIED_TRIES``), and one that stands within ``APPLYING`` of the script's record says to wait, not to
run the script again (``_still_applying``). Without a script the role's policy needs the action,
which no dfr script writes; an explicit deny or a boundary is the AWS administrator's. A KMS
refusal, a secret that is not there, refused credentials and an outage have their own words.
AWS's whole answer is the error's ``detail`` (``--verbose``, the JSON document's ``error.detail``);
the code is ``target_secret`` (``secret_unreachable`` for an outage, still ``TargetUnavailable``),
so that run's start check keeps this note instead of the login's (E14). The resolver knows the
configuration through the last load (``config.layers.last_loaded``) when the credentials are its
own: ``target.clone_of``, the setting (``target.credentials`` or ``target.admin_credentials``)
and a rehearsal's script name."""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import boto3
from botocore.exceptions import CredentialRetrievalError, NoCredentialsError

from .. import calltrace, envfile
from ..config.model import CredentialsConfig
from ..envfile import ENV_FILE_ENV, SERVICE
from ..errors import RUN_RETRIES, ConfigError, ReplicatorError, TargetUnavailable
from ..redact import remember
from ..runnable import HOST_CONFIG, Command, config_show, file_command, run_commands, set_password_command, start_commands
from ..source.aws import (DENIED_CODES, SERVER_ACTION, answer, credentials_refused, CREDENTIALS_REFUSED, denial,
                          first_sentence, server_error, short_name, throttled_aws_error, transient_aws_error)

SECRET_CODE = "target_secret"               # ReplicatorError.code: the target's secret could not be read
SECRET_UNREACHABLE = "secret_unreachable"   # the same for an outage (TargetUnavailable)

# A denial that a dfr script's policy lifts, which AWS may still be applying: this many reads in all,
# this many seconds apart, before it stands. BRIEF_TRIES: for a caller that waits a few seconds in all
# (dfr alone's timed read of the target, next_cmd.TIMEOUT).
DENIED_TRIES, BRIEF_TRIES, DENIED_PAUSE = 5, 3, 1.0
# How long after the clone's (or the access) script wrote its drop-in a denial is put down to AWS still
# applying its policy. The script waits after that write (setup_cmd._permission_lines: ten minutes, and
# Session Manager's own time), then its row says some minutes more: this covers both.
APPLYING = timedelta(minutes=30)

_HOST_REGION = re.compile(r"\.(?P<region>[a-z]{2}(?:-[a-z]+){1,3}-\d)\.rds\.amazonaws\.com$")

# What did not answer when the target's credentials could not be read for now (TargetUnavailable's
# origin): Secrets Manager, or the host's own AWS credentials (the instance metadata service), which
# the secret's read and the IAM token both need. status names it, not the target (the 2026-12-07
# output review, finding S8).
SECRETS_MANAGER = "secretsmanager"
HOST_CREDENTIALS = "host_credentials"
# The subject each screen gives for it: status's first line, and the start path's "cannot tell"
# verdict (check, run --check, init and so start; the review of 2026-12-08, R3-1/R5-A).
ORIGIN_SUBJECT = {SECRETS_MANAGER: "Secrets Manager does not answer",
                  HOST_CREDENTIALS: "the host's AWS credentials cannot be read"}


# A variable the wrapper's file does not set: next:'s label names the file when the label fits one
# line with "next: [host] " (the 2026-12-18 skeleton), and WRAPPER_READS, the why's last line, says
# how the file is written and read (--verbose and the record).
WRAPPER_READS = ("dfr config set-password asks for it twice and does not show it; commands through the dfr "
                 "wrapper read the file each time, the service when it starts")
_NEXT_HOST = "next: [host] "


def put_it_in(path: str, width: int = 76) -> str:
    """``put it in /etc/dsql-fallback-replicator/env``: next:'s label for the file the wrapper
    names, or ``put it in the file DFR_ENV_FILE names`` when the path would wrap it."""
    label = f"put it in {path}"
    return label if len(f"{_NEXT_HOST}{label}:") <= width else f"put it in the file {ENV_FILE_ENV} names"


def _origin(exc: BaseException) -> str:
    """``HOST_CREDENTIALS`` when botocore found no credentials for the call (``Unable to locate
    credentials``: the instance metadata service did not give them), else ``SECRETS_MANAGER``."""
    return HOST_CREDENTIALS if isinstance(exc, (NoCredentialsError, CredentialRetrievalError)) else SECRETS_MANAGER


@dataclass(frozen=True)
class ResolvedCredentials:
    username: str
    password: str = field(repr=False)
    iam: bool = False


def region_from_host(host: str) -> Optional[str]:
    match = _HOST_REGION.search(host)
    return match["region"] if match else None


class CredentialResolver:
    def __init__(
        self,
        session_factory: Callable[..., Any] = boto3.session.Session,
        environ: Optional[Mapping[str, str]] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._session_factory = session_factory
        self._sleep = sleep
        self.denied_tries = DENIED_TRIES
        self._environ = os.environ if environ is None else environ

    def resolve(self, creds: CredentialsConfig, *, host: str, port: int, region: str) -> ResolvedCredentials:
        if creds.password_env is not None:
            assert creds.username is not None  # enforced by the model
            password = self._environ.get(creds.password_env)
            if not password:
                raise self._password_env_missing(creds.password_env, creds.username, empty=password is not None)
            remember(password)          # masked by value in everything this process prints or logs
            return ResolvedCredentials(creds.username, password)
        if creds.secret_arn is not None:
            return self._from_secret(creds.secret_arn, creds)
        assert creds.iam_auth and creds.username is not None
        token_region = region_from_host(host) or region
        try:
            client = calltrace.attach(self._session_factory(region_name=token_region).client("rds"))
            token = client.generate_db_auth_token(
                DBHostname=host, Port=port, DBUsername=creds.username, Region=token_region
            )
        except Exception as exc:  # noqa: BLE001 - botocore raises many types; the message is redacted
            # The token is signed locally with this host's credentials: it fails when there are none.
            # What did not answer is then the host's AWS credentials, not the target (S8).
            if transient_aws_error(exc):
                raise TargetUnavailable(
                    "cannot create an IAM database authentication token now", why=str(exc),
                    action="check that this host's instance role is attached and that the host reaches its "
                           f"instance metadata service, then run it again; {RUN_RETRIES}",
                    origin=HOST_CREDENTIALS) from None
            raise ReplicatorError(
                "cannot create an IAM database authentication token", why=str(exc),
                action="check this host's AWS credentials: the token is signed with them") from None
        return ResolvedCredentials(creds.username, token, iam=True)

    def forget(self) -> None:
        """Nothing kept: each resolve reads again (``CachingResolver`` keeps a secret)."""

    def _password_env_missing(self, name: str, username: str, *, empty: bool) -> ConfigError:
        """Which variable, and where this process gets it: the file the dfr wrapper names, the
        unit's EnvironmentFile=, or this shell. Never a value. ``dfr config set-password`` writes it to the
        file (asked twice, not shown) and says how run reads it then."""
        path = envfile.env_file_path(self._environ)
        why = f"the password of database user {username} comes from {name} (password_env)"
        context = envfile.started_by(self._environ)
        exists = Path(path).is_file()
        commands: tuple[Command, ...] = (set_password_command(name),)
        if context == "wrapper":
            if not empty:
                why += f"; {path} ({ENV_FILE_ENV}) " + ("does not set it" if exists else "does not exist")
            # next:'s label on one line with "next: [host] " (the 2026-12-18 skeleton); how the file
            # is written and read is the why's last line (--verbose and the record).
            why += f"\n{WRAPPER_READS}"
            note = put_it_in(path)
        elif context == "service":
            if not empty and not exists:
                why += f"; {path} does not exist"
            if not empty and exists:
                why += f"; the service gets the variables of {path} only if its unit reads that file"
                # Either the file does not set it, or the unit does not read the file: both, in order.
                note = (f"put it in {path} (asked twice, not shown), and check that the unit has "
                        f"EnvironmentFile=-{path} (an older unit does not: install this version's unit, then reload "
                        "systemd); then start replication again")
                commands = (*commands, Command(f"sudo systemctl cat {SERVICE}"),
                            Command("sudo systemctl daemon-reload"), *start_commands())
            else:
                note = (f"put it in {path} (asked twice, not shown), then start replication again: the replicator "
                        "reads the file when it starts")
                commands = (*commands, *start_commands())
        else:
            default = envfile.DEFAULT_ENV_FILE
            outside = "; outside the host, export it in this shell instead (read -rs keeps it off the command line)"
            if not empty and Path(default).is_file():
                why += f"; this command did not read {default} ({ENV_FILE_ENV} is not set)"
                note = (f"run the command through the dfr wrapper, which sets {ENV_FILE_ENV}={default}; an alias "
                        "defined before this version does not: if this shows one, remove it from the shell's startup "
                        f"file{outside}")
                commands = (Command("type dfr"),)
            else:
                note = (f"put it in {default} (asked twice, not shown), then run the command again through the dfr "
                        f"wrapper, which reads that file{outside}")
        return ConfigError(f"environment variable {name} is {'empty' if empty else 'not set'}", why=why,
                           action=note, commands=commands)

    def auth_failure_remedy(self, creds: CredentialsConfig, username: str) -> tuple[str, tuple[Command, ...]]:
        """The note and the commands when the target refused the credentials twice (each attempt
        read them)."""
        if creds.password_env is not None:
            # Reading the variable again cannot help: a process's environment is fixed when it starts.
            name, path = creds.password_env, envfile.env_file_path(self._environ)
            wrong = f"{name} does not hold the password of {username}"
            context = envfile.started_by(self._environ)
            if context == "service":
                return (f"{wrong}: put the right one in {path}, then start replication again (the replicator reads "
                        "the file only when it starts; the restart limit is cleared first, in case the failures "
                        "reached it)",
                        (set_password_command(name), *start_commands()))
            if context == "wrapper":
                return (f"{wrong}: put the right one in {path} and run the command again (each command reads the "
                        "file); config set-password says how the service reads it too",
                        (set_password_command(name),))
            return (f"{wrong}: put the right one in {envfile.DEFAULT_ENV_FILE} and run the command again through "
                    "the dfr wrapper, which reads that file; outside the host, export it in this shell instead "
                    "(read -rs keeps it off the command line)",
                    (set_password_command(name),))
        # The what says the login was refused (connect.py); the note, what to fix (E7).
        if creds.secret_arn is not None:
            return ("the secret's username and password do not match the database account (the secret was read "
                    "again just now and still failed): fix one of them", ())
        if secret_place(creds).existing:
            # target.existing (batch F, NC-32): the access script writes rds-db:connect.
            return ("check that the database user is set up for IAM database authentication and that rds-db:connect "
                    "allows it (the access script writes it; a new token was made just now and still failed)", ())
        return ("check that the database user is set up for IAM database authentication and that rds-db:connect "
                "allows it (a new token was made just now and still failed)", ())

    def _from_secret(self, arn: str, creds: Optional[CredentialsConfig] = None) -> ResolvedCredentials:
        payload = self._secret_text(arn, creds)
        try:
            data = json.loads(payload)
            resolved = ResolvedCredentials(str(data["username"]), str(data["password"]))
        except (ValueError, KeyError, TypeError):
            setting = secret_place(creds).setting
            raise ReplicatorError(
                f"the target's secret {short_name(arn)} does not hold a username and password",
                why='expected a JSON object with "username" and "password" keys (the RDS secret format)',
                action=f"check {setting}: which file sets it", commands=(config_show(setting),), code=SECRET_CODE,
            ) from None
        remember(resolved.password)
        return resolved

    def _secret_text(self, arn: str, creds: Optional[CredentialsConfig]) -> str:
        """The secret's text. A denial that a script's policy lifts (``DENIED_OURS``, AWS naming no
        policy of the role that allows it, the target made or granted by a script) is read again up
        to ``denied_tries`` times, each with a client, so a connection, of its own: AWS may still be
        applying the policy. Any other error stands at once."""
        region = arn.split(":")[3]
        for attempt in range(1, self.denied_tries + 1):
            try:
                client = calltrace.attach(self._session_factory(region_name=region).client("secretsmanager"))
                text: str = client.get_secret_value(SecretId=arn)["SecretString"]
                return text
            except Exception as exc:  # noqa: BLE001
                place = secret_place(creds)
                error = secret_error(exc, arn, place)
                scripted = place.clone or place.existing
                if attempt == self.denied_tries or not scripted or error.detail_kind != DENIED_OURS \
                        or denial(answer(exc)[1]) is None:
                    raise error from None
            self._sleep(DENIED_PAUSE)
        raise AssertionError("unreachable")


class CachingResolver(CredentialResolver):
    """A ``status --watch``'s resolver (other32 of the 2026-12-09 CLI benchmark, batch D's D23): a
    secret read once for the life of the watch, not at every refresh. Only Secrets Manager's
    answers are kept: a ``password_env`` variable is read each time (it is local), and an IAM
    token is never kept (it expires after 15 minutes). A login the target refuses drops what is
    kept (``forget``, from ``open_target``), which reads the secret again and connects once more
    in the same refresh: a rotated secret goes on working. Every connection is still a new one:
    the target's identity check needs it."""

    def __init__(self, inner: CredentialResolver) -> None:
        self._inner = inner
        self._kept: dict[str, ResolvedCredentials] = {}
        self.reads = 0                       # Secrets Manager reads, for a test

    def resolve(self, creds: CredentialsConfig, *, host: str, port: int, region: str) -> ResolvedCredentials:
        if creds.password_env is not None or creds.secret_arn is None:
            return self._inner.resolve(creds, host=host, port=port, region=region)
        found = self._kept.get(creds.secret_arn)
        if found is None:
            found = self._inner.resolve(creds, host=host, port=port, region=region)
            self.reads += 1
            self._kept[creds.secret_arn] = found
        else:
            remember(found.password)         # masked in this process's output, as a fresh read is
        return found

    def forget(self) -> None:
        self._kept.clear()
        self._inner.forget()

    def auth_failure_remedy(self, creds: CredentialsConfig, username: str) -> tuple[str, tuple[Command, ...]]:
        return self._inner.auth_failure_remedy(creds, username)

    def __getattr__(self, name: str) -> Any:
        if name == "_inner":                 # not set yet (a copy, a pickle): no recursion
            raise AttributeError(name)
        return getattr(self._inner, name)


@dataclass(frozen=True)
class SecretPlace:
    """What the resolver knows of the secret's configuration (the last load, when the credentials
    are its own): whether dfr setup clone made the target, the setting that names the secret, and
    the clone's script's configuration (None: the service's; a rehearsal's file otherwise)."""

    clone: bool = False
    setting: str = "target.credentials.secret_arn"
    script: Optional[str] = None
    # target.existing (batch F): the access script, not the clone's, gives the host's role the
    # permission (NC-31).
    existing: bool = False
    # The script wrote its drop-in less than APPLYING ago: AWS may still be applying its policy.
    applying: bool = False


def _script_wrote_lately(main: Any, clone: bool) -> bool:
    """Whether the drop-in the script writes before it waits for AWS (``50-clone.yaml``,
    ``50-access.yaml``) is from the last ``APPLYING``. The script again with no value changed leaves
    its time as it was (teardown's records are compared with it): mostly its policy was there before
    too; if not, the note names the script again, which waits for AWS itself."""
    from ..config.layers import ACCESS_DROP_IN, CLONE_DROP_IN
    from ..host_state import drop_in_at

    written = drop_in_at(main, CLONE_DROP_IN if clone else ACCESS_DROP_IN)
    return written is not None and abs(datetime.now(timezone.utc) - written) < APPLYING


def secret_place(creds: Optional[CredentialsConfig]) -> SecretPlace:
    """``SecretPlace`` of ``creds``: from this process's last load when ``creds`` is its target's
    credentials or admin credentials (the same object: a configuration built in code, or another
    one, says nothing about these), else the defaults (no clone: the note that names no script)."""
    from ..config.layers import last_loaded

    loaded = last_loaded()
    if creds is None or loaded is None:
        return SecretPlace()
    target = loaded.config.target
    if creds is target.credentials:
        setting = "target.credentials.secret_arn"
    elif creds is target.admin_credentials:
        setting = "target.admin_credentials.secret_arn"
    else:
        return SecretPlace()
    main = loaded.inputs.path if loaded.inputs is not None else loaded.path
    script = None if os.path.abspath(main) == HOST_CONFIG else str(main)
    clone, existing = bool(getattr(target, "clone_of", None)), getattr(target, "existing", None) is not None
    return SecretPlace(clone, setting, script, existing=existing,
                       applying=(clone or existing) and _script_wrote_lately(main, clone))


# The kinds of secret_error's errors (``detail_kind``, batch F): the host's own permission refused
# (the access script grants it in existing mode, host_state.access_step), a KMS key's, a secret
# not there, or another answer.
DENIED_OURS, KMS_REFUSED, NOT_FOUND, OTHER = "denied_ours", "kms", "not_found", "other"
# The access script's line (NC-31): it writes the host's target policy. One line under next:, no
# guide citation (the 2026-12-18 skeleton).
ACCESS_GRANTS = "run the access script again: it grants this permission"


# The note while AWS is still applying the script's policy: the script again would change nothing.
STILL_APPLYING = "AWS is still applying the permission: wait a few minutes, then run it again"


def _still_applying(script: Optional[str]) -> tuple[str, tuple[Command, ...]]:
    """``STILL_APPLYING`` with the command that was run (``crash.context``, which main sets): dfr
    alone, status and check as they are, the dry run for any rollback (``words`` do not say which it
    was, and rollback alone may freeze replication), start for start and what it runs (init, run; a
    rehearsal's file alone); for any other, which may have needed more words, none."""
    from .. import crash

    words = crash.context.words
    if words == "rollback":
        return STILL_APPLYING, (file_command(script, "rollback", "--dry-run"),)
    if words in ("", "status", "check"):
        again = file_command(script, *words.split()) if words or script else Command("dfr")
        return STILL_APPLYING, (again,)
    if words.split()[0] in ("start", "init", "run"):
        return STILL_APPLYING, (file_command(script, *(["start"] if script is None else [])),)
    return STILL_APPLYING, ()


def _kind(error: ReplicatorError, kind: str) -> ReplicatorError:
    error.detail_kind = kind
    return error


def secret_error(exc: BaseException, arn: str, place: SecretPlace = SecretPlace()) -> ReplicatorError:
    """``exc`` from GetSecretValue in the compact form (the module docstring). An outage (the
    network, the instance metadata service, throttling, a 5xx) is ``TargetUnavailable``: retried
    without a limit on run's apply path, like an unreachable target (D44); every other answer is a
    ``ReplicatorError`` that stops run (D45)."""
    name = short_name(arn)
    whole = str(exc) or type(exc).__name__
    code, message = answer(exc)
    # A ClientError is "<Code>: <Message>"; any other (a network failure, no credentials) has no
    # code, and its text alone is the why, never ": <text>" (the review of K1, E5).
    said = f"{code}: {message}" if code and message else (message or code or whole)
    if transient_aws_error(exc):
        # A verdict that fits on its line; AWS's boilerplate only in the detail.
        imds = ("check this host's network path to Secrets Manager (a VPC endpoint or NAT) and its instance "
                "metadata service, then run it again")
        if throttled_aws_error(exc):
            what, note = ("cannot read the target's secret: Secrets Manager is limiting the calls",
                          "wait a minute and run it again")
        elif server_error(exc):
            what, note = "cannot read the target's secret: Secrets Manager failed on its side", SERVER_ACTION
        elif isinstance(exc, (NoCredentialsError, CredentialRetrievalError)):
            # The instance metadata service, not Secrets Manager: no credentials to sign with (E5),
            # so the instance role and the metadata service, as status's HOST_NOTE says.
            what = "cannot read the target's secret: no AWS credentials on this host now"
            note = ("check that this host's instance role is attached and that the host reaches its instance "
                    "metadata service, then run it again")
        else:
            what, note = "cannot read the target's secret: Secrets Manager is out of reach", imds
        # ``origin``: what did not answer is Secrets Manager or this host's credentials, not the
        # target; status names it (the 2026-12-07 output review, S8).
        return _kind(TargetUnavailable(what, why=said, action=f"{note}; {RUN_RETRIES}", code=SECRET_UNREACHABLE,
                                       detail=whole if whole != said else None, origin=_origin(exc)), OTHER)
    found = denial(message) if code in DENIED_CODES else None
    kms = code == "DecryptionFailure" or (code in DENIED_CODES and (
        found.action.startswith("kms:") if found is not None else "KMS" in message))
    who = f"the {found.who}" if found is not None else "this host's role"
    if kms:
        why = found.summary if found is not None else f"{code}: {first_sentence(message)}" if message else code
        if place.existing:
            # The access script's target policy allows kms:Decrypt through Secrets Manager on a
            # customer managed key (NC-58); a key policy that does not let IAM grant it needs its owner.
            note, commands = ACCESS_GRANTS, run_commands("access", place.script)
            if place.applying and (found is None or found.ours):
                note, commands = _still_applying(place.script)
            return _kind(ReplicatorError(
                "this host may not read the target's secret (its KMS key refused)", why=why, code=SECRET_CODE,
                detail=whole, action=f"{note}; if it still refuses, the key's policy must let IAM policies "
                                     f"allow kms:Decrypt for {who} (its owner changes it)",
                commands=commands), KMS_REFUSED)
        return _kind(ReplicatorError(
            "this host may not read the target's secret (its KMS key refused)", why=why, code=SECRET_CODE,
            detail=whole, action=f"allow kms:Decrypt on the secret's KMS key for {who} (in "
                                 "the key's policy, or ask your AWS administrator): none of the scripts grants it"),
            KMS_REFUSED)
    if code in DENIED_CODES:
        if found is not None:
            why = f"{found.who} lacks {found.action} on secret {name}" + (f": {found.reason}" if found.reason else "")
        else:
            why = f"{code}: {first_sentence(message)}" if message else code
        # No "(access denied)": the why says what is lacking (V2-01, V2-15; source.aws does the same).
        what = "this host may not read the target's secret"
        if place.applying and (found is None or found.ours):
            note, commands = _still_applying(place.script)
            return _kind(ReplicatorError(what, why=why, code=SECRET_CODE, detail=whole, action=note,
                                         commands=commands), DENIED_OURS)
        if place.existing and (found is None or found.ours):
            return _kind(ReplicatorError(what, why=why, code=SECRET_CODE, detail=whole, action=ACCESS_GRANTS,
                                         commands=run_commands("access", place.script)), DENIED_OURS)
        if place.clone and (found is None or found.ours):
            return _kind(ReplicatorError(what, why=why, code=SECRET_CODE, detail=whole,
                                         action="run the clone's script again: it grants this permission",
                                         commands=run_commands("clone", place.script)), DENIED_OURS)
        action = found.action if found is not None else "secretsmanager:GetSecretValue"
        if found is None or found.ours:
            # Without target.clone_of no dfr script writes the host's target policy (F2's verdict).
            return _kind(ReplicatorError(what, why=why, code=SECRET_CODE, detail=whole,
                                         action=f"{who} needs {action} on it: allow it in the role's policy (the "
                                                "scripts grant it only with target.clone_of)"), DENIED_OURS)
        return _kind(ReplicatorError(what, why=why, code=SECRET_CODE, detail=whole,
                                     action=f"ask your AWS administrator to allow {action} for "
                                            f"{who} on this secret"), OTHER)
    if code == "ResourceNotFoundException":
        # The ARN last, where a long one goes on a line of its own (76 columns).
        return _kind(ReplicatorError(f"the target's secret {name} does not exist", why=f"{message or code} ({arn})",
                                     action=f"check {place.setting}: which file sets it",
                                     commands=(config_show(place.setting),), code=SECRET_CODE, detail=whole),
                     NOT_FOUND)
    refused = credentials_refused(exc)
    if refused is not None:
        return _kind(ReplicatorError(CREDENTIALS_REFUSED, why=refused[0], action=refused[1], code=SECRET_CODE,
                                     detail=whole if whole != refused[0] else None), OTHER)
    return _kind(ReplicatorError(f"cannot read the target's secret {name}", why=said, code=SECRET_CODE,
                                 detail=whole if whole != said else None,
                                 action=f"check the secret in Secrets Manager and {place.setting}: which file sets it",
                                 commands=(config_show(place.setting),)), OTHER)
