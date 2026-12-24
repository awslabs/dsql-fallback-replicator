# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init`` checks that only look at facts already read (requirements 1-9, 2-2, 2-3, 3-9-1, 7-2-5,
9-3-2, 11-2, 11-4, 5-11; design §18.6). Pure functions, so every message is unit tested.

A remedy is a note in prose and the commands, each a ``Command`` the renderer prints on a line of its
own: an AWS CLI command for the admin shell, a statement through ``dfr shell target``, or init again
with the options it was given (``CheckOptions.rerun``). Notes are lowercase fragments without a
final period, counts are real plurals (``output.count``), and the Kinesis stream is one passed line
in the setup script's units, ``dfr (ACTIVE): kept 168h, records up to 10 MiB`` (STYLE rules 2-4;
the 2026-12-07 output review, findings X4, X15 and F17).
"""

from __future__ import annotations

import ipaddress
import math
import re
from dataclasses import dataclass
from typing import Any, Optional

from ..config.model import ReplicatorConfig
from ..mapping.conversions import fractional_digits
from ..mapping.model import MappingSet
from ..runnable import Command, aws, config_show, dfr, shell_sql
from ..source.aws import KinesisStreamInfo
from ..target.server import AccountFacts, ServerFacts
from .output import Checklist, CheckState, count

MIN_RECORD_KIB = 10240
MIN_PACKET = 32 * 1024 * 1024
MIN_PG = (15,)
MIN_MYSQL = (8, 0, 23)
TABLE_KEY_LIMIT = 128           # _dfr_meta.watermark.table_key VARCHAR(128) on MySQL
WATERMARK_ROW_BYTES = 120       # key, ts_ns, flags and index entry, roughly
_LOOPBACK = {"localhost", "127.0.0.1", "::1"}
_MYSQL_TEXT = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set"}


@dataclass(frozen=True)
class CheckOptions:
    strict: bool = False
    ignore_inactive_slots: bool = False
    allow_rds_superuser: bool = False
    # init's words after dfr, with the options it was given: a remedy that ends in "check again", or
    # that adds an option, runs it (InitOptions.rerun).
    rerun: tuple[str, ...] = ("init",)
    # --accept-target-rows (target.existing): replicated tables with rows before the first init, and
    # foreign keys into them from tables outside the replication.
    accept_target_rows: bool = False

    def again(self, *flags: str) -> Command:
        """init again with the options given, plus ``flags`` (each once)."""
        return dfr(*self.rerun, *(flag for flag in flags if flag not in self.rerun))


def region_of(arn: str) -> str:
    """The Region in an ARN (``arn:aws:kinesis:<region>:…``): the admin shell's commands name it."""
    parts = arn.split(":")
    return parts[3] if len(parts) > 3 and parts[3] else "<region>"


def record_size(kib: int) -> str:
    """``10 MiB`` (the setup script's unit), or ``2048 KiB`` when it is not whole MiB."""
    return f"{kib // 1024} MiB" if kib % 1024 == 0 else f"{kib} KiB"


def kinesis_settings(cfg: ReplicatorConfig, kinesis: KinesisStreamInfo, checks: Checklist,
                     options: CheckOptions, *, name: Optional[str] = None) -> None:
    """The stream's record size, retention, encryption and consumers. ``name``: the stream and its
    state (``dfr (ACTIVE)``), which the passed retention line starts with (F17: one line, not two)."""
    arn = kinesis.arn
    region = region_of(arn)
    size = kinesis.max_record_size_kib
    # The admin shell's commands alone: init again is the next: line's when something blocks.
    resize = (aws("kinesis", "update-max-record-size", "--stream-arn", arn, "--max-record-size-in-ki-b",
                  str(MIN_RECORD_KIB), region=region),)
    if size is None:
        checks.add("warn", "Kinesis stream", "MaxRecordSizeInKiB is not reported; DSQL needs 10240",
                   "set it to 10240 KiB", commands=resize)
    elif size < MIN_RECORD_KIB:
        checks.add("fail", "Kinesis stream", f"MaxRecordSizeInKiB is {size}; DSQL CDC records can reach 10240 KiB "
                   "and larger ones make the CDC stream IMPAIRED (KINESIS_OVERSIZE_RECORD)",
                   "raise it to 10240 KiB", commands=resize)
    hours, minimum = kinesis.retention_hours, cfg.source.min_retention_hours
    if hours < minimum:
        if name:
            checks.add("ok", "Kinesis stream", name)
        checks.add("fail" if options.strict else "warn", "Kinesis stream",
                   f"retention is {hours}h, below {minimum}h: a target or replicator outage longer than "
                   f"{hours}h loses changes",
                   f"raise it to {minimum}h",
                   commands=(aws("kinesis", "increase-stream-retention-period", "--stream-arn", arn,
                                 "--retention-period-hours", str(minimum), region=region),))
    else:
        records = f", records up to {record_size(size)}" if size is not None and size >= MIN_RECORD_KIB else ""
        checks.add("ok", "Kinesis stream", (f"{name}: " if name else "") + f"kept {hours}h{records}")
    if kinesis.encryption == "NONE":
        checks.add("fail" if options.strict else "warn", "Kinesis stream",
                   "not encrypted at rest: it holds every change of the DSQL cluster for the whole retention",
                   "turn on encryption at rest",
                   commands=(aws("kinesis", "start-stream-encryption", "--stream-arn", arn, "--encryption-type",
                                 "KMS", "--key-id", "alias/aws/kinesis", region=region),))
    if kinesis.consumers:
        consumers = count(kinesis.consumers, "enhanced fan-out consumer")
        checks.add("fail" if options.strict else "warn", "Kinesis stream",
                   f"{consumers} registered: the stream is meant for the replicator alone",
                   "remove the other consumers, or accept that they share the read quota")


def tls(cfg: ReplicatorConfig, checks: Checklist, options: Optional[CheckOptions] = None) -> None:
    """tls: require encrypts without checking the certificate: a host on the network path could pose
    as the target and receive the password."""
    options = options or CheckOptions()
    if cfg.target.tls == "require":
        checks.add("warn", "TLS", "tls: require does not verify the target's certificate: a host on the network "
                   "path could pose as the target and receive the password",
                   "verify it (verify-full, the default, uses the shipped RDS CA bundle; target.tls_ca_file names "
                   "another bundle), then check again",
                   commands=(dfr("config", "set", "target.tls=verify-full"), options.again()))
    elif cfg.target.tls == "verify-full":
        bundle = cfg.target.tls_ca_file or "the shipped Amazon RDS global bundle"
        checks.add("ok", "TLS", f"verify-full against {bundle}")


def endpoint(host: str, checks: Checklist, platform: str = "aurora") -> None:
    """The writer endpoint only (design §18.3). Reader and custom endpoints are refused; an Aurora
    instance endpoint too (after a failover it may be a reader). On RDS the instance endpoint is the
    writer: a Multi-AZ failover moves it to the new primary."""
    name = host.lower().rstrip(".")
    if name in _LOOPBACK or _is_ip(name):
        checks.add("info", "endpoint", f"{host} is not an RDS endpoint name (a test target?)")
        return
    if ".cluster-ro-" in name or ".cluster-custom-" in name:
        checks.add("fail", "endpoint", f"{host} is a reader or custom endpoint",
                   "use the cluster (writer) endpoint, <cluster>.cluster-<id>.<region>.rds.amazonaws.com; to see "
                   "which file sets target.host", commands=(config_show("target.host"),))
    elif ".cluster-" in name:
        checks.add("ok", "endpoint", "cluster writer endpoint")
    elif name.endswith(".rds.amazonaws.com") and platform == "rds":
        checks.add("ok", "endpoint", "RDS instance endpoint (follows the primary after a Multi-AZ failover)")
    elif name.endswith(".rds.amazonaws.com"):
        checks.add("fail", "endpoint", f"{host} is an instance endpoint: after a failover it may be a reader",
                   "use the cluster (writer) endpoint, <cluster>.cluster-<id>.<region>.rds.amazonaws.com (for RDS, "
                   "not Aurora, set target.platform: rds); to see which file sets target.host",
                   commands=(config_show("target.host"),))
    else:
        checks.add("warn", "endpoint", f"cannot tell from {host} whether it is the cluster writer endpoint; "
                   "every connection still checks that it reached the writer")


def _is_local(host: str) -> bool:
    name = host.lower().rstrip(".")
    return name in _LOOPBACK or _is_ip(name)


def _is_ip(name: str) -> bool:
    try:
        ipaddress.ip_address(name)
        return True
    except ValueError:
        return False


def server(cfg: ReplicatorConfig, facts: ServerFacts, checks: Checklist, options: CheckOptions) -> None:
    label = "target server"
    aurora = f" (Aurora {facts.aurora_version})" if facts.aurora_version else " (not Aurora)"
    platform = cfg.target.platform
    if facts.aurora_version and platform == "rds":
        checks.add("warn", "platform", f"the target is Aurora {facts.aurora_version} but target.platform is rds",
                   "set it to aurora, then check again",
                   commands=(dfr("config", "set", "target.platform=aurora"), options.again()))
    elif not facts.aurora_version and platform == "aurora" and not _is_local(cfg.target.host):
        checks.add("warn", "platform", "the target is not Aurora but target.platform is aurora",
                   "set it to rds (RDS for PostgreSQL / MySQL), then check again",
                   commands=(dfr("config", "set", "target.platform=rds"), options.again()))
    if facts.engine == "aurora-mysql":
        if facts.version_tuple < MIN_MYSQL:
            checks.add("fail", label, f"MySQL {facts.version}{aurora}: 8.0.23 or later is required "
                       "(Aurora MySQL 3.x, RDS for MySQL 8.0.23+)", "upgrade the target")
        else:
            checks.add("ok", label, f"MySQL {facts.version}{aurora}")
        _mysql(cfg, facts, checks)
        return
    if facts.version_tuple < MIN_PG:
        accepted = options.allow_rds_superuser
        state: CheckState = "warn" if accepted else "fail"
        checks.add(state, label, f"PostgreSQL {facts.version}{aurora}: 15 or later is required; earlier versions "
                   "cannot grant session_replication_role without rds_superuser",
                   "accepted with --accept-rds-superuser; upgrade the cluster to drop rds_superuser" if accepted
                   else "upgrade the cluster, or accept rds_superuser for the replicator's account",
                   commands=() if accepted else (options.again("--accept-rds-superuser"),))
    else:
        checks.add("ok", label, f"PostgreSQL {facts.version}{aurora}")
    if facts.inactive_slots:
        names = [name for name, _ in facts.inactive_slots]
        retained = sum(b or 0 for _, b in facts.inactive_slots)
        existing = cfg.target.existing
        if existing:
            # A database others use (NC-40): its slots are its owner's; no drop command.
            drops: tuple[Command, ...] = ()
            note = existing_slots_note(existing, len(names))
        else:
            drops = _slot_drops(names)
            note = "once the forward CDC is gone, drop " + ("it" if len(names) == 1 else "them")
        if len(drops) < len(names) and not existing:
            note += " (as the admin user: SELECT pg_drop_replication_slot('<name>'))"
        if not options.ignore_inactive_slots:
            note += "; to keep " + ("it" if len(names) == 1 else "them") + ", init takes --accept-inactive-slots"
        checks.add("warn" if options.ignore_inactive_slots else "fail", "replication slots",
                   f"{'inactive slot' if len(names) == 1 else 'inactive slots'} {', '.join(names)} "
                   f"{'retains' if len(names) == 1 else 'retain'} {retained / 2**20:,.0f} MiB of WAL; the replicator's "
                   "writes fill the storage faster until the cluster becomes read-only", note, commands=drops)


def existing_slots_note(existing: str, number: int) -> str:
    """The inactive slots' note on a database others use (target.existing; NC-40, init and health)."""
    if number == 1:
        return f"it keeps WAL on {existing}: ask its owner whether it is still used"
    return f"they keep WAL on {existing}: ask its owner whether each is still used"


def _slot_drops(names: list[str]) -> tuple[Command, ...]:
    """``dfr shell target --write -c "SELECT pg_drop_replication_slot('<name>')"`` for each slot whose
    name goes in the quotes as it is."""
    drops = []
    for name in names:
        try:
            if "'" not in name:
                drops.append(shell_sql(f"SELECT pg_drop_replication_slot('{name}')", write=True))
        except ValueError:
            continue
    return tuple(drops)


def _mysql(cfg: ReplicatorConfig, facts: ServerFacts, checks: Checklist) -> None:
    # On a database others use (target.existing) its settings are its owner's (NC-40): the notes say
    # so, with no command (no parameter group, no rds_set_configuration).
    existing = cfg.target.existing
    if facts.binlog == "STATEMENT":
        checks.add("fail", "binlog", "binlog_format is STATEMENT: it cannot log READ COMMITTED transactions, which "
                   "the replicator uses",
                   f"{existing}'s owner sets binlog_format to ROW; {NOT_ITS_SETTINGS}" if existing else
                   "set binlog_format to ROW in the cluster parameter group, or turn the binlog off")
    elif facts.binlog not in (None, "OFF"):
        if existing:
            checks.add("warn", "binlog", f"binlog is on ({facts.binlog}): every replicated change is logged and the "
                       "session cannot turn that off",
                       f"on a database others use something may read it: leave it to {existing}'s owner "
                       f"({NOT_ITS_SETTINGS})")
        else:
            checks.add("warn", "binlog", f"binlog is on ({facts.binlog}): every replicated change is logged and the "
                       "session cannot turn that off",
                       "if nothing reads it since the forward CDC stopped, turn it off in the cluster parameter "
                       "group; otherwise keep the retention short",
                       commands=(shell_sql("CALL mysql.rds_set_configuration('binlog retention hours', 24)",
                                           write=True),))
    if facts.max_allowed_packet is not None and facts.max_allowed_packet < MIN_PACKET:
        checks.add("warn", "max_allowed_packet", f"{facts.max_allowed_packet / 2**20:.0f} MiB: statements are split "
                   "into more round trips, and a single large row may not fit",
                   f"{existing}'s owner can set max_allowed_packet = 33554432 or more; {NOT_ITS_SETTINGS}"
                   if existing else "set max_allowed_packet = 33554432 or more in the cluster parameter group")


# The owner's remedies on a database others use (target.existing, NC-40).
NOT_ITS_SETTINGS = "dfr does not change its settings"
# The names an RDS master user usually has (the host cannot read MasterUsername).
MASTER_NAMES = {"aurora-mysql": "admin", "aurora-postgresql": "postgres"}


def log_bin_note(existing: str) -> str:
    """The log_bin_trust_function_creators note on a database others use (NC-38)."""
    return (f"{existing}'s owner sets log_bin_trust_function_creators = 1 (dynamic, no reboot): teardown and "
            f"rollback create the saved triggers again; {NOT_ITS_SETTINGS}")


def account(facts: AccountFacts, checks: Checklist, *, admin_user: bool = False,
            existing: Optional[str] = None, engine: str = "aurora-mysql") -> None:
    """A superuser or ``rds_superuser`` member as the replicator's account (label ``account``,
    decision 1 of the run words of 2026-12-24). ``admin_user``: it is the cluster's admin user (an
    RDS-managed secret, or the one ``dfr setup clone`` wrote), as the default setup has it.
    PostgreSQL cannot tell ``rds_superuser`` members apart, so that is a note, shown with --verbose
    (D26); any other such account needs a look. ``existing`` (target.existing): on a database others
    use, the master user as the replicator's account is a warn (NC-40)."""
    if existing and (admin_user or facts.user == MASTER_NAMES.get(engine)
                     or (engine == "aurora-postgresql" and facts.rds_superuser)):
        checks.add("warn", "account", f"the replicator logs in as {existing}'s master user: on a database others "
                   "use, a dedicated account limits what it can change", "these are the grants it needs",
                   commands=(dfr("setup", "sql"),))
        return
    if facts.superuser or facts.rds_superuser:
        role = "a superuser" if facts.superuser else "a member of rds_superuser"
        if admin_user:
            checks.add("info", "account", f"{facts.user} is the cluster's admin user ({role}), as the default "
                       "setup has it; the replicator needs only DML on the mapped tables and _dfr_meta", verbose=True)
            return
        checks.add("warn", "account", f"{facts.user} is {role}: the replicator needs only DML on the mapped tables "
                   "and _dfr_meta", "expected with the admin user (the default setup); a least-privilege account "
                   "(runbook, Database accounts) needs these grants", commands=(dfr("setup", "sql"),))


def mapping_shape(cfg: ReplicatorConfig, mappings: MappingSet, checks: Checklist,
                  lower_case_table_names: Optional[int], estimated: Optional[int]) -> None:
    replicable = [m for m in mappings.tables.values() if m.replicable]
    if cfg.target.engine == "aurora-postgresql":
        elsewhere = sorted({v for v in cfg.mapping.table_overrides.values() if v.count(".") > 1})
        if elsewhere:
            checks.add("fail", "target database", f"mapping.table_overrides point outside database "
                       f"{cfg.target.database}: {', '.join(elsewhere[:5])}",
                       "one replicator per PostgreSQL database (a transaction cannot span databases): give each "
                       "database its own CDC stream, Kinesis stream and replicator")
    too_long = sorted(m.target_key for m in replicable if len(m.target_key) > TABLE_KEY_LIMIT)
    if too_long:
        checks.add("fail", "identifiers", f"target name longer than {TABLE_KEY_LIMIT} characters as "
                   f"schema.table: {', '.join(too_long[:5])}", "rename the target table")
    if cfg.target.engine == "aurora-mysql":
        latin = sorted({f"{m.target_key}.{c.name} ({c.target.charset})" for m in replicable for c in m.columns
                        if c.target.type in _MYSQL_TEXT and c.target.charset and c.target.charset != "utf8mb4"})
        if latin:
            checks.add("warn", "character set", f"{count(len(latin), 'text column')} "
                       f"{'is' if len(latin) == 1 else 'are'} not utf8mb4; characters outside "
                       f"{'it' if len(latin) == 1 else 'them'} are rejected: " + ", ".join(latin[:5]),
                       "convert it: ALTER TABLE ... CONVERT TO CHARACTER SET utf8mb4")
        if lower_case_table_names:
            mixed = sorted(m.source_key for m in replicable if m.source_key != m.source_key.lower())
            if mixed:
                # The look names them; no command (re-test P-20): before init dfr status --tables
                # cannot list them yet.
                checks.add("warn", "identifiers", f"lower_case_table_names = {lower_case_table_names}: DSQL names "
                           f"with upper case map to lower-case MySQL names: {', '.join(mixed[:5])}")
    if estimated is not None:
        size = estimated * WATERMARK_ROW_BYTES
        # Two significant digits (an estimate); "once every row has changed" says one per row (the
        # hands-on re-test, P-12 (4): "once" twice, and 2,496 rows (292.5 KiB)).
        checks.add("info", "watermarks", f"about {count(estimated, 'row', number=_two_digits(estimated))} "
                   f"({_bytes(size)}) once every row has changed")


# Conversions whose encoder checks fractional seconds (apply/encode_pg.py, apply/encode_mysql.py).
_TEMPORAL = {"temporal", "time", "datetime"}


def fractional_seconds(cfg: ReplicatorConfig, mappings: MappingSet, dsql_tables: Any, checks: Checklist,
                       options: Optional[CheckOptions] = None) -> None:
    """One warning for the mapped columns that keep fewer fractional second digits than DSQL.

    DSQL ``now()`` fills all 6 digits, and a MySQL DATETIME declared without (n) keeps none, so with
    ``policy.fractional_seconds: fail`` nearly every change to such a column is dead-lettered and
    the replicator soon stops at the dead-letter threshold. The mapping's own warning for it is one
    of many, shown for the first tables only. Key columns are listed apart: they never round, so the
    column type is the only fix. ``dsql_tables``: the DSQL catalog's tables by "schema.table"."""
    options = options or CheckOptions()
    mysql = cfg.target.engine == "aurora-mysql"
    rounds = cfg.policy.fractional_seconds == "round" or (mysql and cfg.policy.lossy == "clamp")
    values: list[str] = []
    keys: list[str] = []
    examples: list[str] = []                    # how to declare the key columns, from their own types
    for key, mapping in sorted(mappings.tables.items()):
        table = dsql_tables.get(key)
        if not mapping.replicable or table is None:
            continue
        source = {c.name: c for c in table.columns}
        for column in mapping.columns:
            dsql = source.get(column.source_name)
            if column.conversion.kind not in _TEMPORAL or dsql is None \
                    or fractional_digits(column.target) >= fractional_digits(dsql):
                continue
            name = f"{mapping.target_key}.{column.name} ({column.target.full_type})"
            if column.is_pk:
                keys.append(name)
                example = f"{column.target.type.upper()}(6)" if mysql else f"{column.target.type} without a precision"
                if example not in examples:
                    examples.append(example)
            elif not rounds:
                values.append(name)
    if values:
        # Before this release lossy: null covered them and wrote NULL: an upgraded installation
        # that relied on it sees these changes dead-lettered now.
        null = "\npolicy.lossy: null does not cover them (earlier versions wrote NULL)" \
            if mysql and cfg.policy.lossy == "null" else ""
        checks.add("warn", "timestamps", f"{count(len(values), 'column')} {'keeps' if len(values) == 1 else 'keep'} "
                   "fewer fractional second digits than DSQL, "
                   "whose now() fills 6:\n" + _first(values) + "\na change with more digits is dead-lettered" + null,
                   "store them rounded, as the database itself would (policy.fractional_seconds: round), then "
                   "check again", commands=(dfr("config", "set", "policy.fractional_seconds=round"), options.again()))
    if keys:
        checks.add("warn", "timestamps", f"{count(len(keys), 'key column')} {'keeps' if len(keys) == 1 else 'keep'} "
                   "fewer fractional second digits than DSQL:\n"
                   + _first(keys) + "\na key with more digits is dead-lettered whatever the policy (keys never round)",
                   "declare them with 6 fractional digits, for example " + ", ".join(examples))


def _first(names: list[str], limit: int = 5) -> str:
    return ", ".join(names[:limit]) + (f" and {len(names) - limit} more" if len(names) > limit else "")


def _places(value: float) -> int:
    """The decimal places that keep two significant digits of ``value`` (> 0)."""
    return 1 - math.floor(math.log10(value))


def _two_digits(value: float) -> str:
    """``2,500`` for 2,496, ``290`` for 292.5, ``1.1`` for 1.14: two significant digits, a whole
    number without a fraction."""
    if value <= 0:
        return "0"
    places = _places(value)
    rounded = round(value, places)
    return f"{int(rounded):,}" if rounded == int(rounded) else f"{rounded:,.{max(places, 0)}f}"


def _bytes(size: int) -> str:
    """``290 KiB``: an estimate's size in two significant digits (``_two_digits``), in the first
    unit it is under 1,000 of once rounded: ``0.98 MiB``, not ``1,000 KiB`` (the review's F10)."""
    for unit, scale in (("B", 1), ("KiB", 2**10), ("MiB", 2**20)):
        if size <= 0 or round(size / scale, _places(size / scale)) < 1000:
            return f"{_two_digits(size / scale)} {unit}"
    return f"{_two_digits(size / 2**30)} GiB"


def iam_auth_hint(engine: str, creds: Any, existing: Optional[str] = None) -> str:
    """What IAM database authentication needs besides the connection settings (design §18.2).
    ``existing`` (target.existing): the database's owner enables it, and the access script writes
    the policy."""
    if creds is None or not getattr(creds, "iam_auth", False):
        return ""
    user = creds.username or "<user>"
    database_side = (f"GRANT rds_iam TO {pg_role(user)};" if engine == "aurora-postgresql" else
                     f"CREATE USER '{user}'@'%' IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS';")
    if existing:
        return (f"IAM authentication needs the database user set up for it ({database_side}), IAM authentication "
                f"enabled on {existing} by its owner, and rds-db:connect on its resource id for the host's role (the "
                "access script writes it)")
    # The policy names the target's resource id, which exists from the cut over day: the clone's
    # script writes it then (the CloudFormation template no longer has DbResourceId; re-test C-03).
    return (f"IAM authentication needs the database user set up for it ({database_side}), IAM authentication "
            "enabled on the cluster, and rds-db:connect on this target's resource id for the host's role "
            "(the clone's script writes it)")


def existing_rows(cfg: ReplicatorConfig, holding: list[str], replicated: int, checks: Checklist,
                  options: CheckOptions) -> None:
    """Replicated tables that hold rows before the first init on a database that exists now, in
    snapshot mode (NC-37): the first load replaces them. A fail, or a warn with --accept-target-rows."""
    if not holding:
        return
    existing = cfg.target.existing
    accepted = options.accept_target_rows
    checks.add("warn" if accepted else "fail", "target rows",
               f"{len(holding)} of {count(replicated, 'replicated table')} on {existing} "
               f"{'holds' if len(holding) == 1 else 'hold'} rows "
               f"({_first(holding)}): the first load replaces them with DSQL's and deletes the rows DSQL lacks",
               "accepted with --accept-target-rows" if accepted else
               f"to replace them, accept it; if {existing} held what DSQL held at the cut over, use the declared "
               "baseline instead (runbook, Using an existing database)",
               commands=() if accepted else (options.again("--accept-target-rows"),), code="existing_rows")


def existing_fk_children(cfg: ReplicatorConfig, children: list[Any], checks: Checklist,
                         options: CheckOptions) -> None:
    """Foreign keys of tables outside the replication to replicated ones (NC-60): not checked
    while replicating. A fail, or a warn with --accept-target-rows."""
    if not children:
        return
    tables = sorted({fk.child for fk in children})
    actions = sorted({fk.on_delete for fk in children})
    accepted = options.accept_target_rows
    checks.add("warn" if accepted else "fail", "foreign keys",
               f"{count(len(tables), 'table')} outside the replication {'has' if len(tables) == 1 else 'have'} "
               f"foreign keys to replicated tables ({_first(tables)}, ON DELETE {', '.join(actions)}): foreign keys "
               "are not checked while replicating, so their rows are not deleted with the rows they reference",
               "accepted with --accept-target-rows" if accepted else "if that is meant, accept it with the rows",
               commands=() if accepted else (options.again("--accept-target-rows"),), code="existing_fk_children")


def existing_triggers(cfg: ReplicatorConfig, definers: list[str], me: Optional[str], checks: Checklist) -> None:
    """The saved triggers' definers that are not the connected account (NC-38): teardown creates
    them again only as their definer."""
    user = (me or "").split("@", 1)[0]
    others = sorted({d for d in definers if d and d.split("@", 1)[0].strip("`'") != user})
    if not others or not cfg.target.existing:
        return
    others_count = sum(1 for d in definers if d in others)
    who = me or "the init account"
    one = others_count == 1
    checks.add("warn", "triggers", f"{others_count} of the saved triggers {'has' if one else 'have'} a definer "
               f"other than {who} ({_first(others)}): teardown creates {'it' if one else 'them'} again only as "
               f"that definer; if {who} may not, {'its statement is' if one else 'their statements are'} printed for "
               f"{cfg.target.existing}'s owner", code="existing_triggers")


def grant_for_session(engine: str, user: str) -> str:
    if engine == "aurora-mysql":
        return ""
    return f"GRANT SET ON PARAMETER session_replication_role TO {pg_role(user)};"


def pg_role(user: str) -> str:
    """A PostgreSQL role name in a statement: as it is when plain, quoted otherwise."""
    return user if re.fullmatch(r"[a-z_][a-z0-9_]*", user) else '"' + user.replace('"', '""') + '"'
