# dsql-fallback-replicator 시작 가이드

처음 사용하는 운영자를 위한 단계별 안내서다. 순서대로 따라간다.

> [!IMPORTANT]
> 이 프로젝트는 AWS 서비스가 아닌 오픈소스 프로젝트이며, AWS Support로 지원되지 않는다. Apache License 2.0에 따라 있는 그대로(as is) 제공된다. 운영 마이그레이션에 쓰기 전에 자기 환경에서 롤백 dry run(`dfr rollback --dry-run`)을 포함해 검토하고 테스트하며, 보안·법무 팀과 함께 조직의 보안·규제·컴플라이언스 요구사항을 충족하는지 확인한다. (This is an open-source project, not an AWS service, and it is not supported through AWS Support. It is provided as is under the Apache License 2.0. Before you use it in a production migration, review and test it in your own environment, including a rollback dry run (dfr rollback --dry-run), and work with your security and legal teams to meet your organization's security, regulatory and compliance requirements.)

- 기준 문서는 [runbook.md](runbook.md)(영어)다. 영어판: [getting-started.md](getting-started.md).
- 운영 환경에 쓰기 전에 개발 환경에서 이 가이드를 롤백(파트 E)까지 한 번 해 본다.

---

## 파트 A. 시작하기 전에 (Before you begin)

### 무엇을 하는 도구인가

애플리케이션을 Aurora에서 Aurora DSQL로 cut over한 뒤 복제기는 DSQL의 변경을 Aurora에 복제한다. DSQL에 문제가 생기면 애플리케이션이 데이터와 함께 Aurora로 돌아갈 수 있다.

```
application ──writes──▶ Aurora DSQL ──CDC stream──▶ Kinesis (dedicated)
                                                              │
                                                              ▼
            clone of the original Aurora ◀──applies── replicator (EC2)
```

복제기는 cut over 때 만든 **copy-on-write 클론**에 쓴다. cut over하기 전의 Aurora("원래 클러스터", the original)는 그대로 남아 두 번째 되돌아갈 곳이 된다. 설정의 `source.*`는 Aurora DSQL이다. 복제기는 호스트의 프로세스 하나(`run`)다. `dfr` 명령은 모두 호스트에서 실행한다. `dfr`만 실행하면 다음에 할 일을 알려 준다.

### 꼭 알아 둘 세 가지

1. **순서가 중요하다.** CDC 스트림은 cut over 며칠 전에 만든다(3단계). 스트림은 `ACTIVE`가 된 뒤에 커밋된 변경만 담기 때문이다. 마이그레이션이 DSQL로 하는 복제(정방향 CDC)를 4단계에서 `dfr start` 전에 멈춘다. DSQL CDC 스트림은 절대 멈추면 안 된다.
2. **Kinesis 보관 기간(기본 168시간)이 곧 다운타임 허용치다.** 복제기나 타깃이 그보다 오래 멈추면 그 사이의 변경을 잃는다("알아 둘 한계" 참고). 그보다 오래 멈출 수도 있으면 보관 기간을 늘린다([runbook, Downtime tolerance and Kinesis retention](runbook.md#downtime-tolerance-and-kinesis-retention)).
3. **롤백하면 복제 지연만큼의 변경을 잃을 수 있다**(RPO). 롤백 전에 애플리케이션의 DSQL 쓰기를 멈추고 지연이 줄어들기를 기다린다.

### 준비물

| 항목 | 조건 |
|---|---|
| 원래 Aurora | Aurora PostgreSQL 15 이상 또는 Aurora MySQL 3.x 이상(또는 RDS for PostgreSQL 15 이상 / MySQL 8.0.23 이상). 복제할 테이블마다 기본 키가 있어야 한다. PostgreSQL에서는 그 테이블이 모두 한 database에 있어야 한다 |
| Aurora DSQL | admin 접속. 클러스터의 CDC 스트림이 5개 미만이어야 한다. 아래의 모든 것과 같은 계정, 같은 리전에 둔다 |
| 복제기 호스트 | EC2, Amazon Linux 2023, vCPU 2개 이상(c7g.large). 인스턴스 역할이 있고 액세스 키는 두지 않는다. 타깃에 닿는 VPC의 **Session Manager 관리형 노드**여야 한다. Kinesis, Secrets Manager, CloudWatch, Systems Manager, DSQL API로 나가는 HTTPS, DSQL 엔드포인트로 가는 5432 포트, github.com과 PyPI(또는 사용하는 미러)로 가는 HTTPS가 필요하다 |
| 관리용 셸 | AWS CloudShell 또는 작업 PC. `aws dsql create-stream help`가 동작하는 AWS CLI v2, `base64 --decode`와 `gunzip`(Windows에서는 WSL이나 CloudShell), 아래의 자격 증명이 있어야 한다. 유휴 세션 때문에 끊긴 스크립트는 같은 리전에서 같은 줄을 다시 실행하면 이어 간다. 호스트에서 오래 도는 명령은 tmux 안에서 실행하거나(`sudo dnf install -y tmux`), 그 계정과 리전의 Session Manager 유휴 세션 제한 시간을 늘린다(최대 60분. 그 설정을 맡은 사람에게 묻고, 끝나면 되돌린다) |

관리용 셸의 자격 증명에는 다음 작업이 필요하다. 2단계 뒤에 호스트에서 `dfr setup admin-policy`를 실행하면 이 작업을 이 배포의 IAM 정책 하나로 출력한다. 출력만 하고 적용하지는 않는다. 3단계 전에 IAM 담당 팀이 그 정책을 붙이게 한다([runbook, The admin shell's policy](runbook.md#the-admin-shells-policy)).

| 서비스 | 작업 |
|---|---|
| Systems Manager | `ssm:SendCommand`, `ssm:GetCommandInvocation`, `ssm:DescribeInstanceInformation` |
| EC2 | `ec2:DescribeSecurityGroups`, `ec2:DescribeSecurityGroupRules`, `ec2:DescribeNetworkInterfaces`, `ec2:CreateSecurityGroup`, `ec2:CreateTags`, `ec2:AuthorizeSecurityGroupIngress`, `ec2:RevokeSecurityGroupIngress`, `ec2:DeleteSecurityGroup` |
| RDS | `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:RestoreDBClusterToPointInTime`, `rds:CreateDBInstance`, `rds:ModifyDBCluster`, `rds:AddTagsToResource`, `rds:CreateDBClusterSnapshot`, `rds:DeleteDBInstance`, `rds:DeleteDBCluster`. RDS 타깃이면 `rds:RestoreDBInstanceToPointInTime`, `rds:ModifyDBInstance`, `rds:CreateDBSnapshot` |
| RDS, MySQL만 | `rds:DescribeDBClusterParameterGroups`, `rds:DescribeDBClusterParameters`, `rds:CreateDBClusterParameterGroup`, `rds:ModifyDBClusterParameterGroup`, `rds:DeleteDBClusterParameterGroup`(RDS for MySQL이면 `DBParameterGroup`에 대한 같은 작업) |
| Secrets Manager, KMS | `secretsmanager:CreateSecret`, `secretsmanager:TagResource`, `secretsmanager:DescribeSecret`, `kms:DescribeKey`. 원래 클러스터가 고객 관리형 키를 쓰면 `kms:CreateGrant`(RDS를 거칠 때만) |
| IAM | `iam:GetRole`, `iam:CreateRole`, `iam:UpdateAssumeRolePolicy`, `iam:GetRolePolicy`, `iam:PutRolePolicy`, `iam:ListRolePolicies`, `iam:ListAttachedRolePolicies`, `iam:DeleteRolePolicy`, `iam:DeleteRole`. `dsql.amazonaws.com`(CDC 역할)과 `monitoring.rds.amazonaws.com`(Enhanced Monitoring)에 대한 `iam:PassRole` |
| Kinesis | `kinesis:DescribeStreamSummary`, `kinesis:CreateStream`, `kinesis:UpdateMaxRecordSize`, `kinesis:IncreaseStreamRetentionPeriod`, `kinesis:StartStreamEncryption`, `kinesis:DescribeStream`, `kinesis:DeleteStream` |
| Aurora DSQL | `dsql:CreateStream`, `dsql:GetStream`, `dsql:ListStreams`, `dsql:DeleteStream` |
| CloudFormation(`DescribeStacks`와 `DeleteStack`은 모든 해체에 필요하다. 나머지는 3단계의 스크립트 대신 `dfr setup cloudformation`이 출력하는 템플릿을 쓸 때만) | `cloudformation:CreateChangeSet`, `cloudformation:DescribeChangeSet`, `cloudformation:ExecuteChangeSet`, `cloudformation:DescribeStacks`, `cloudformation:DescribeStackEvents`, `cloudformation:DeleteStack` |

### 명령을 실행하는 곳 (Where each command runs)

| 표시 | 머신 | 셸 |
|---|---|---|
| **[admin shell]** | 관리용 셸: AWS CloudShell 또는 작업 PC(관리자 AWS 자격 증명) | CloudShell은 bash, Mac이면 흔히 zsh |
| **[host]** | 복제기 호스트(EC2. Session Manager 또는 SSH) | bash. Session Manager는 `sh`로 시작하므로 먼저 `bash`를 입력한다 |

화면도 같은 표시를 쓴다. 화면이 인용하는 절(예: `(getting started, Create the clone)`)을 읽으려면 호스트에서 `dfr help 'Create the clone'`을 입력한다. runbook 절 글자나 코드도 된다: `dfr help m`, `dfr help no_clone`.

**새 관리용 셸.** 도구 `dfr-fetch`와 `dfr-run`은 한 머신의 `~/dfr-setup`에만 있다. CloudShell에서는 한 리전에만 있고, 세션 없이 120일이 지나면 CloudShell이 그것을 지운다. CloudShell VPC 환경은 아무것도 남기지 않으므로 절대 쓰지 않는다. 다른 PC에서, 다른 사람이, 또는 다른 리전에서 할 때는 호스트에서 `dfr setup tools`를 실행하고, 그것이 출력하는 블록을 새 관리용 셸에 붙여 넣는다. `dfr setup clone`, `dfr setup stream`, `dfr setup teardown`은 먼저 도구를 만들고 그다음 그 단계를 실행하는 블록을 출력한다(`./dfr-run clone` 등). `More: on this host, dfr setup tools`는 그 명령을 호스트에서 입력하라는 뜻이다.

### 채워 둘 값

`dfr configure`(2단계)가 아래 값을 묻는다. 그 뒤의 명령은 모두 이 값이 채워진 채로 출력된다.

| 값 | 어디서 얻는가 |
|---|---|
| DSQL 클러스터 ID | DSQL 콘솔 또는 `aws dsql list-clusters` |
| 원래 클러스터의 writer 엔드포인트 | RDS 콘솔(연결) 또는 `aws rds describe-db-clusters --query "DBClusters[].Endpoint"` |
| admin 사용자 시크릿 | 원래 클러스터의 **마스터 자격 증명 ARN**(RDS 콘솔, 구성). 그런 시크릿이 없으면: [Database accounts](runbook.md#database-accounts) |
| 지금 있는 데이터베이스를 쓰면(`target.existing`, 3b단계): 그 writer 엔드포인트와 시크릿 | 시크릿은 우선 마스터 사용자의 것을 쓴다. 3b단계가 그것을 거부하고, 전용 계정을 만들어 그것으로 바꾸는 방법을 출력한다(`dfr setup sql`) |
| 복제할 스키마 | 타깃에 같은 테이블이 있는 DSQL 스키마(MySQL은 database) |
| SNS 토픽(선택) | 알림을 받을 자기 토픽. 비워 두면 아무도 알림을 받지 않는다 |

---

## 파트 B. 준비 (cut over 며칠 전)

### 1단계. 호스트에 설치 (Install on the host) [host]

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

받은 체크아웃은 기본 브랜치의 최신 커밋이다. 저장소에 릴리스 태그가 생기면 릴리스를 고정하는 방법은 [runbook, (j) Upgrading the replicator](runbook.md#j-upgrading-the-replicator)에 있다. 받은 뒤 설치한다.

```bash
sudo sh ~/dfr/deploy/install.sh
```

복제기, `dfr` 명령, 서비스를 설치한다. 아무것도 시작하지 않는다.

**이렇게 보이면 된다:**

```
installing the replicator and its dependencies (pip)
installing psql (dnf)
installed: dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)

next: write the configuration (getting started, Write the configuration):
    dfr configure
```

**실패하면:** `install.sh stopped at <step>: <why>; nothing was started`가 나오고, 마지막 줄들이 할 일과 다시 실행하는 줄을 알려 준다. 그대로 한다. `git clone`이 연결하지 못하면 호스트에 github.com과 PyPI(또는 미러)로 나가는 HTTPS를 열어 주거나, 다른 곳에서 만든 묶음으로 설치한다.
자세히: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### 2단계. 설정 작성 (Write the configuration) [host]

fallback을 해체한 호스트에서는 먼저 `config.yaml`과 `config.d`를 옮겨 둔다(파트 F의 4).

```bash
dfr configure
```

`target.existing`일 때는 `Where does the replicator write?`에 2를 답한다. 클론은 만들지 않고, 3단계 다음에 3b단계를 한다.

**이렇게 보이면 된다:**

```
$ dfr configure
Answers in [brackets] are the defaults: press Enter to take them.
Target engine (aurora-mysql or aurora-postgresql): aurora-mysql
…
  target.engine                  aurora-mysql
  target.host
    app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
  target.clone_of                app
  target.credentials.secret_arn
    arn:aws:secretsmanager:us-east-1:111122223333:secret:rds!cluster-0a1b2c3d-AbC123
  source.cluster_id              exampleclusterid0123456789
  source.kinesis_stream_arn
    arn:aws:kinesis:us-east-1:111122223333:stream/dfr-cdc
  source.database_role           admin
  mapping.include_schemas        [app]
  policy.fractional_seconds      round
  observability.sns_topic_arn    (none: nobody is told)

Type yes to write config.yaml (nothing changes in AWS), or no to stop: yes
✓ configuration written: /etc/dsql-fallback-replicator/config.yaml

next: [admin shell] create the AWS resources, with admin AWS credentials, on
your PC or in CloudShell (getting started, Create the AWS resources):
  -- copy from here: 28 lines ----------------------------------------------
    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh
    …
  -- to here ---------------------------------------------------------------
```

도구가 복사하라고 출력하는 두 줄 이상의 블록은 `-- copy from here: <n> lines`와 `-- to here` 사이에 있다. 두 구분 줄 사이의 줄들을 복사한다. 묻는 명령은 늘 그 블록의 마지막 줄이다. 블록을 붙여 넣고 답한 뒤, `then:` 아래의 블록을 붙여 넣는다. 터미널에서는 명령이 굵게 보이고, `next:`, 머신 태그, 표시가 색으로 보인다.

나중에 값을 바꿀 때는 파일을 고치지 않고 `dfr config set KEY=VALUE`를 쓴다.

**실패하면:** 마지막 줄들이 할 일을 알려 준다. 그대로 한다.
자세히: [runbook, Configuration files (config.d)](runbook.md#configuration-files-configd).

### 3단계. AWS 리소스 만들기 (Create the AWS resources) [admin shell]

`dfr configure`가 끝에 출력한 블록을 붙여 넣는다. 그 블록에는 호스트의 인스턴스 ID와 리전이 채워져 있다. 호스트에서 `dfr setup`을 입력하면 이 블록이 다시 나온다. 이 가이드에 실린 블록은 붙여 넣지 않는다. 호스트보다 새 버전일 수 있다.

관리용 셸은 복제기 호스트가 만든 스크립트를 관리자 권한으로 실행한다. 그래서 호스트의 root를 가진 사람이 그 스크립트가 하는 일을 정한다. 스크립트를 실행하기 전에 읽으려면 실행하지 않고 받아서 읽은 뒤 받은 그 사본을 실행한다. `cd ~/dfr-setup && ./dfr-fetch clone`으로 받고, `~/dfr-setup/dfr-clone.sh`를 읽은 뒤 `cd ~/dfr-setup && ./dfr-run clone --local`을 실행한다(`stream`과 `teardown`도 같다). 부트스트랩 블록의 마지막 `if`는 `dfr-prepare.sh`를 바로 실행한다(`dfr-fetch`와 `dfr-run`을 만든다). 그것도 먼저 읽으려면 블록을 첫 번째 `fi`까지만 붙여 넣고 `~/dfr-setup/dfr-prepare.sh`를 읽은 뒤 블록의 나머지(`if grep`부터)를 붙여 넣는다.

```bash
mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh
I=<instance-id> R=<region>
command -v gunzip > /dev/null || echo "gunzip is missing: install gzip"
if [ -d /opt/dsql-fallback-replicator ]; then
  echo "this is the replicator host: paste the block in the admin shell"
  echo "(AWS CloudShell, or a PC with AWS credentials), not here"
elif ! aws dsql create-stream \
  --generate-cli-skeleton > /dev/null 2>&1; then
  echo "this shell has no aws dsql create-stream:"
  echo "install or update the AWS CLI v2, then paste the block again"
elif C=$(aws ssm send-command --region $R --instance-ids $I \
  --document-name AWS-RunShellScript \
  --parameters 'commands=["/usr/local/bin/dfr setup --packed"]' \
  --query Command.CommandId --output text); then
  aws ssm wait command-executed --region $R --command-id $C \
    --instance-id $I 2> /dev/null
  O=$(aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardOutputContent \
    --output text) &&
  aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardErrorContent \
    --output text --no-cli-pager
  S=$(printf '%s\n' "$O" | base64 --decode 2> /dev/null |
    gunzip -c 2> /dev/null) && printf '%s\n' "$S" > dfr-prepare.sh
fi
if grep -qs 'dfr-end$' dfr-prepare.sh; then
  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local
else echo "nothing ran: no whole script came from the host"; false; fi
```

블록은 `dfr-fetch`와 `dfr-run`을 만든다. 이 둘이 이후의 모든 스크립트를 받고 실행한다. 그다음 준비 스크립트를 보여 주고 묻는다.

```
dfr-fetch and dfr-run written in ~/dfr-setup

dfr-run: dfr-prepare.sh, the copy fetched at 05:02 UTC
# dsql-fallback-replicator 0.1.0: the AWS preparation for
# /etc/dsql-fallback-replicator/config.yaml

the values it runs with (NAME=value in front of ./dfr-run changes one):
  REGION=us-east-1
  DSQL_CLUSTER=exampleclusterid0123456789
  REPLICATOR_ROLE=dfr-host
  SOURCE_CLUSTER=app

it creates or updates: the Kinesis stream, the CDC role and stream, the
host's base policy and, for a MySQL clone, its parameter group

Type yes to run dfr-prepare.sh: yes
dfr-run: running dfr-prepare.sh (logged to ~/dfr-setup/prepare.log)
```

빨간 `<placeholder>`는 채울 값이다. `cd ~/dfr-setup && REPLICATOR_ROLE='<role>' ./dfr-run prepare`처럼 그 `NAME=value`를 `./dfr-run` 앞에 붙인다.

**이렇게 보이면 된다:**

```
dfr-prepare.sh: AWS preparation of DSQL cluster exampleclusterid0123456789
in us-east-1, for /etc/dsql-fallback-replicator/config.yaml

  ✓ the Kinesis stream dfr-cdc: created; records up to 10 MiB, kept 168h,
    encrypted
  …

next: on the cut over day, once the migration's replication has stopped,
create the clone here (getting started, Create the clone):
    cd ~/dfr-setup && ./dfr-run clone

preparation done
```

cut over 당일(파트 C)까지 정방향 CDC는 계속 돌게 둔다. 그 전에 두 번째 클론으로 파트 C를 리허설할 수 있다([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).

> [!IMPORTANT]
> 롤백하면 클론이 운영 데이터베이스가 된다. MySQL: 클론의 파라미터 그룹 `dfr-<h8>`을 지금 원래 클러스터의 것과 비교한다. binlog와 GTID 설정, `max_allowed_packet`, `log_bin_trust_function_creators`는 비교에서 뺀다. PostgreSQL: 클론은 원래 클러스터의 파라미터 그룹을 그대로 쓴다(`rds.logical_replication` 켜짐). 복제 슬롯은 init이 알려 준다.

**실패하면:** `preparation not done:`으로 끝나고, 마지막 줄들이 할 일과 다시 실행하는 줄을 알려 준다. 그대로 한다. 다음은 이 셸의 AWS 자격 증명이 만료된 경우다.

```
  ✗ could not ask AWS about dfr-cdc (this step changed nothing):
    An error occurred (ExpiredTokenException) when calling the
    DescribeStreamSummary operation: The security token included in the
    request is expired

next: renew this shell's AWS credentials, then run it again
(it continues from there):
    cd ~/dfr-setup && ./dfr-run prepare

preparation not done: stopped at the Kinesis stream
```

블록이나 `./dfr-run`, `./dfr-fetch`가 스크립트 대신 출력할 수 있는 것:

| 보이는 것 | 뜻과 조치 |
|---|---|
| `nothing ran: no whole script came from the host` | 위에 오류가 있으면 고친다. 오류가 없으면 호스트가 제때 답하지 않았거나 이 셸의 `base64 --decode`가 실패한 것이다(CloudShell을 쓴다). 그다음 블록을 다시 붙여 넣는다 |
| `gunzip is missing: install gzip`(`./dfr-fetch`에서는 `dfr-fetch needs base64 --decode and gunzip, which this shell lacks`) | gzip을 설치하거나 CloudShell을 쓴 뒤 블록을 다시 붙여 넣는다 |
| `error: unrecognized arguments: --packed` | 호스트가 블록보다 오래된 버전이다. 호스트가 직접 출력한 `dfr configure`의 블록을 복사하거나 호스트를 업그레이드한다([runbook (j)](runbook.md#j-upgrading-the-replicator)). 그 오류의 `next:` 줄은 무시한다 |
| `error: the <form> script is N bytes, too long to come unpacked through Session Manager` | 이 셸의 도구가 호스트보다 오래된 버전이다. 오류가 출력하는 블록을 붙여 넣는다. `then:`이 있으면 이어서 그 아래의 명령을 붙여 넣는다 |
| `next: set this shell's clock right (it reads 09:41 UTC), then run it again` | 이 셸의 시계가 5분 넘게 틀렸다. 시계를 맞춘 뒤(WSL2: `sudo hwclock -s`, macOS: `sudo sntp -sS time.apple.com`, Linux: `sudo chronyc makestep` 또는 `sudo timedatectl set-ntp true`) 다시 실행한다 |

자세히: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### 3b단계. 기존 데이터베이스에 접근 권한 주기 (Grant access to an existing database) (`target.existing`일 때만) [admin shell]

클론을 쓰면(기본값) 이 단계를 건너뛴다. 3단계 다음에 `cd ~/dfr-setup && ./dfr-run access`를 실행한다. 스크립트는 데이터베이스의 설정을 하나도 바꾸지 않는다. 호스트의 타깃 정책을 만들고, 호스트에 접근 기록을 남기고, 태그를 단 인바운드 규칙을 최대 하나 더한다. `target.port`나 자격 증명을 바꾼 뒤에는 다시 실행한다.

**이렇게 보이면 된다:**

```
  ✓ ingress rule sgr-0123456789abcdef0 on sg-0aaa1111bbbb2222c: tcp 3306
    from sg-0ccc3333dddd4444e (tagged dfr:ingress-of=fcfbe198)
  ✓ the replicator host reaches
    app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:3306
  ✓ recorded on the host: config.d/50-access.yaml

next: [host] see now what app's owner must change (read-only):
    dfr check
then: [host] once nothing replicates from app into DSQL, start replication:
    dfr start

access ready: app, port 3306
```

**며칠 전 [host]: `dfr check`.** cut over 당일이 아니라 며칠 전에 실행한다. 출력된 목록을 데이터베이스 소유자에게 준다. 소유자가 끝내면 다시 실행한다.

**실패하면:** `access not done`이 나오고, 마지막 줄들이 할 일과 다시 실행하는 줄을 알려 준다. 그대로 한다. 호스트가 데이터베이스의 포트에 닿지 못하면 그 줄의 `./dfr-run access` 앞에 `INGRESS_GROUP=<security-group-id>`가 붙어 있다. 그 줄을 실행하면 규칙을 더한다.
자세히: [runbook, Using an existing database](runbook.md#using-an-existing-database).

---

## 파트 C. cut over 당일

이 순서를 지킨다: 4 쓰기와 정방향 CDC 멈춤 → 5 클론 → 6 애플리케이션을 DSQL로(5단계에서 `✓ cutover_at`이 나온 뒤부터), 7 복제 시작(6과 7은 어느 쪽이 먼저여도 된다) → 8 READY.
`target.existing`이면 5단계를 건너뛴다. 4 다음이 6이다.

### 4단계. 원래 Aurora 쓰기와 정방향 CDC 멈추기

1. 애플리케이션의 원래 Aurora 클러스터 쓰기를 멈춘다.
2. 마이그레이션 도구가 남은 변경을 모두 DSQL에 적용할 때까지 기다린 뒤, 그 복제(CDC 작업)를 멈춘다.

> [!WARNING]
> `target.existing`일 때도, 마이그레이션의 복제가 아직 도는 동안에는 진행하지 않는다. 두 방향이 서로의 변경을 되돌리고, 아무것도 그것을 알려 주지 않는다. DSQL CDC 스트림은 멈추면 안 된다. 이 복제기가 읽는 스트림이다.

### 5단계. 클론 만들기 (Create the clone) [admin shell]

3단계의 관리용 셸을 쓴다. 첫 실행이면 다른 관리용 셸도 된다. 그때는 호스트에서 `dfr setup clone`이 출력하는 블록을 붙여 넣는다. 3단계 뒤에 호스트를 업그레이드했으면 먼저 호스트에서 `dfr`을 실행한다. 이 셸의 도구가 호스트의 것보다 오래됐으면 그 화면이 도구를 다시 만드는 블록을 준다.

```bash
cd ~/dfr-setup && ./dfr-run clone
```

스크립트를 실행할 때 쓸 값과 만들 것을 보여 주고 묻는다.

```
dfr-run: got dfr-clone.sh from i-0abc1234def567890 (us-east-1)
# dsql-fallback-replicator 0.1.0: the fallback target for
# /etc/dsql-fallback-replicator/config.yaml, once the migration finished

the values it runs with (NAME=value in front of ./dfr-run changes one):
  REGION=us-east-1
  REPLICATOR_ROLE=dfr-host
  HOST_INSTANCE=i-0abc1234def567890
  HOST_GROUPS='sg-0aaa1111bbbb2222c sg-0ddd3333eeee4444f'
  SOURCE_CLUSTER=app
  FALLBACK_CLUSTER=app-fallback

it creates: the clone and its instance (they cost from now on), its own
admin user secret if a configured one is RDS-managed, the host's target
policy for a secret or IAM, a security group if the host cannot reach the
clone; it pins cutover_at and writes the host's config.d/50-clone.yaml

Type yes to run dfr-clone.sh: yes
dfr-run: running dfr-clone.sh (logged to ~/dfr-setup/clone.log)
```

스크립트는 아무것도 만들기 전에 `cutover_at`을 첫 실행의 시각으로 고정한다. `✓ cutover_at …`이 나오면, 클론이 만들어지는 동안(10~20분) 애플리케이션을 DSQL로 옮겨도 된다(6단계).

**이렇게 보이면 된다:**

```
  ✓ written to the host's config.d/50-clone.yaml: target.host,
    target.credentials.secret_arn, baseline.start, baseline.cutover_at

next: [host] start replication (getting started, Start replication):
    dfr start

clone ready: app-fallback
```

`clone created; 1 item needs you:`가 나오면 각 항목을 그 항목이 말하는 머신에서 한다.

> [!WARNING]
> `cutover_at`은 애플리케이션이 DSQL에 처음 쓰기 전이어야 한다(더 이른 시각은 안전하다). 애플리케이션이 스크립트의 첫 실행보다 먼저 DSQL에 썼다면 더 이른 시각으로 다시 실행한다: `cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`.

**실패하면:** `clone not ready:`로 끝나고, 마지막 줄들이 할 일과 다시 실행하는 줄을 알려 준다. 그대로 한다. 같은 `cutover_at`으로 멈춘 곳부터 이어 간다. Ctrl-C를 눌렀거나 세션이 닫혔으면 같은 관리용 셸에서 같은 줄을 다시 실행한다. 그 셸의 `~/dfr-setup`에 고정한 시각이 남아 있다. 다른 관리용 셸에서는 호스트에서 `dfr setup tools`가 출력하는 블록을 붙여 넣고, 위 경고 상자의 줄에 첫 실행의 시각을 넣어 실행한다. 스크립트 대신 `./dfr-run`이 출력할 수 있는 것은 3단계의 표에 있다. 호스트 화면에 `this host may not read the target's secret`이 나오고 이 절을 가리키면 `cd ~/dfr-setup && ./dfr-run clone`을 다시 실행한다. 그러면 호스트의 역할이 그 시크릿을 읽을 수 있게 된다.
자세히: [runbook, (b) Start order around the cut over](runbook.md#b-start-order-around-the-cut-over).

### 6단계. 애플리케이션을 DSQL로 옮기기

계획대로 옮긴다. 애플리케이션이 DSQL에 쓴 것은 CDC 스트림에 쌓이고, 7단계부터 `run`이 적용한다.

애플리케이션이 몇 분 기다릴 수 있으면 7단계를 먼저 실행한다. 아직 아무것도 쓰지 않았으므로 `dfr start`의 행 수가 정확히 맞는다.

### 7단계. 복제 시작 (Start replication) [host]

```bash
dfr start
```

질문이 나오면, 그 아래 항목이 모두 사실일 때만 `yes`를 입력한다(4단계). 다른 답은 아무것도 바꾸지 않는다. `target.existing`이면 `yes` 대신 데이터베이스 이름을 묻는다.

**이렇게 보이면 된다:**

```
$ dfr start
start: the target is not prepared yet: init prepares it first

init would change:
  in DSQL
    create the schema dfr and its canary table dfr._dfr_canary
  on the clone app-fallback of app
    create _dfr_meta (schema version 2)
    record the stream identity
    save and drop 3 MySQL triggers (a rollback creates them again):
      app.trg_audit, app.trg_stock, app.trg_total

once init passes: the check, a 30s sample of the conversion, then run starts
(also at boot) and reads from 5m before cutover_at 2026-12-03 04:59 UTC

Has the migration from Aurora to DSQL finished? The target is the clone
app-fallback of app in us-east-1.
  - the application no longer writes to the original Aurora cluster
  - the migration's replication into DSQL (a DMS task or an MSK Connect
    connector) applied its last change and is stopped

Type yes to confirm the migration has finished, make the changes above and
start replication of 12 tables, or press Enter to stop: yes
  ✓ init passed
  ✓ the check passed
  ✓ 1,204 records of 12 tables converted, none failed
started: run is running (pid 41234, since 05:12 UTC)

next: wait until replication is current (READY):
    dfr status --wait
```

**실패하면:** `not started:`가 나오고, 막는 항목(`✗`)마다 `→` 뒤에 할 일과 그 명령이 적혀 있다. 그대로 한 뒤 `dfr start`를 다시 실행한다. 애플리케이션이 DSQL에 쓰기 시작한 뒤라면(6단계) `✗ baseline  N of M tables differ, each by a few rows more in DSQL`이 나온다. 그 아래 명령 `dfr start --accept-row-count-mismatch`를 실행한다.
30초 샘플에서 변환되지 않는 레코드가 나오면 `force`를 입력할지 묻는다. 그 레코드가 적용하지 못한 레코드(dead letter)로 남는 것을 받아들일 때만 입력한다. 아니면 Enter를 누르고, 항목이 가리키는 것을 고친다.
자세히: [runbook, Why run does not start](runbook.md#why-run-does-not-start).

### 8단계. 롤백이 가능할 때까지 기다리기 [host]

```bash
dfr status --wait
```

Ctrl-C는 기다림만 끝내고, 서비스는 계속 돈다.

**이렇게 보이면 된다:** 몇 분 안에 `READY  replication is current; N of M tables not verified yet: …` 줄이 나오며 기다림이 끝난다. 그다음 그 화면의 `next:`가 말하는 대로 한다. 그동안 첫 검증이 모든 테이블을 행 단위로 비교한다(큰 데이터베이스는 몇 시간 걸린다). `READY  replication is current (lag 1.8s): safe to roll back`이 나오면 이 단계가 끝난다.

**실패하면:** READY 없이 기다림이 끝나고, 마지막 화면의 사유마다 할 일이 적혀 있다. 시작 직후의 `verify_mismatch`는 대개 DSQL과 Aurora가 cut over 때 이미 달랐다는 뜻이다. "고치기" 전에 [검증이 차이를 보고할 때](#검증이-차이를-보고할-때-when-verification-reports-differences)를 읽는다.
자세히: [runbook, Reading status](runbook.md#reading-status).

---

## 파트 D. 평상시 운영

### `status` 읽기

`dfr status`는 지금 롤백해도 안전한지 알려 준다.

**이렇게 보이면 된다:** 판정이 먼저 나오고, 그 아래 사유마다 대괄호 안에 그 코드가 붙는다.

```
$ dfr status
READY  replication is current (lag 1.8s): safe to roll back
  · notices  no SNS topic: nobody is told when the verdict changes
More: dfr status --verbose
$ dfr status
DEGRADED  replication running; check 2 items before a rollback
  ! holds         3 records wait on a UNIQUE conflict [hold]
                  → wait a few minutes; for one that stays, see the holds:
    dfr status --verbose
  ! dead letters  1 dead-letter record is pending [dlq_pending]
                  → see the dead letters:
    dfr admin dlq

More: dfr status --verbose
```

종료 코드가 판정이므로 스크립트와 자체 모니터링에 그대로 쓸 수 있다.

| 판정 | 종료 코드 | 뜻 |
|---|---|---|
| READY | 0 | 복제가 따라와 있다 |
| DEGRADED | 1 | 복제는 되고 있다. 롤백 전에 확인할 것이 있다 |
| BROKEN | 2 | 지금은 복제를 믿을 수 없다. 조치한다 |
| UNAVAILABLE | 3 | status가 없다(설정 오류, 타깃 접속 불가) |
| FROZEN | 4 | 롤백이 끝났다. 타깃은 애플리케이션의 것이다 |

`run`은 EC2 재시작이나 crash, 타깃 failover나 짧은 장애, 회전된 시크릿, DSQL 장애, Kinesis 스로틀이나 resharding에서 저절로 복구된다. 이때는 아무것도 하지 않아도 된다.

**READY가 아니면:** 사유마다 `→` 줄이 말하는 대로 한다. `dfr help process_down`은 그 코드의 runbook 행을 보여 준다. 가장 자주 보게 될 사유:

| 사유 | 판정 | 첫 조치 |
|---|---|---|
| `process_down` | BROKEN | `dfr start`, 그다음 `dfr logs`. `dfr check`가 무엇이 막는지 알려 준다 |
| `starting` | DEGRADED | `run`이 막 시작했고 1분 안에 복제를 판정한다. `dfr status --wait`는 READY가 되면 끝난다 |
| `verify_mismatch` | DEGRADED | 아래 "검증이 차이를 보고할 때"를 본다 |
| `dry_run_overdue` | 참고(READY) | 30일 동안 롤백 시험 실행이 없었다. `dfr rollback --dry-run` |

자세히: [runbook, Status reasons](runbook.md#status-reasons).

### 검증이 차이를 보고할 때 (When verification reports differences)

`dfr verify --tables app.orders`는 테이블 하나를 지금 DSQL과 비교하고, 차이가 나는 컬럼을 보여 준다. 무엇이든 바꾸기 전에 **어느 쪽이 맞는지** 정한다.

- **cut over 뒤에 바뀐 행이 다르다:** 복제 문제다. DSQL 쓰기 없이 5분 기다린 뒤 `dfr verify --tables app.orders --wait-for-replication`으로 다시 확인한다. 그래도 다르면 [runbook, Verification](runbook.md#verification)을 따른다.
- **cut over 뒤에 아무도 바꾸지 않은 행만** 같은 컬럼에서 다르고, verify의 항목이 `; none on a row the replicator wrote`로 끝난다. DSQL과 Aurora가 처음부터 다른 데이터로 시작했다(예: 마이그레이션이 빠뜨려 DSQL에서 NULL인 컬럼). 복제는 정상이다. 데이터가 틀린 쪽을 고친다.

> [!CAUTION]
> `dfr admin resync --tables ...`는 타깃을 DSQL과 같게 만든다. **타깃의 행을 DSQL의 행으로 바꾸고(NULL 포함), DSQL에 없는 행은 지운다**. 두 번째 경우라면 타깃의 올바른 값을 DSQL의 NULL로 덮어쓴다. 이 명령은 DSQL의 데이터가 맞을 때만 실행한다.

---

## 파트 E. Aurora로 롤백 (Rolling back to Aurora)

실제 롤백 날에는 먼저 애플리케이션의 DSQL 쓰기를 멈춘다. 그다음 `READY`를 기다리고, 터미널에서 `dfr rollback`을 실행한다.

### 시험 실행 (30일마다)

한 번도 해 보지 않은 롤백은 믿을 수 없다. 첫 시험 실행은 cut over 뒤 몇 주 안에 한다.

```bash
dfr rollback --dry-run
```

시험 실행은 실제 롤백의 모든 점검을 실행하고 계획을 보여 준다. 아무것도 묻지 않고, 시험 실행 기록 말고는 아무것도 바꾸지 않는다.

**이렇게 보이면 된다:** `dry run recorded: rollback would proceed`(종료 코드 0).

**실패하면:** `dry run recorded: rollback would refuse`라고 나오고(종료 코드 1), 마지막 줄들이 할 일을 알려 준다. 그대로 한다.
자세히: [runbook, (l) Rollback dry run](runbook.md#l-rollback-dry-run).

### 실제 롤백 (The real rollback)

롤백은 되돌릴 수 없다. 그 뒤로 타깃은 애플리케이션의 것이다.

**1. 애플리케이션의 DSQL 쓰기를 멈춘다**(DSQL이 아직 쓰기를 받는다면). 동결 뒤 DSQL에 커밋된 변경은 모두 DSQL에만 남는다.

**2. 지연이 줄어들기를 기다린다** [host]: `dfr status --wait --verbose`는 `READY`가 되면 끝난다. DSQL이 죽어 있으면 `Lag`는 `not measured`로 나오고 `READY`는 오지 않는다. 이때는 `run`이 도는 상태에서, 열린 shard가 모두 `behind 0.0s`를 보일 때까지 `dfr status --watch --verbose`로 지켜본다. 이 경우 롤백에는 `force`가 필요하다.

**3. 롤백한다** [host].

```bash
dfr rollback
```

점검과 `✗`마다 할 일을 보여 준 뒤, 한 번에 하나씩 묻는다.

- `verify`: 다시 채운 뒤 검증하지 않은 테이블이나 일치한 지 오래된 테이블이 있으면 묻는다. 그 테이블을 지금 DSQL과 비교한다.
- `force`: 받아들일 수 있는 점검이 실패하면 묻는다. 답이 기록되고, 그 점검이 다루는 것은 더는 보장되지 않는다.
- 이유: 롤백과 함께 기록된다.
- `rollback`: 타깃(클러스터 ID, 리전, 계정)을 밝히는 질문으로 묻는다. 생각한 그 타깃인지 확인한다.

그 단어가 아닌 다른 것을 입력하면 멈추고, 아무것도 바뀌지 않는다.

> [!WARNING]
> `dfr rollback`은 파이프 없이 터미널에서 실행한다. 그렇지 않으면 시험 실행일 뿐이다. `rollback`을 입력했으면 끝날 때까지 둔다. 도중에 절대 끊지 않는다.

**이렇게 보이면 된다:**

```
$ dfr rollback
rollback would proceed (checks took 4s)
trust report: 4 tables verified, the oldest match 11:24 UTC

plan:
  · first, freeze replication: run stops (exit code 4) and app-fallback
    (us-east-1, account 111122223333) belongs to the application
  · nothing to change in the target's sequences or triggers

Why do you roll back? (recorded with the rollback): DSQL incident INC-1234
Type rollback to freeze replication and hand app-fallback
(us-east-1, account 111122223333) to the application,
or press Enter to stop: rollback
rollback complete: the target is the application's database now
  ! target  app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:
            deletion protection is on (dfr setup clone); before it takes the
            load: backup retention, readers, monitoring
            (runbook, Rolling back to Aurora)

next: keep the replicator off at boot, make the target production-ready (the
target item above), then point the application at it:
    dfr stop --disable

More: dfr rollback --verbose
```

**실패하면:** `rollback refused: …; nothing changed`라고 나오고, 마지막 줄들이 할 일을 알려 준다. 그대로 한다.

**4. 확인한다** [host]: `dfr status`가 `FROZEN  rollback completed at <time>`을 보여 준다. `rollback not finished`가 보이면 동결 뒤 단계가 실패한 것이다. 애플리케이션을 옮기기 전에 `dfr rollback`을 다시 실행한다. 남은 것을 보여 주고, 묻고, 끝난 단계는 건너뛴다.

**5. 부팅 때 `run`이 켜지지 않게 한다** [host].

```bash
dfr stop --disable
```

**6. 타깃을 운영에 맞게 갖춘 뒤, 애플리케이션을 그 writer 엔드포인트로 옮긴다**(`target.host`). 롤백의 마지막 화면에 있는 `! target` 항목이 말하는 대로 한다.

`_dfr_meta`는 남겨 둔다. 그 안의 동결 기록이 있어야 실수로 시작한 `run`이 DSQL의 변경을 애플리케이션의 데이터 위에 덮어쓰지 않는다. 나중에 다시 DSQL로 가려면 [runbook, Returning to DSQL after a rollback](runbook.md#returning-to-dsql-after-a-rollback)을 따른다.
자세히: [runbook, (k) Rolling back to Aurora](runbook.md#k-rolling-back-to-aurora).

---

## 파트 F. fallback 해체 (Taking the fallback down) (runbook (m))

DSQL이 안정되어 fallback이 더 필요 없을 때, 또는 롤백한 뒤 애플리케이션이 클론에서 돌 때 해체한다. 해체는 두 부분이고, 호스트가 먼저다. 호스트 부분에는 AWS 부분이 지우는 정책이 아직 필요하다.

**1. 호스트 부분** [host].

```bash
dfr teardown
```

롤백하지 않았으면 먼저 클론도 지울지 묻는다. 롤백한 뒤라면 클론은 애플리케이션의 데이터베이스이므로 남는다.

**이렇게 보이면 된다:**

```
host part done: run is off, _dfr_meta and the DSQL canary are dropped;
the final reports are in /var/lib/dsql-fallback-replicator

next: [admin shell] take the AWS part down; it shows what it deletes, then
asks (getting started, Taking the fallback down):
    cd ~/dfr-setup && ./dfr-run teardown

More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a
      new admin shell: another PC or person, or CloudShell in
      another Region)
```

**실패하면:** AWS 부분으로 가기 전에 마지막 줄들이 말하는 대로 한다. 그것이 `dfr teardown`을 다시 실행하는 것이어도 그렇다.

**2. AWS 부분** [admin shell].

```bash
cd ~/dfr-setup && ./dfr-run teardown
```

**이렇게 보이면 된다:** `teardown done: …`과 함께 `stays (not touched)`로 남는 것이 나온다. 각각을 어떻게 할지는 아래 3에 있다.

**실패하면:** `teardown not done: stopped at …`으로 끝나고, 마지막 줄들이 할 일과 다시 실행하는 줄을 알려 준다(이미 없는 것은 건너뛴다). 그대로 한다.

`teardown not done: another preparation uses these names`: 이 스크립트는 예전 사본이고, 아무것도 지우지 않았다. 그 사본으로는 더 할 일이 없다. 그 뒤에 만든 배포도 해체하려면 먼저 그 배포의 호스트 부분을 실행한 뒤, `cd ~/dfr-setup && ./dfr-run teardown`을 새로 실행한다. 예전 사본을 `./dfr-run teardown --local`로 절대 실행하지 않는다. `may use these names`는 그중 하나가 언제 만들어졌는지 읽지 못했다는 뜻이다. 원인은 둘 중 하나다. RDS 인스턴스가 아직 만들어지는 중이다(사용할 수 있게 된 뒤 다시 실행한다). 또는 `~/.aws/config`의 `cli_timestamp_format`이 `iso8601`이나 `wire`가 아니다(그 두 값 중 하나로 바꾼다).
자세히: [runbook, (m) Taking the fallback down](runbook.md#m-taking-the-fallback-down).

**3. 더 필요 없을 때 직접 지울 것**

- 남겨 둔 클론과 원래 클러스터: 어떻게 할지는 직접 정한다. 이 도구는 어느 것도 지우지 않는다(클론은 삭제 방지가 켜져 있다).
- AWS 부분이 지운 클론의 마지막 스냅숏 `<clone>-dfr-final-<yyyymmdd>`: 지울 때까지 저장 요금이 든다(`aws rds delete-db-cluster-snapshot --db-cluster-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`, RDS 인스턴스의 것은 `aws rds delete-db-snapshot --db-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`).
- 관리용 셸의 `~/dfr-setup`
- 호스트의 dfr(`dfr`이 두 부분이 다 끝났다고 말한 뒤, [runbook (m)의 5단계](runbook.md#m-taking-the-fallback-down)), 또는 호스트 자체
- `run` 알림용 SNS 토픽(만들었다면)
- dfr을 위해 만든 데이터베이스 역할과 계정([runbook (m)의 4단계](runbook.md#m-taking-the-fallback-down))
- DSQL canary(호스트 부분이 지우지 않았다면): AWS 부분의 그 항목이 말하는 대로 한다.

**4. 같은 호스트에서 새 fallback** [host]. 두 부분이 다 끝나면 `dfr`이 그렇게 말한다.

```
taken down: both parts are done; nothing is left to do

More: a new fallback: move config.yaml and config.d away, then dfr configure
```

그 둘을 옮겨 둔 뒤 새 설정을 작성한다. 남겨 둔 클론이 새 클론과 이름이 같으면 클론 스크립트가 그 클론을 그대로 쓴다. `dfr configure`에서 새 클론에 다른 이름을 주거나, 예전 클론을 쓰는 것이 없으면 그것을 지운다.

> [!WARNING]
> `dfr configure`는 두 부분이 다 끝난 뒤에만 다시 실행한다. AWS 부분은 설정을 읽고, 다른 설정은 거부한다.

```bash
D=/etc/dsql-fallback-replicator/taken-down-$(date -u +%Y%m%d-%H%M)
sudo mkdir "$D"
sudo mv /etc/dsql-fallback-replicator/config.yaml /etc/dsql-fallback-replicator/config.d "$D"/
dfr configure
```

2단계처럼 묻고, 그 뒤 `dfr`은 `not yet: the AWS preparation is not done (…)`을 보여 준다. 3단계부터 이어 간다.

---

## 알아 둘 한계

- `run`이나 호스트가 멈춰도 알려 주는 것이 없다. 도구는 `run` 밖의 감시를 만들지 않는다. `dfr status`를 정기적으로 보거나, 자체 모니터링(예: systemd 유닛 `dsql-fallback-replicator`, EC2 인스턴스의 상태 검사)으로 호스트를 지켜본다. `run`의 SNS 알림(`observability.sns_topic_arn`)은 `run`이 살아 있는 동안의 판정 변화를 알린다. `run`이 Kinesis 보관 기간(기본 7일)보다 오래 멈춰 있으면 그 사이의 변경을 잃고, 클론은 더 이상 돌아갈 곳이 아니다.
- 타깃은 트랜잭션 단위로 일관되지 않다. 행마다 가장 늦은 변경이 이긴다(last-writer-wins). 롤백 순간 진행 중이던 트랜잭션은 일부만 적용되었을 수 있고, 신뢰 리포트가 그 트랜잭션을 알려 준다.
- DDL은 복제하지 않는다. DSQL의 스키마를 바꿀 때마다 타깃에서도 같게 바꾸고(`dfr shell target --write`), 그다음 `dfr admin mapping refresh`를 실행한다.

전체 목록은 [runbook, Known limitations](runbook.md#known-limitations)에 있다.

---

## 명령 한눈에 보기

매핑까지의 줄은 읽기만 한다. 무언가를 바꾸는 명령은 바꿀 내용을 보여 주고 먼저 묻는다.

| 언제 | 명령 |
|---|---|
| 다음에 할 일 | `dfr` |
| 상태 | `dfr status`(`--watch`, READY까지 기다리는 `--wait`, `--verbose`) |
| 복제가 시작할지, 아니면 왜 아닌지 | `dfr check` |
| 로그 | `dfr logs`(`-f`로 따라가기, `--errors`) |
| 이 호스트에서 언제 무엇을 실행했는가 | `dfr logs --activity` |
| 설정 보기 | `dfr config`, `dfr config KEY` |
| 매핑 | `dfr status --tables` |
| 타깃이나 DSQL의 SQL 셸 | `dfr shell target`, `dfr shell dsql`: 읽기 전용 세션 설정으로 열린다. 실수를 막는 장치이고 보안 경계가 아니다. 무언가를 바꾸려면 `--write` |
| 설치·업그레이드 | `sudo sh ~/dfr/deploy/install.sh`(업그레이드: runbook, Upgrading the replicator) |
| 설정 작성 | `dfr configure` |
| 설정 변경 | `dfr config set KEY=VALUE`, `dfr config set-password <variable>` |
| 관리용 셸에서 스크립트 실행 | `cd ~/dfr-setup && ./dfr-run clone`(`prepare`, `stream`, `teardown`도 같다. `target.existing`이면 `access`). `cd ~/dfr-setup && ./dfr-fetch clone`은 읽어 보도록 받기만 한다 |
| 복제 시작, 또는 설정 변경 적용 | `dfr start` |
| 복제 중지 | `dfr stop`(`--disable`: 부팅 때도) |
| 시험 실행 / 롤백 | `dfr rollback --dry-run`(점검하고 계획만 세운다) / `dfr rollback`. 스크립트에서 아무것도 묻지 않게 하려면 `dfr rollback --apply --yes --reason "..."` |
| 테이블을 DSQL과 대조 | `dfr verify --tables schema.table` |
| 테이블을 DSQL과 같게 만들기(**타깃을 덮어쓴다**) | `dfr admin resync --tables schema.table` |
| fallback 해체 | `dfr teardown`, 그다음 `cd ~/dfr-setup && ./dfr-run teardown` |
| 모든 명령. 호스트에서 읽는 이 가이드의 한 절 | `dfr --help`, `dfr admin --help`. `dfr help 'Create the clone'` |
