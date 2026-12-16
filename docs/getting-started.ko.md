# dsql-fallback-replicator 시작 가이드

처음 사용하는 운영자를 위한 단계별 안내서다. 준비, cut over 당일, 평상시 확인, 롤백을 다룬다. 단계마다 **어디서** 실행하는지, **무엇을** 실행하는지, **무엇이 보여야** 하는지, **실패하면 무엇을 하는지**를 적었다. 순서대로 따라간다.

> [!IMPORTANT]
> 이 프로젝트는 AWS 서비스가 아닌 오픈소스 프로젝트이며, AWS Support로 지원되지 않는다. Apache License 2.0에 따라 있는 그대로(as is) 제공된다. 운영 마이그레이션에 쓰기 전에 자기 환경에서 롤백 dry run(`dfr rollback --dry-run`)을 포함해 검토하고 테스트하며, 보안·법무 팀과 함께 조직의 보안·규제·컴플라이언스 요구사항을 충족하는지 확인한다. (This is an open-source project, not an AWS service, and it is not supported through AWS Support. It is provided as is under the Apache License 2.0. Before you use it in a production migration, review and test it in your own environment, including a rollback dry run (dfr rollback --dry-run), and work with your security and legal teams to meet your organization's security, regulatory and compliance requirements.)

- 기준 문서는 [runbook.md](runbook.md)(영어)다. "runbook, Database accounts" 같은 표시는 자세한 내용이 있는 runbook의 절 제목이다. 영어판: [getting-started.md](getting-started.md).
- 실제 AWS에서 Aurora MySQL·Aurora PostgreSQL 클론으로 종단 검증을 마쳤다(결과는 `bench/README.md`). 그래도 운영 환경에 쓰기 전에 개발 환경에서 이 가이드를 롤백(파트 E)까지 한 번 해 본다.

---

## 파트 A. 시작하기 전에 (Before you begin)

### 무엇을 하는 도구인가

애플리케이션을 Aurora에서 Aurora DSQL로 cut over한 뒤에도 복제기는 DSQL의 변경을 Aurora에 계속 복제한다. 그래서 DSQL에 문제가 생기면 애플리케이션이 데이터와 함께 Aurora로 돌아갈 수 있다.

```
application ──writes──▶ Aurora DSQL ──CDC stream──▶ Kinesis (dedicated)
                                                              │
                                                              ▼
            clone of the original Aurora ◀──applies── replicator (EC2)
```

- 복제기는 원래 클러스터가 아니라 cut over 때 만든 **copy-on-write 클론**에 쓴다. 원래 클러스터는 그대로 남아 두 번째 되돌아갈 곳이 된다.
- 설정의 `source.*`는 Aurora DSQL, 곧 cut over 뒤 애플리케이션의 DB이고 변경이 오는 쪽이다. cut over하기 전의 Aurora는 화면에서 `the original`, 준비와 클론 스크립트에서 `SOURCE_CLUSTER`(RDS: `SOURCE_INSTANCE`), teardown 스크립트에서 `ORIGINAL`이라고 부른다. 클론을 쓰면 dfr은 그것을 읽고 클론하기만 한다.
- 복제기는 EC2에서 systemd가 띄우는 프로세스 하나(`run`)다. 진행 위치와 상태는 타깃 안의 `_dfr_meta` 스키마에 데이터와 함께 커밋된다. 그래서 언제 멈춰도 빠뜨리거나 두 번 적용하지 않고 이어서 복제한다.
- 평소에 필요한 명령은 많지 않다. `dfr --help`가 그 명령을, `dfr admin --help`가 나머지를 보여 준다. 읽기만 하는 명령은 아무것도 바꾸지 않는다(호스트의 활동 로그에 실행했다는 줄만 남는다). 무언가를 바꾸는 명령은 모두 이름에 그 동작이 드러나고, 바꿀 내용을 먼저 보여 준 뒤 단어를 입력하라고 묻는다. 스크립트는 대신 `--yes`를 준다.

| 명령 | 하는 일 |
|---|---|
| `dfr` | 읽기만: 이 호스트에서 다음에 할 일을 명령과 함께 알려 준다 |
| `dfr status` | 읽기만: "지금 롤백해도 되는가"에 답한다. `--watch`로 계속 지켜본다 |
| `dfr check` | 읽기만: 지금 복제가 시작될지, 무엇이 막는지(init의 점검까지) |
| `dfr logs` | 읽기만: 서비스의 로그. 기록 하나가 한 줄(시각, 수준, 메시지, 필드)이다. `-f`로 따라가고, `--errors`는 오류만, `-o json`은 저널의 원래 기록을 보여 준다 |
| `dfr shell target`, `dfr shell dsql` | 기본은 읽기(강제하지 않는다). 타깃이나 DSQL의 SQL. `--write`가 없으면 읽기 전용 세션 설정으로 연 psql이나 mysql이다(실수를 막는 장치이고, 보안 경계가 아니다) |
| `dfr start`, `dfr stop` | 바꿈: 필요하면 타깃을 준비하고, 점검한 뒤 복제를 시작한다(부팅 때도). 멈춘다 |
| `dfr rollback` | 바꿈: 롤백. 점검한 뒤 무엇이든 바꾸기 전에 묻는다(`--dry-run`은 롤백을 시험 실행한다) |

`admin` 명령은 `status`나 runbook이 안내할 때만 쓴다.

### 꼭 알아 둘 세 가지

1. **순서가 중요하다.** CDC 스트림은 `ACTIVE`가 된 뒤에 커밋된 변경만 담는다. 그래서 cut over 며칠 전에 만든다. 또 마이그레이션이 Aurora에서 DSQL로 하는 복제(정방향 CDC)는 이 복제기를 켜기 전에 끝나고 멈춰 있어야 한다. 그렇지 않으면 두 방향이 서로의 변경을 되돌린다. 복제기는 마이그레이션 도구를 볼 수 없으므로 운영자가 확인해 준다. `dfr start`가 마이그레이션이 끝났는지 묻는다(7단계). DSQL CDC 스트림은 멈추지 않는다. 이 복제기가 읽는 스트림이다.
2. **Kinesis 보관 기간이 곧 다운타임 허용치다.** 타깃이나 복제기가 멈춰 있는 동안 변경은 Kinesis에서 기다린다. 보관 기간(기본 168시간)보다 오래 멈추면 그 사이 변경을 잃는다. 그리고 `run`이 멈춰도 알려 주는 것이 없다("알아 둘 한계" 참고).
3. **롤백하면 복제 지연만큼의 변경을 잃을 수 있다.** 복제기는 10초마다 DSQL에 카나리 행을 쓰고, 그것이 Aurora에 도착하는 시간을 잰다. 이 지연이 지금 롤백하면 잃을 수 있는 것(RPO)이다. 롤백 전에 애플리케이션의 DSQL 쓰기를 멈추고 지연이 줄어들기를 기다리는 이유다.

### 준비물

| 항목 | 조건 |
|---|---|
| 원래 Aurora | Aurora PostgreSQL 15 이상 또는 Aurora MySQL 3.x 이상(또는 RDS for PostgreSQL 15 이상 / MySQL 8.0.23 이상). PostgreSQL에서는 복제할 테이블이 모두 한 database에 있어야 한다. 복제할 테이블마다 기본 키가 있어야 한다 |
| Aurora DSQL | 클러스터와 그 admin 접속, CDC 스트림 5개 미만(클러스터당 한도). 아래의 모든 것과 같은 계정, 같은 리전에 둔다 |
| 복제기 호스트 | 인스턴스 역할이 있는 EC2 인스턴스(Amazon Linux 2023, vCPU 2개 이상, 예: c7g.large). 타깃에 닿는 VPC에 둔다. **Session Manager 관리형 노드**여야 한다. 관리용 셸이 모든 스크립트를 Session Manager로 호스트에서 받고, 클론 스크립트도 그 길로 호스트의 설정을 쓴다. 클론은 원래 클러스터의 보안 그룹을 쓴다. 그 그룹이 DB 포트로 이 호스트를 들여보내지 않으면 클론 스크립트가 클론에만 전용 그룹을 붙인다(5단계). Kinesis, Secrets Manager, CloudWatch, Systems Manager, DSQL API로 나가는 HTTPS와 DSQL 엔드포인트로 가는 5432 포트가 필요하다(NAT 또는 VPC 엔드포인트). 설치할 때 github.com과 PyPI(또는 사용하는 미러)에 닿아야 한다. 호스트에 액세스 키를 두지 않는다 |
| 관리용 셸 | AWS CloudShell 또는 작업 PC. DSQL CDC 명령이 있는 최근 AWS CLI v2(`aws dsql create-stream help`가 동작해야 한다. 예전 버전에는 없다), 호스트가 보내는 스크립트를 푸는 `base64 --decode`와 `gunzip`(CloudShell, macOS, Linux에는 둘 다 있다. BusyBox의 `base64`는 `--decode`를 받지 않는다. Windows에서는 WSL이나 CloudShell을 쓴다), 아래 작업을 할 수 있는 자격 증명. AWS CloudShell은 키보드나 포인터 입력이 20~30분쯤 없으면 세션을 끝내고, Session Manager(호스트의 세션)는 유휴 세션 제한 시간(기본 20분, Session Manager 기본 설정에서 정한다)이 지나면 끝낸다. 긴 스크립트가 도는 동안에는 가끔 창 안에서 포인터를 움직이고, 키는 누르지 않는다(키 하나가 스크립트의 질문에 답할 수 있다). 그렇게 끊긴 스크립트는 같은 리전에서 같은 줄을 다시 실행하면 멈춘 곳부터 이어 간다. 호스트에서 오래 도는 명령은 tmux 안에서 실행한다(`sudo dnf install -y tmux`). cut over 당일에 Session Manager의 유휴 세션 제한 시간을 늘려도 되지만(최대 60분), 그 설정은 그 계정과 리전의 모든 Session Manager 세션에 적용된다. 그 설정을 맡은 사람에게 묻고, 끝나면 되돌린다 |

관리용 셸의 자격 증명에는 다음 작업이 필요하다.

- `ssm:SendCommand`, `ssm:GetCommandInvocation`, `ssm:DescribeInstanceInformation`(`dfr-run`과 클론의 호스트 단계)
- `ec2:DescribeSecurityGroups`, `ec2:DescribeNetworkInterfaces`, `ec2:CreateSecurityGroup`, `ec2:CreateTags`(그룹의 Name 태그), `ec2:AuthorizeSecurityGroupIngress`, 해체에는 `ec2:DeleteSecurityGroup`
- `rds:RestoreDBClusterToPointInTime`, `rds:CreateDBInstance`, `rds:ModifyDBCluster`, `rds:AddTagsToResource`, `rds:DescribeDBClusters`, `rds:DescribeDBInstances`(RDS 타깃이면 `rds:RestoreDBInstanceToPointInTime`, `rds:ModifyDBInstance`)
- MySQL이면 `rds:DescribeDBClusterParameterGroups`, `rds:DescribeDBClusterParameters`, `rds:CreateDBClusterParameterGroup`, `rds:ModifyDBClusterParameterGroup`, 해체에는 `rds:DeleteDBClusterParameterGroup`(RDS for MySQL이면 `DBParameterGroup`에 대한 같은 작업)
- `secretsmanager:CreateSecret`, `secretsmanager:TagResource`, `kms:DescribeKey`: RDS가 클론의 관리형 시크릿을 만들 때 호출한 사람에게 이 권한을 요구한다(준비 스크립트도 `kms:DescribeKey`로 Kinesis 스트림의 키를 읽는다)
- 원래 클러스터를 직접 만든 키(고객 관리형 KMS 키)로 암호화했다면 그 키에 `kms:CreateGrant`. RDS를 거칠 때만(조건 `kms:ViaService` = `rds.<region>.amazonaws.com`), AWS 리소스를 위해서만(`kms:GrantIsForAWSResource`) 준다. RDS가 그 키로 클론을 복원할 때 호출한 사람에게 이 권한을 요구한다
- CDC 역할(`dfr-dsql-cdc*`)에 `iam:GetRole`, `iam:CreateRole`, `iam:UpdateAssumeRolePolicy`, `iam:GetRolePolicy`, `iam:PutRolePolicy`, 호스트의 인스턴스 역할에 `iam:GetRolePolicy`, `iam:PutRolePolicy`, 해체에는 CDC 역할에 `iam:ListRolePolicies`, `iam:ListAttachedRolePolicies`, `iam:DeleteRolePolicy`, `iam:DeleteRole`, 호스트 역할에 `iam:DeleteRolePolicy`
- `iam:PassRole`, 조건 `iam:PassedToService`: CDC 역할(`dfr-dsql-cdc*`)에는 `dsql.amazonaws.com`(그 역할의 신뢰 정책에 적힌 서비스), Enhanced Monitoring을 쓰는 Aurora 원본이면 그 모니터링 역할에 `monitoring.rds.amazonaws.com`(클론의 인스턴스가 같은 역할을 받는다)
- Kinesis 스트림(그 ARN)에 `kinesis:DescribeStreamSummary`, `kinesis:CreateStream`, `kinesis:UpdateMaxRecordSize`, `kinesis:IncreaseStreamRetentionPeriod`, `kinesis:StartStreamEncryption`, 해체에는 `kinesis:DeleteStream`과 `kinesis:DescribeStream`(삭제 대기)
- `dsql:CreateStream`, `dsql:GetStream`, `dsql:ListStreams`, `dsql:DeleteStream`
- CloudFormation 방식을 쓸 때만, 준비 스택(`dfr-setup-*`)에 `cloudformation:CreateChangeSet`, `cloudformation:DescribeChangeSet`, `cloudformation:ExecuteChangeSet`, `cloudformation:DescribeStacks`(`aws cloudformation deploy`가 부르는 것), `cloudformation:DescribeStackEvents`(배포가 실패한 이유를 볼 때). 해체에는 준비 스택을 찾느라 `cloudformation:DescribeStacks`와 `cloudformation:DeleteStack`이 필요하다
- 클론까지 지우는 해체(롤백하지 않았을 때): `rds:ModifyDBCluster`, `rds:DeleteDBInstance`, `rds:DeleteDBCluster`, `rds:CreateDBClusterSnapshot`(마지막 스냅숏. RDS 타깃이면 `rds:ModifyDBInstance`, `rds:DeleteDBInstance`, `rds:CreateDBSnapshot`)

지금 있는 데이터베이스(`target.existing`)라면 접근 스크립트와 그 해체의 AWS 부분에 필요한 권한은 더 적다. 데이터베이스에 `rds:Create*`, `rds:Modify*`, `rds:Delete*`는 필요 없고(데이터베이스에서 아무것도 바꾸지 않는다) 클론의 권한도 필요 없다. 접근 스크립트에는 `rds:DescribeDBClusters`와 `rds:DescribeDBInstances`, 설정한 시크릿에 `secretsmanager:DescribeSecret`, `kms:DescribeKey`, `ec2:DescribeSecurityGroupRules`, 그리고 데이터베이스의 VPC에서 `ec2:AuthorizeSecurityGroupIngress`와 `ec2:CreateTags`(태그를 단 규칙 하나)가 필요하다. 해체에는 접근 스크립트가 기록한 규칙에 `ec2:RevokeSecurityGroupIngress`가 필요하다. 그 밖에는 위의 `ssm:`와 호스트 역할의 권한, 그리고 스트림, CDC 역할, 호스트 정책에 대한 준비와 해체의 권한이다. `dfr setup admin-policy --step access`가 접근 스크립트의 정책을 출력한다.

위 권한은 위에 적은 리소스로 범위를 좁힌다. 서비스 전체 와일드카드는 주지 않는다(Scope these permissions to the resources above; do not grant service-wide wildcards.) 호스트에서 `dfr setup admin-policy`를 실행하면 이 권한을 이 배포의 IAM 정책 하나로 출력한다. 리소스는 모두 설정에서 읽은 이름이다. 출력만 하고 적용하지 않으니 IAM 담당 팀에 넘긴다(runbook, The admin shell's policy).

### 명령을 실행하는 곳 (Where each command runs)

| 표시 | 머신 | 셸 |
|---|---|---|
| **[admin shell]** | 관리용 셸: AWS CloudShell 또는 작업 PC(관리자 AWS 자격 증명) | CloudShell은 bash, Mac이면 흔히 zsh |
| **[host]** | 복제기 호스트(EC2. Session Manager 또는 SSH) | bash. Session Manager는 `sh`로 시작하므로 먼저 `bash`를 입력한다 |

도구의 화면도 같은 표시를 쓴다. 다른 머신에서 실행할 명령에는 그 머신의 `[host]`나 `[admin shell]` 표시가 앞에 붙는다. 화면이 인용하는 절(`(getting started, Create the clone)`)은 복제기를 설치한 뒤 호스트에서도 볼 수 있다. `dfr help 'Create the clone'`이 함께 설치된 가이드에서 그 절을 보여 주고, runbook의 문자나 코드(`dfr help m`, `dfr help no_clone`)도 된다. 한국어 제목(`클론 만들기`)을 주면 한국어 가이드의 절을 보여 준다.

**새 관리용 셸.** 도구 `dfr-fetch`와 `dfr-run`은 `~/dfr-setup`에 있고, 이 디렉터리는 한 머신의 것이며 CloudShell에서는 한 리전의 것이다. CloudShell은 리전마다 `$HOME`을 따로 두고, 그 리전에서 120일 동안 세션이 없으면 지운다. CloudShell VPC 환경은 `$HOME`에 아무것도 남기지 않으므로 dfr에는 쓰지 않는다. 다른 PC에서, 동료가, 또는 다른 리전의 CloudShell에서 할 때는 호스트에서 `dfr setup tools`를 실행하고 그것이 출력하는 블록을 그곳에 붙여 넣는다. 블록은 도구를 쓰기만 하고 아무것도 만들지 않는다. 호스트에서 입력한 `dfr setup clone`, `dfr setup stream`, `dfr setup teardown`(`target.existing`이면 `dfr setup access`도)은 먼저 도구를 쓰고 그다음 그 단계를 실행하는 블록을 출력한다(`./dfr-run clone` 등. 스크립트를 받아 보여 주고 묻는다). `dfr`만 실행한 화면과 호스트 부분이 끝난 화면은 그 단계가 관리용 셸에서 실행될 때 `More: on this host, dfr setup tools` 줄로 끝난다. 이 명령은 관리용 셸이 아니라 호스트에서 입력한다.

**리허설의 명령.** 호스트에서 명령 앞에 `dfr --config NAME`을 붙이면(이름이 맨 앞: `dfr --config rehearsal status`) 서비스 파일 옆의 리허설 파일 `/etc/dsql-fallback-replicator/NAME.yaml`로 그 명령을 실행한다. 이 파일은 `dfr configure --rehearsal NAME`이 쓰며, 그 화면은 명령을 이 형태로 출력한다. 이 가이드의 다른 명령은 모두 서비스의 것이다(runbook, Rehearsal before the cut over).

명령을 안전하게 복사하는 법:

- 블록은 하나씩 복사한다. 블록에 heredoc이 없으므로 붙여 넣은 줄 앞에 공백이 더 붙어도 문제없다. 도구가 출력하는 명령은 모두 따로 줄을 차지하고 폭이 76칸을 넘지 않으므로 그대로 붙여 넣으면 된다.
- 입력을 받는 명령(비밀번호, `Type ...` 질문, `psql` 비밀번호)은 따로 한 줄로 실행한다. 다음 줄과 함께 붙여 넣으면 그 줄을 입력으로 받는다.
- zsh에서는 변수 뒤에 `:`가 오면 `${VAR}`로 쓴다(`${A}:secret`). `$A:s...`는 zsh 수식어로 읽혀 값이 망가진다.

### 채워 둘 값

`dfr configure`(2단계)가 아래 값을 묻고, 나머지는 스스로 찾는다. 리전과 계정은 호스트에서, 클론의 엔드포인트는 원래 클러스터의 엔드포인트에서, CDC 스트림은 Kinesis 스트림으로 찾는다. 운영자가 직접 입력하는 값은 이것뿐이고, 그 뒤의 명령은 모두 값이 채워진 채로 출력된다. 미리 준비해 둔다.

| 값 | 예 | 어디서 얻는가 |
|---|---|---|
| DSQL 클러스터 ID | `exampleclusterid0123456789` | DSQL 콘솔 또는 `aws dsql list-clusters` |
| 원래 클러스터의 writer 엔드포인트 | `app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com` | RDS 콘솔(연결) 또는 `aws rds describe-db-clusters --query "DBClusters[].Endpoint"` |
| `target.existing`이면: 그 데이터베이스의 writer 엔드포인트와 그 계정의 시크릿 | `app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com`, `arn:aws:secretsmanager:…:secret:dfr-run-…` | 클러스터의 writer 엔드포인트나 RDS 인스턴스의 엔드포인트(위와 같다), 그리고 데이터베이스 소유자가 만드는 전용 계정의 시크릿(`dfr setup sql`이 그 문장을 출력한다. [Database accounts](runbook.md#database-accounts)). 마스터 사용자의 것이 아니다 |
| admin 사용자 시크릿 | `arn:aws:secretsmanager:…:secret:rds!cluster-…` | 원래 클러스터의 **마스터 자격 증명 ARN**(RDS 콘솔, 구성). 시크릿이 없으면 runbook의 [Database accounts](runbook.md#database-accounts)에 다른 방법이 있다 |
| 복제할 스키마 | `app` | 타깃에 같은 테이블이 있는 DSQL 스키마(MySQL은 database) |
| SNS 토픽(선택) | `arn:aws:sns:…:dfr-notices` | 알림을 보낼 토픽: 롤백해도 안전한 상태가 끝나거나 시작될 때, 그리고 복제가 멈출 때. 비워 두면 아무도 알림을 받지 않는다 |

---

## 파트 B. 준비 (cut over 며칠 전)

### 1단계. 호스트에 설치 (Install on the host) [host]

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

받은 체크아웃은 기본 브랜치의 최신 커밋이다. 저장소에 릴리스 태그가 생기면 릴리스를 고정하는 방법(`git clone --branch vX.Y.Z`)은 runbook의 [Upgrading the replicator](runbook.md#j-upgrading-the-replicator)에 있다. 받은 뒤 설치한다.

```bash
sudo sh ~/dfr/deploy/install.sh
```

`install.sh`는 python3.11이 없으면 설치하고, 서비스 사용자 `dfr`을 만들고, 복제기와 의존성(버전과 해시로 고정)을 `/opt/dsql-fallback-replicator`에 설치하고, `dfr` 명령, systemd 유닛, 그리고 이 가이드와 영어판, runbook을 `/opt/dsql-fallback-replicator/docs`에 설치한다(`dfr --help`가 마지막 줄에 그 디렉터리를 알려 준다). 마지막으로 `dfr shell target`이 쓰는 psql을 설치한다(`postgresql17` 패키지, 17이 없으면 `postgresql16`). 타깃이 Aurora MySQL이면 `--with-mysql-client`를 붙여 MariaDB 클라이언트(`mariadb1011`)도 설치한다. `--no-sql-clients`는 둘 다 설치하지 않는다. 아무것도 시작하지 않는다. 호스트의 모든 명령은 `dfr`로 실행한다. `dfr`은 서비스의 설정 파일, 상태 디렉터리, 환경 파일로 복제기를 `dfr` 사용자로 실행하고, root의 파일을 쓰거나 systemd를 다루는 명령(`dfr configure`, `dfr config set KEY=VALUE`, `dfr start`, `dfr stop`, `dfr teardown`)과 저널을 읽는 `dfr logs`는 sudo로 실행한다.

**확인**: 패키지를 설치하는 단계마다 한 줄을 출력하고, 그다음 판정과 다음 단계를 출력한다.

```
installing the replicator and its dependencies (pip)
installing psql (dnf)
installed: dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)

next: write the configuration (getting started, Write the configuration):
    dfr configure
```

**실패하면**: 실패한 단계는 `install.sh stopped at <step>: <why>; nothing was started`를 출력하고, 이어서 `next:`에 고칠 것(있으면)과 다시 실행할 명령을 보여 준다. 거부하면 실행할 명령을 알려 준다. dnf가 SQL 클라이언트를 설치하지 못하면 나중에 실행할 `sudo dnf install` 명령과 함께 경고만 한다. `git clone`이나 `pip`이 연결하지 못하면 호스트가 github.com과 PyPI(또는 사용하는 미러)로 나가는 HTTPS가 필요하다. 그럴 수 없으면 다른 곳에서 만든 묶음으로 설치한다([runbook (a)](runbook.md#a-infrastructure)). 나중에 `dfr: command not found`가 나오면 `/usr/local/bin`이 PATH에 없는 것이니 `/usr/local/bin/dfr`로 실행한다.

### 2단계. 설정 작성 (Write the configuration) [host]

```bash
dfr configure
```

위의 값을 하나씩 묻는다. 대괄호 안이 기본값이고 Enter를 누르면 그 값을 쓴다. 묻는 것은 타깃 엔진, 리전과 계정(호스트에서 읽음), DSQL 클러스터 ID, Kinesis 스트림 이름(`dfr-cdc`), 원래 클러스터의 writer 엔드포인트, 클론 이름(`<원래>-fallback`), PostgreSQL이면 테이블이 있는 database, 타깃 비밀번호를 얻는 곳, 복제할 스키마, SNS 토픽이다. 그다음 쓸 파일(소유자 root, 그룹 dfr, 모드 0640)을 값마다 한 줄씩 보여 주고 `yes`를 입력하라고 묻는다. 그때에야 `/etc/dsql-fallback-replicator/config.yaml`을 쓰고, 이미 있는 파일 위에는 절대 쓰지 않는다. 이 파일 말고는 아무것도 만들지 않는다. AWS 리소스는 다음 단계에서 관리용 셸이 만든다. `no`를 입력하면 쓰지 않고 끝나고, 다른 답(빈 줄, `y`, 오타)은 다시 묻는다. 한 번 잘못 입력해도 답을 처음부터 다시 하지 않아도 된다.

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

- 마지막 줄들은 3단계에서 관리용 셸이 쓸 블록이다. 호스트의 인스턴스 ID와 리전이 채워져 있다. 출력을 남겨 둔다.
- 도구가 복사하라고 출력하는 두 줄 이상의 블록은 호스트에서든 관리용 셸의 스크립트와 도구에서든 `-- copy from here: <n> lines`와 `-- to here` 사이에 있다. 두 구분 줄 사이의 줄들을 복사한다(구분 줄을 잘못 함께 붙여 넣어도 해가 없다). 묻는 명령(단어나 비밀번호를 묻는 명령, 페이저, SQL 세션)은 늘 그 블록의 마지막 줄이고, 그 뒤의 명령은 `then:` 아래의 다른 블록이다. 한 블록씩 붙여 넣고, 답한 뒤 다음 블록을 붙여 넣는다. 터미널에서는 명령이 굵게 보이고, `next:`, `then:`, 머신 태그, 표시와 결과(호스트에서는 첫 줄의 결과, 스크립트에서는 `not done`이나 `not ready`)가 색으로 보인다(`NO_COLOR=1`이나 `TERM=dumb`이면, 호스트의 `dfr`에서는 `--no-color`로도 색이 없고, `TERM=dumb`이면 기다리는 동안 제자리에서 바뀌는 줄도 없다). Session Manager는 `NO_COLOR`를 넘겨주지 않으므로 셸마다 설정하거나 `--no-color`를 주고, 밝은 배경에서 밝은 굵은 글자가 잘 읽히지 않으면 Terminal의 "Use bright colors for bold text"(iTerm2는 "Brighten bold text")를 끄거나 `NO_COLOR=1`을 설정한다.
- 비밀번호를 환경 파일에서 읽기로 했으면(답 2) 비밀번호를 보이지 않게 두 번 묻고, 설정과 함께 서비스의 환경 파일에 쓴다.
- 타깃이 Aurora MySQL인데 mysql 클라이언트가 없으면 `·` 참고로 `dfr shell target`의 클라이언트를 설치하는 `sudo dnf install -y mariadb1011`을 알려 준다(`install.sh --with-mysql-client`가 설치한다).
- 설정이 이미 설치된 호스트에서는 설치된 값을 기본값으로 묻고, 바뀐 답을 `config.d/90-local.yaml`의 변경으로 보여 준 뒤(dfr config set과 같다) `yes`를 입력하면 쓴다. `config.yaml`은 그대로 둔다.
- fallback을 해체한 호스트에서는 먼저 `config.yaml`과 `config.d`를 옮겨 둔다(파트 F의 4). 그러지 않으면 `dfr configure`가 이전 설정을 편집한다.

파일에 담기는 것과, 양쪽 DB에 아무것도 만들 필요가 없는 이유:

- **DSQL**: 복제기는 `admin` 역할로 접속한다(`source.database_role: admin`). 카나리 테이블(스키마 `dfr`)은 init이 직접 만든다.
- **타깃**: 계정 하나로 모든 일을 한다. admin 사용자이고, 비밀번호는 그 Secrets Manager 시크릿에서 읽는다. 지금은 원래 클러스터의 시크릿을 쓴다. 클론이 admin 사용자를 물려받기 때문이다. cut over 당일에는 설정한 시크릿이 RDS 관리 시크릿(`rds!…`, 원래 클러스터의 것이 그렇다)일 때 클론에 자기 시크릿이 생긴다(5단계). RDS가 원래 클러스터의 시크릿을 7일마다 교체하는데, 그때 바뀌는 것은 원래 클러스터의 비밀번호뿐이기 때문이다.
- `source.cdc_stream_id`는 적지 않는다. init이 Kinesis 스트림으로 들어가는 CDC 스트림을 찾는다(둘 다 3단계가 만든다).
- 최소 권한 전용 계정을 쓰려면 runbook의 [Database accounts](runbook.md#database-accounts)를 본다(`dfr setup sql`이 출력한다).
- 나머지 설정은 모두 기본값이 있다. `dfr configure --example`이 설명과 함께 모두 보여 준다. 나중에 값을 바꿀 때는 파일을 고치지 않고 `dfr config set KEY=VALUE`를 쓴다(목록의 항목은 `KEY+=ITEM`과 `KEY-=ITEM`, 바꾼 것을 빼려면 `KEY=`). 바뀔 내용을 보여 주고 물은 뒤, 되돌리는 명령을 출력한다. `dfr config KEY`는 값과 그 값을 정한 파일을 보여 준다(runbook, Configuration files (config.d)).

**지금 있는 데이터베이스에 쓸 때**(`target.existing`, [runbook, Using an existing database](runbook.md#using-an-existing-database)): configure는 먼저 `Where does the replicator write?`(복제기가 어디에 쓰는가)를 묻는다. 2(지금 있는 데이터베이스를 그대로, 클론 없이)를 답하거나, 그 writer 엔드포인트를 처음부터 준다: `dfr configure --target-host app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com`. 그러면 클론 이름은 묻지 않는다. `Does <id> hold what DSQL held at the cut over?`(cut over 때 DSQL이 가진 것을 그 데이터베이스가 가지고 있는가)를 묻고(1, 아니다: 첫 적재가 DSQL에서 모든 테이블을 복사한다. 2, 그렇다: 복제가 cut over 시각부터 시작하며, 그 시각을 묻는다), 복제기가 그 데이터베이스에서 쓸 계정을 묻는다. 다른 사람도 쓰는 데이터베이스라면 전용 계정이 낫다(`dfr setup sql`이 그 권한을 출력한다). `target.clone_of` 대신 `target.existing`과 `target.host`를 쓴다.

```
$ dfr configure --target-host app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
Answers in [brackets] are the defaults: press Enter to take them.
…
· the target: app, a database that exists now (--target-host; no clone)
Does app hold what DSQL held at the cut over?
  1) no: the first load copies every table from DSQL (snapshot)
  2) yes, unchanged since the cut over (the original itself, for example):
     replication starts at that time (declared)
Type 1 or 2 [1]: 1
…
  target.host
    app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
  target.existing                app
…
  baseline.mode                  snapshot
…
```

**확인**: 파일과 함께 `✓ configuration written:`이 나오고, `dfr config`(읽기만 한다)가 `config OK`를 보여 준다.

**실패하면**: `config invalid:` 뒤에 문제마다 그 설정과 할 일이 나온다. 아무것도 쓰지 않았다. 설정 파일에서 `permission denied`가 나오면 파일이 root:dfr 0640인지, 명령을 `dfr`로 실행했는지 확인한다. `configure cannot write yet: config.d holds values dfr wrote before`(종료 코드 2, 아무것도 묻기 전, 아무것도 쓰지 않음)가 나오면 출력된 명령으로 그 파일들을 옮긴 뒤(`config.d`에 직접 둔 파일은 그대로 남고 미리보기에 나온다) `dfr configure`를 다시 실행한다. 아직 fallback을 실행하는 호스트에서 `config.yaml`을 실수로 옮기거나 지웠다면 대신 그 파일을 되돌려 놓는다. 그 `config.d`는 그 파일의 것이다.

```
error: configure cannot write yet: config.d holds values dfr wrote before
  why: this file applies over a new config.yaml:
       50-clone.yaml (written by dfr setup clone on 2026-11-20 05:02 UTC)
         sets target.host and baseline.cutover_at

  next: move that file aside, then configure again:
  -- copy from here: 4 lines -----------------------------------------------
    D=/etc/dsql-fallback-replicator/set-aside-$(date -u +%Y%m%d-%H%M)
    sudo mkdir "$D"
    sudo mv /etc/dsql-fallback-replicator/config.d/50-clone.yaml "$D"/
    dfr configure
  -- to here ---------------------------------------------------------------
  next: or, if /etc/dsql-fallback-replicator/config.yaml was moved or
        deleted by mistake, put it back: config.d goes with it
```

### 3단계. AWS 리소스 만들기 (Create the AWS resources) [admin shell]

`dfr setup`이 출력하는 준비 스크립트에는 관리자 AWS 권한이 필요하고, 호스트에는 일부러 그 권한을 주지 않았다. 그래서 관리용 셸에서 실행한다. 이 스크립트는 AWS 쪽만 준비한다(스트림, 역할, 정책). 클론은 cut over 당일에 만든다(5단계). 관리용 셸은 스크립트를 호스트에서 직접 받는다. 아래 블록은 Session Manager로 호스트에서 `dfr setup`을 실행해 그 출력을 `dfr-prepare.sh`로 저장하고(호스트의 인스턴스 역할 이름은 호스트에서 읽어 이미 들어 있다), 그것으로 `~/dfr-setup/dfr-fetch`와 `~/dfr-setup/dfr-run`을 쓴 뒤 `./dfr-run prepare --local`로 실행한다. `dfr configure`가 끝날 때 인스턴스 ID와 리전을 채워 이 블록을 출력했으니 거기서 복사한다(호스트에서 `dfr setup`을 입력해도 스크립트 대신 이 블록이 나온다). 이 가이드는 호스트보다 새 버전일 수 있으니 여기서 복사하지 않는다.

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

블록은 첫 실패에서 멈추고, 온전히 받은 스크립트만 실행한다. Session Manager가 명령을 거부하면(예: 토큰 만료) 그 오류와 `nothing ran: no whole script came from the host`만 보인다. 두 번째 `get-command-invocation`은 `dfr setup`이 성공하면 아무것도 출력하지 않고, 실패하면 그 오류를 보여 준다(예: 설정 오류. 호스트에서 고친 뒤 블록을 다시 붙여 넣는다). 호스트는 스크립트를 압축해서 보낸다(`--packed`: gzip 다음 base64. 블록이 `base64 --decode`와 `gunzip`으로 푼다). 그래서 Session Manager의 24,000자가 스크립트 길이를 제한하지 않는다. `gunzip`이 없는 셸에서는 먼저 `gunzip is missing: install gzip`이 나온다. 스크립트는 오류 없이 풀리고 마지막 줄이 `dfr-end`로 끝나야 온전히 받은 것이다. 그렇지 않으면(오류로 비었거나 중간에 잘렸거나 손상됐으면) 아무것도 저장하지 않고 실행하지 않으며, 블록이 같은 줄을 출력한다. 위에 오류 없이 `nothing ran:` 줄만 나오면 호스트가 제때 끝내지 못했거나(예: 호스트의 SSM 에이전트가 100초쯤 안에 답하지 않았다), 출력이 중간에 잘렸거나, 이 셸이 풀지 못한 것이다(`command -v gunzip`과 `base64 --decode < /dev/null`로 확인한다). 고친 뒤 블록을 다시 붙여 넣는다. 블록과 함께 오는 `./dfr-fetch`와 `./dfr-run`은 어느 쪽인지 말해 준다. 호스트를 기다리는 동안 터미널에 `◌ asking i-0abc1234def567890 for dfr-clone.sh, up to 1m 40s`가 보이고, 받지 못한 스크립트는 호스트의 상태로 말한다(아래 표). 블록을 실수로 복제기 호스트에 붙여 넣으면 거기서는 아무것도 실행하지 않고 `this is the replicator host: paste the block in the admin shell`, 그다음 `nothing ran:`을 출력한다. `aws dsql create-stream`이 없는 AWS CLI(DSQL CDC 명령보다 오래된 버전)나 AWS CLI가 없는 셸은 호스트에 묻기 전에 알려 준다. `this shell has no aws dsql create-stream:`과 `install or update the AWS CLI v2, then paste the block again`, 그다음 `nothing ran:`이 나온다(블록은 `--generate-cli-skeleton`으로 CLI에 묻는다. 요청을 보내지 않고 자격 증명도 필요 없다). CDC 스트림과 해체의 블록도 묻고, 클론의 블록은 `aws dsql`을 부르지 않는다. 이 가이드보다 오래된 호스트는 `error: unrecognized arguments: --packed`로 답한다. 호스트가 직접 출력한 블록을 복사하거나 호스트를 업그레이드한다([runbook (j)](runbook.md#j-upgrading-the-replicator)). 블록의 마지막 `if`는 이후의 모든 스크립트를 받고 실행하는 `dfr-fetch`와 `dfr-run`만 쓰고 다른 것은 하지 않는다. 그다음 `dfr-run`이 스크립트의 첫 줄들, 쓸 값, 만들 것을 보여 주고 묻는다. 각 부분은 빈 줄 하나로 나뉘고, 첫 부분도 붙여 넣은 블록과 빈 줄로 떨어진다.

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

`NAME=value` 줄은 그대로 `./dfr-run` 앞에 붙여 넣어 다른 값으로 실행할 수 있다. 공백이나 셸이 읽는 문자가 있는 값은 작은따옴표 안에 있다. 터미널에서는 값 제목이 굵게 보이고, 값은 누구의 값인지를 보여 준다. 스크립트의 값은 청록색, 직접 정한 값(`(set by you)`)은 노란색, 아직 채울 `<placeholder>`는 빨간색이다. 스크립트에서 바로 위의 주석이 빈 값의 뜻을 말하는 빈 값(`CDC_ROLE=''`, `DELETE_FAILED=''`, 클론 전 해체의 `CDC_STREAM=''`)은 스크립트의 값이라 청록색이다.

관리용 셸은 복제기 호스트가 만든 스크립트를 관리자 권한으로 실행한다. 그래서 호스트의 root를 가진 사람이 그 스크립트가 하는 일을 정한다. 스크립트를 실행하기 전에 읽으려면 실행하지 않고 받아서 읽은 뒤 받은 그 사본을 실행한다. `cd ~/dfr-setup && ./dfr-fetch clone`으로 받고, `~/dfr-setup/dfr-clone.sh`를 읽은 뒤 `cd ~/dfr-setup && ./dfr-run clone --local`을 실행한다(`stream`과 `teardown`도 같다). 부트스트랩 블록의 마지막 `if`는 `dfr-prepare.sh`를 바로 실행한다(`dfr-fetch`와 `dfr-run`을 쓴다). 그것도 먼저 읽으려면 블록을 첫 번째 `fi`까지만 붙여 넣고 `~/dfr-setup/dfr-prepare.sh`를 읽은 뒤 블록의 나머지(`if grep`부터)를 붙여 넣는다.

스크립트 전체를 먼저 읽으려면 질문에서 Enter를 누른다. 아무것도 실행하지 않고, 받아 둔 사본과 그것을 실행하는 명령을 알려 준다. `~/dfr-setup/dfr-prepare.sh`를 읽은 뒤 `cd ~/dfr-setup && ./dfr-run prepare --local`을 실행한다. `yes`를 입력하면 `~/dfr-setup`에서 실행하고(정책 파일을 그 디렉터리에 쓴다), 출력을 `prepare.log`에 남기고 종료 상태를 그대로 돌려준다. 단계마다 한 줄을 출력하고(실행 줄에 `VERBOSE=yes`를 주면 AWS 호출도 하나하나 보여 준다), 다음을 만들거나 맞춘다.

| 스크립트 단계 | 만드는 것 |
|---|---|
| 맨 먼저 | `~/dfr-setup/dfr-fetch`와 `~/dfr-setup/dfr-run`을 다시 쓴다. AWS를 호출하기 전이다 |
| 1 | Kinesis 스트림: 온디맨드, 레코드 최대 10 MiB, 보관 168시간, 암호화 |
| 2 | DSQL이 그 스트림에 쓸 때 쓰는 IAM 역할(`dfr-dsql-cdc-<h8>`, 또는 그 스트림의 기존 CDC 스트림이 쓰는 역할) |
| 3 | CDC 스트림. `ACTIVE`가 될 때까지 최대 10분 기다리고, IAM이 역할을 DSQL에 전하는 동안은 최대 3분 다시 시도한다 |
| 4 | 호스트 인스턴스 역할의 기본 정책(최소 권한) `dsql-fallback-replicator-<h8>`: Kinesis, DSQL, CloudWatch 지표(고객 관리형 키면 `kms:Decrypt`) |
| 5 (MySQL) | 클론의 클러스터 파라미터 그룹 `dfr-<h8>`: 원래 클러스터가 직접 바꾼 설정(binlog와 GTID 설정은 빼고), 그다음 binlog 끔과 더 큰 패킷 |
| (끝) | 클론은 만들지 않는다. cut over 당일에 클론 스크립트가 만든다(5단계) |

`<h8>`은 Kinesis 스트림의 ARN에서 얻은 값이라 배포마다 이름이 다르다. 이전 버전이 만든 `dfr-dsql-cdc`, `dsql-fallback-replicator`, `dfr-fallback-target`이 있으면 스크립트는 그것을 계속 쓴다.

**확인**: 번호가 있는 단계마다 `✓` 줄이 나오고, 마지막 줄들은 다음과 같다.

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

`preparation done`은 모든 단계가 끝났을 때만 나온다. cut over 때까지 CDC 스트림을 `ACTIVE`로 둔다. 그때부터의 모든 변경이 그 안에 있다.

**실패하면**: 0이 아닌 상태로 끝나고, 마지막 줄들이 할 일, 다시 실행하는 명령, 멈춘 곳을 알려 준다. 다음은 이 셸의 AWS 자격 증명이 만료된 경우다.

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

`next:` 줄이 말하는 것을 하고 다시 실행한다(스크립트를 다시 받아 보여 주고 묻는다). 다시 실행해도 안전하다. `next: fill in REPLICATOR_ROLE on the run line`이 나오면 실행 줄의 `./dfr-run` 앞에 `REPLICATOR_ROLE='<replicator-instance-role>'`이 있다. 따옴표 안에 인스턴스 역할 이름을 넣는다(`cd ~/dfr-setup && REPLICATOR_ROLE='<role>' ./dfr-run prepare`). 그대로 실행하면 같은 곳에서 다시 멈춘다. `✗ could not ask AWS about <name>`은 AWS가 답하지 못한 것이다(자격 증명 만료, `AccessDenied`, 스로틀링). AWS의 답이 그 아래에 있다. `the CDC stream <id> is still CREATING after <time>: nothing failed`가 나오면 다시 실행한다. 다시 기다린다. Ctrl-C는 어느 단계에서든 멈추고, 그때 마지막 줄들은 `stopped (Ctrl-C)`와 멈춘 곳을 말한다. 기다리는 중에 멈춰도 안전하고, 다시 실행하면 그 자리부터 이어 간다. `dsql`에서 `aws: error: argument operation: Invalid choice`가 나오면(블록이 CLI에 묻지 않은 셸에서 `./dfr-run`으로 실행한 스크립트) AWS CLI를 업데이트한다. `create-stream`에서 `AccessDenied`가 나오면 관리용 셸에 `dsql:CreateStream`과 CDC 역할에 대한 `iam:PassRole`이 필요하다. `next: set this shell's clock right (it reads 09:41 UTC), then run it again`이 나오면 이 셸의 시계가 5분 넘게 틀려서 AWS가 호출을 거부한 것이다(그 답에 `Signature expired`나 `Signature not yet current`가 있다). 시계를 맞추는 방법은 아래 표에 있다. 실행할 때마다 출력이 `prepare.log`(`clone.log` 등)에 더해지고, 그 앞에 실행과 시각을 밝히는 줄이 붙는다(`# ./dfr-run prepare, 2026-12-11 09:41 UTC`).

블록이, 그리고 나중에 `./dfr-run`이나 `./dfr-fetch`가 스크립트 대신 출력할 수 있는 것:

| 보이는 것 | 뜻과 조치 |
|---|---|
| 위에 오류 없이 `nothing ran: no whole script came from the host`(`./dfr-run`이나 `./dfr-fetch`에서는 `<name> came incomplete: nothing saved`) | 호스트의 출력이 중간에 잘린 것이다. 블록이면 호스트가 제때 끝내지 못했거나 이 셸이 풀지 못한 것일 수도 있다(`command -v gunzip`과 `base64 --decode < /dev/null`로 확인한다). 고친 뒤 블록을 다시 붙여 넣거나 명령을 다시 실행한다(`./dfr-run`: `next: run it again:`) |
| `<name> came incomplete: nothing saved; the host's error is above`(`./dfr-run`이나 `./dfr-fetch`에서) | 호스트가 거부했다(예: 설정 오류). 그 오류의 `next:`대로 호스트에서 고친 뒤 명령을 다시 실행한다. 고치기 전에 다시 실행하면 똑같이 실패하므로 `run it again`은 따르지 않는다 |
| `no answer from i-… in 1m 40s: its SSM agent is not online,`과 `or the host is stopped (Session Manager: Pending): nothing saved`(`./dfr-fetch`나 `./dfr-run`에서) | 호스트가 명령을 받지 않았다. 호스트를 시작하거나 SSM 에이전트를 되살린 뒤(`aws ssm describe-instance-information`이 온라인 호스트를 보여 준다) 다시 실행한다(`next: run it again once the host answers:`). `Delayed`와 `Undeliverable`도 같다 |
| `i-… did not finish dfr-clone.sh in 1m 40s`와 `(Session Manager: InProgress): nothing saved` | 호스트가 바쁘거나 느린 것이다. 스크립트에는 문제가 없다. 1분쯤 뒤에 다시 실행한다(`next: run it again once it finishes:`) |
| `AWS refused the call (this shell's clock is off): nothing was fetched`(`./dfr-fetch`나 `./dfr-run`에서), 또는 `next: set this shell's clock right (it reads 09:41 UTC), then run it again`(그 위 AWS의 답에 `Signature expired`나 `Signature not yet current`) | 이 셸의 시계가 5분 넘게 틀려서 AWS가 서명한 호출을 모두 거부한다. `date -u`를 실제 시각과 비교하고 시계를 맞춘 뒤(WSL2: `sudo hwclock -s`, macOS: `sudo sntp -sS time.apple.com`, Linux: `sudo chronyc makestep` 또는 `sudo timedatectl set-ntp true`) 다시 실행한다. 멈춘 곳부터 이어 간다 |
| `this is the replicator host: paste the block in the admin shell` 다음에 `nothing ran:` | 블록을 복제기 호스트에 붙여 넣은 것이다. 관리용 셸(AWS CloudShell, 또는 AWS 자격 증명이 있는 PC)에 붙여 넣는다. 호스트에서는 아무것도 실행하지 않았다 |
| `this shell has no aws dsql create-stream:`과 `install or update the AWS CLI v2, then paste the block again` 다음에 `nothing ran:` | 이 셸의 AWS CLI가 준비, CDC 스트림, 해체가 부르는 DSQL CDC 명령보다 오래된 버전이거나 AWS CLI가 없다. AWS CLI v2를 설치하거나 업데이트한 뒤(AWS CLI 사용 설명서의 "Installing or updating to the latest version". `aws --version`이 지금 버전을 보여 준다) 블록을 다시 붙여 넣는다. 호스트에 묻지 않았고 아무것도 실행하지 않았다 |
| `gunzip is missing: install gzip`(`dfr-fetch`에서는 `dfr-fetch needs base64 --decode and gunzip, which this shell lacks`) | 이 셸은 스크립트를 풀지 못한다. gzip을 설치한 뒤(BusyBox의 `base64`는 `--decode`를 받지 않으니 CloudShell이나 다른 셸을 쓴다) 블록을 다시 붙여 넣거나 명령을 다시 실행한다 |
| `error: unrecognized arguments: --packed`(또는 `invalid choice: 'tools'`) 다음에 `nothing ran:` | 호스트가 이 블록보다 오래된 버전이다. 호스트가 직접 출력한 `dfr configure`나 `dfr`의 블록을 복사하거나 호스트를 업그레이드한다([runbook (j)](runbook.md#j-upgrading-the-replicator)). 그 오류의 `next: see its options` 줄은 해당하지 않는다 |
| `the host has no form <form>: nothing saved`(`./dfr-fetch`나 `./dfr-run`에서, 호스트의 `invalid choice: '<form>'` 다음에) 또는 `the host's form <form> is not a script for the admin shell` | form 이름을 잘못 입력했거나, 호스트가 그 form보다 오래된 버전이다(또는 관리용 셸에서 쓰는 form이 아니다). `next:` 아래의 form 중 하나를 실행한다. 새 버전의 form이면 먼저 호스트를 업그레이드한다([runbook (j)](runbook.md#j-upgrading-the-replicator)). 그 위 호스트 오류의 `next: see its options` 줄은 해당하지 않는다 |
| `error: the <form> script is N bytes, too long to come unpacked through Session Manager` | 이 관리용 셸의 도구나 붙여 넣은 블록이 호스트보다 오래된 버전이다. 오류가 출력하는 블록, 곧 호스트의 도구를 쓰는 블록을 붙여 넣는다. 클론, 새 CDC 스트림, 해체이면 그다음 `then:` 아래의 명령을 실행한다. 준비 스크립트이면 오류가 부트스트랩 블록을 출력하고 그 블록이 준비 스크립트를 직접 실행하며, 예전의 도구 블록(`--tools-only`)에는 도구를 쓰는 블록만 출력한다. 전에 받아 둔 사본은 실행하지 않는다. 오래된 도구는 그 아래에 `./dfr-run <form> --local`을 권한다 |

스크립트 대신 CloudFormation을 쓰려면 `dfr setup cloudformation`이 템플릿을 출력한다. 머리말에 배포 명령이 있고, `CreateCdcStream` 출력에 CDC 스트림을 만드는 명령이 있다([runbook (a)](runbook.md#a-infrastructure)). 템플릿은 리소스 이름을 배포에 따라(`<h8>`) 짓는다. 그래서 이전 버전의 템플릿으로 배포한 스택과는 호환되지 않는다. 업데이트하면 기존 CDC 스트림이 쓰는 CDC 역할이 교체된다. 그런 스택은 그대로 두거나, fallback을 해체한 뒤(파트 F) 다시 준비한다.

> [!IMPORTANT]
> 롤백하면 클론이 운영 DB가 된다. 지금 클론의 설정을 원래 클러스터와 비교한다(`time_zone`, `character_set_server`, `sql_mode` 등).
> - MySQL: 스크립트의 5단계가 원래 클러스터가 직접 바꾼 설정을 `dfr-<h8>`에 복사했다. binlog와 GTID 설정은 마이그레이션용이라 뺐다. 그 목록을 확인한다: `aws rds describe-db-cluster-parameters --db-cluster-parameter-group-name dfr-<h8> --source user`. 그 그룹의 `binlog_format`, `max_allowed_packet`, `log_bin_trust_function_creators`는 그대로 둔다.
> - PostgreSQL: 클론은 원래 클러스터의 클러스터 파라미터 그룹을 그대로 쓰므로 할 일이 없다(copy-on-write 클론이 물려받는다). 그 그룹의 `rds.logical_replication`(정방향 CDC용)도 켜진 채로 오고, 원래 클러스터에 복제 슬롯이 있었다면 init이 알려 준다.
> - 둘 다: 클론의 인스턴스는 원래 writer의 인스턴스 클래스와 설정(파라미터 그룹, 인증 기관, 모니터링)을 그대로 받는다.

> [!WARNING]
> 준비하는 날에는 다음을 하지 않는다. 마이그레이션의 정방향 CDC 중지, `./dfr-run clone`, `dfr start`. `dfr start`는 마이그레이션이 끝났는지 묻는다. 준비하는 날의 답은 "아니오"다. 클론 스크립트를 실행하기 전에는 타깃이 없고, 다음 명령은 모두 자격 증명을 읽지 않는다. `dfr start`, `dfr check`, `dfr status`는 "not yet"(아직)이라고 말하며 그 스크립트를 알려 준다(`dfr verify`와 `dfr shell target`은 `no clone yet`이라고 말한다). AWS 준비가 끝나지 않았으면 `dfr`처럼 그 준비를 먼저 알려 준다.

정방향 CDC가 아직 도는 동안 두 번째 클론으로 리허설하면 실제 변경으로 파트 C 전체를 시험할 수 있다([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)). 정방향 CDC가 돌지 않으면 건너뛴다.

### 3b단계. 기존 데이터베이스에 접근 권한 주기 (Grant access to an existing database) [admin shell]

`target.existing`일 때만 한다(복제기가 클론이 아니라 지금 있는 데이터베이스에 쓴다: [runbook, Using an existing database](runbook.md#using-an-existing-database)). 그렇지 않으면 건너뛴다. 이때는 5단계에서 만들 클론이 없고, 대신 접근 스크립트가 호스트에 데이터베이스 접근 권한을 준다. 스크립트는 데이터베이스의 설정을 하나도 바꾸지 않는다. 쓰는 것은 호스트의 타깃 정책과 접근 기록이다. 자세히는, 시크릿이나 IAM이면 호스트의 타깃 정책(데이터베이스의 시크릿과 그 고객 관리형 KMS 키, 또는 `rds-db:connect`)을 쓰고, `INGRESS_GROUP=`으로 데이터베이스 자신의 보안 그룹 하나를 지정했을 때만 태그를 단 인바운드 규칙 하나를 더하며, 호스트에 접근 기록을 남긴다. 데이터베이스를 삭제하거나 멈추거나 수정하지 않고, 보안 그룹을 붙이지 않으며, 주소 범위 규칙도 더하지 않는다. 3단계 다음에 admin shell에서 실행한다: `cd ~/dfr-setup && ./dfr-run access`. 값을 보여 주고, 무엇이든 바꾸기 전에 묻는다.

호스트가 데이터베이스의 포트에 닿지 못하면 스크립트는 필요한 것을 말하고 끝난다. 같은 줄의 `./dfr-run access` 앞에 `INGRESS_GROUP=<security-group-id>`를 붙여 다시 실행하라는 것이다(데이터베이스의 그룹 중 그 데이터베이스만 쓰는 그룹이 꼭 하나이면 그 그룹을 알려 준다).

```
  · the replicator host does not reach app on port 3306 yet
…
access not done; 1 item needs you:
  1. the replicator host does not reach
     app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:3306
     → to let it in on one of app's groups (one rule, tcp 3306 from the
       host's own sg-0ccc3333dddd4444e, tagged dfr:ingress-of), run this
       script with it:
    cd ~/dfr-setup && INGRESS_GROUP=sg-0aaa1111bbbb2222c ./dfr-run access
```

다른 데이터베이스도 쓰는 그룹에는 `SHARED_GROUP=yes`도 필요하고, 마스터 사용자의 시크릿에는 `MASTER_SECRET=yes`가 필요하다(전용 계정이 낫다: `dfr setup sql`이 그 권한을 출력한다). 그룹을 지정하면 규칙을 더하고 준비된 상태로 끝난다.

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

접근 권한을 주기 전까지 `dfr check`, `dfr status`, `dfr`은 "not yet"(아직)이라고 말하며 `./dfr-run access`를 알려 준다. `target.port`나 자격 증명을 바꾼 뒤에는 다시 실행한다.

**며칠 전 [host]: `dfr check`.** 접근이 준비되면 cut over 당일이 아니라 며칠 전에 호스트에서 `dfr check`를 실행한다. 읽기만 하며, 첫 init 전에 데이터베이스 소유자가 바꿔야 할 것(계정의 권한, 트리거, 복제 밖 테이블의 외래 키, 첫 적재가 바꿀 행)을 보여 준다. 그 목록을 소유자에게 주고, 소유자가 끝내면 `dfr check`를 다시 실행한다.

---

## 파트 C. cut over 당일

이 순서를 지킨다: 4 쓰기와 정방향 CDC 멈춤 → 5 클론 → 6 애플리케이션을 DSQL로 → 7 복제 시작 → 8 READY.
지금 있는 데이터베이스(`target.existing`)라면 4 → 6 → 7 → 8이다. 5단계는 해당하지 않고, 4단계는 여전히 한다.

> [!WARNING]
> `target.existing`일 때도, 복제를 시작할 때 그 데이터베이스에서 DSQL로 복제되는 것이 없어야 한다. 먼저 애플리케이션의 쓰기와 마이그레이션의 복제를 멈춘다(4단계).

### 4단계. 원래 Aurora 쓰기와 정방향 CDC 멈추기

1. 애플리케이션의 원래 Aurora 클러스터 쓰기를 멈춘다.
2. 마이그레이션 도구가 남은 변경을 모두 DSQL에 적용할 때까지 기다린 뒤, 그 복제(CDC 작업)를 멈춘다. 7단계에서 `dfr start`가 물을 때 확인하는 것이 이것이다.

> [!WARNING]
> 마이그레이션의 복제가 아직 도는 동안에는 진행하지 않는다. 두 방향이 서로의 변경을 되돌리고, 아무것도 그것을 알려 주지 않는다.

### 5단계. 클론 만들기 (Create the clone) [admin shell]

3단계 뒤에 호스트를 업그레이드했으면 먼저 호스트에서 `dfr`을 실행한다. 이 관리용 셸의 도구가 호스트의 것보다 오래됐으면 이 단계 전에 도구를 다시 쓰는 블록(`the tools in ~/dfr-setup are older than this host's: write them again`)을 준다. 관리용 셸의 3단계 디렉터리에서:

```bash
cd ~/dfr-setup && ./dfr-run clone
```

`dfr-run`은 Session Manager로 호스트에서 클론 스크립트(`dfr setup clone`)를 받는다. 기다리는 동안 터미널에 `◌ asking i-0abc1234def567890 for dfr-clone.sh, up to 1m 40s`가 보인다. 온전히 받지 못했거나 풀리지 않은 스크립트는 저장하지 않고 아무것도 실행하지 않는다(`dfr-clone.sh came incomplete: nothing saved`, 호스트가 명령을 받지 않았으면 `no answer from i-… in 1m 40s`). 이전에 받은 사본이 여기 없으면 `next:`가 언제 다시 실행할지 말한다(응답이 없으면 `next: run it again once the host answers:`, 호스트가 아직 실행 중이면 `… once it finishes:`, 스크립트가 잘렸으면 `next: run it again:`). 호스트 자신의 오류 뒤에는 따르지 않는다. 그 오류가 무엇을 고칠지 말한다. 각각의 뜻과, 그 위의 오류가, 또는 오류가 없는 것이 무슨 뜻인지는 3단계 **실패하면** 아래의 표에 있다. 그렇지 않으면 스크립트의 첫 줄들, 이번 실행에 쓸 값(실행 줄에 준 값 뒤에는 `(set by you)`. 여기서는 호스트의 보안 그룹 두 개가 따옴표 안에 있다), 만들 것을 보여 주고 묻는다.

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

스크립트 전체를 먼저 읽으려면 Enter를 누르고(아무것도 실행하지 않고, 받아 둔 사본과 그것을 실행하는 명령을 알려 준다) `~/dfr-setup/dfr-clone.sh`를 읽은 뒤 `cd ~/dfr-setup && ./dfr-run clone --local`을 실행한다. `yes`를 입력하면 `dfr-run`은 스크립트의 종료 상태를 그대로 돌려주고, 스크립트를 실행하기 전에 말하는 대로 출력을 `clone.log`에 더한다(실행마다 그 시각을 밝히는 줄 다음에). 스크립트는 원래 클러스터를 읽기만 하고, 단계마다 한 줄을 출력한다.

1. 호스트가 Session Manager에서 온라인인지 확인한 뒤 **`cutover_at`을 고정한다.** `run`은 `cutover_at` 5분 전부터 CDC 스트림을 읽는다. 첫 실행은 아무것도 만들기 전에 시작 시각을 스크립트 옆의 파일에 쓰고, 다시 실행할 때마다 그 파일의 시각을 쓴다. 그래서 실패한 뒤 몇 분, 몇 시간 뒤에 다시 실행해도 애플리케이션이 DSQL에 처음 쓰기 전의 시각이 유지된다. 이 줄이 나온 뒤로는 애플리케이션이 DSQL에 써도 된다(그 줄이 이것과, 다시 실행해도 그 시각이 유지된다는 것을 말한다).
2. 원래 클러스터의 서브넷 그룹, 보안 그룹, writer 인스턴스 클래스와 writer 설정으로 클론과 인스턴스 하나를 만들고, 클론에 원래 클러스터의 fallback이라는 태그를 붙이고 삭제 방지를 켠다. 10~20분 걸린다. 터미널에서는 한 줄이 1초마다 상태와 기다린 시간을 보여 주고(`◌ <clone>-1: creating, 4m 10s`), 끝난 단계의 `✓`가 걸린 시간을 말한다. 2분이 지나면 2분마다 진행 상황을 알려 주고, 처음 한 번은 멈춰도(Ctrl-C) 안전하며 다시 실행하면 그 자리부터 이어 간다고 알려 준다(`clone.log`에는 이 줄들만 남는다). 그동안 애플리케이션을 DSQL로 옮겨도 된다(6단계). 클론의 인스턴스는 이때부터 요금이 붙는다.
3. 설정한 시크릿이 RDS 관리 시크릿(`rds!…`, 원래 클러스터의 것이 그렇다)이면 그 자리에 클론의 자기 관리자 사용자 시크릿을 만든다(RDS가 관리한다). 전용 계정의 시크릿은 그대로 둔다. 시크릿이나 IAM이 있으면 호스트의 타깃 정책 `dsql-fallback-replicator-target-<h8>`을 쓴다.
4. 호스트에게 클론의 DB 포트에 닿는지 묻는다(Session Manager). 호스트가 닿지 않는다고 답할 때만, 즉 원래 클러스터의 보안 그룹이 호스트를 들여보내지 않을 때만 보안 그룹 `dfr-fallback-db-<clone>`을 만들어 **클론에만** 붙이고 다시 묻는다. 그 그룹은 호스트 자신의 보안 그룹에서 오는 DB 포트만 허용한다. 다른 인스턴스도 쓰는 호스트의 그룹은 빼서 그 인스턴스들이 들어오지 못하게 한다. 원래 클러스터와 그 그룹은 그대로 둔다. 호스트에게서 답을 받지 못하면 보안 그룹을 바꾸지 않는다.
5. Session Manager로 dfr config set을 실행해 **호스트의 설정을 쓴다.** 클론의 엔드포인트, 3단계가 만들었으면 그 시크릿, `baseline.start`, `baseline.cutover_at`을 `config.d/50-clone.yaml`에 쓴다. 운영자의 `config.yaml`은 바꾸지 않는다.

다시 실행해도 안전하다. 실패하면 원인을 고친 뒤 다시 실행한다.

**확인**: 마지막 줄들 바로 앞의 단계가 호스트에 쓴 것을 알려 준다.

```
  ✓ written to the host's config.d/50-clone.yaml: target.host,
    target.credentials.secret_arn, baseline.start, baseline.cutover_at

next: [host] start replication (getting started, Start replication):
    dfr start

clone ready: app-fallback
```

`clone ready`는 모든 단계가 끝났을 때만 나온다. 사람이 해야 할 일이 남으면(Session Manager가 답하지 않았을 때의 접속 확인, 답하지 않은 호스트의 설정) `clone created; 1 item needs you:`와 항목마다 명령과 실행할 머신을 보여 주고, 0이 아닌 상태로 끝난다.

- `cutover_at`은 애플리케이션이 DSQL에 처음 쓰기 전이어야 한다. 더 이른 시각은 안전하다(조금 더 다시 읽을 뿐이다). 애플리케이션이 스크립트의 첫 실행보다 먼저 DSQL에 썼다면 더 이른 시각으로 다시 실행한다. 고정된 시각과 호스트의 `cutover_at`이 함께 바뀐다: `cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`.
- 클론이 생긴 뒤 다른 디렉터리에서(고정 파일 없이) 실행하면 클론을 만든 시각의 15분 전(RDS에서는 복원 시각이 더 이르면 그 시각)을 쓰고, 그렇다고 알려 준다. 스트림 보관 기간의 4분의 3보다 오래된 고정 시각(리허설이나 다른 날의 것)은 거부하고, 다음 두 방법을 출력한다: 먼저 `CUTOVER_AT=`로 그 시각을 그대로 쓰는 실행 줄, 그다음 고정 파일을 지우고 다시 실행하는 줄이다.

**실패하면**: 0이 아닌 상태로 끝나고, 마지막 줄들이 할 일, 다시 실행하는 명령, 멈춘 곳을 알려 준다. 다음은 이 셸의 AWS 자격 증명이 만료된 경우다.

```
  ✓ the replicator host i-0abc1234def567890 is online in Session Manager
  ✗ could not ask AWS about app-fallback (this step changed nothing):
    An error occurred (ExpiredTokenException) when calling the
    DescribeDBClusters operation: The security token included in the request
    is expired

next: renew this shell's AWS credentials, then run it again
(it continues from there):
    cd ~/dfr-setup && ./dfr-run clone

clone not ready: stopped before anything was created
```

`next:` 줄이 말하는 것을 하고 다시 실행한다. 같은 `cutover_at`으로 그 자리부터 이어 간다. 판정 줄은 멈춘 곳만 말한다. 그 위의 `✓` 단계는 끝난 것이다. `next: fill in SOURCE_CLUSTER on the run line`이 나오면 설정에 `target.clone_of`가 없는 것이다. 실행 줄의 따옴표 안에 원래 클러스터의 식별자를 넣는다(`cd ~/dfr-setup && SOURCE_CLUSTER='<original-cluster>' ./dfr-run clone`). `is still creating after <time>: nothing failed`는 기다리는 시간이 다 된 것이다. 다시 실행하면 계속 기다린다. `✗ could not ask AWS about <name>`은 AWS가 답하지 못한 것이다(자격 증명 만료, `AccessDenied`). AWS의 답이 그 아래에 있다. `next: set this shell's clock right (it reads 09:41 UTC)`가 나오면 이 셸의 시계가 5분 넘게 틀린 것이다(3단계 **실패하면** 아래의 표). 타깃이 RDS이면 스크립트는 AWS를 호출하기 전에 `RESTORE_TIME`을 확인한다: `RESTORE_TIME: '…' is not a UTC time such as 2026-12-03T04:59:00Z`, 또는 `… is in the future: RDS restores only to a time that has passed`. 그다음 `next: fix RESTORE_TIME on the run line, then run it again`이 준 값을 그대로 둔 실행 줄(`cd ~/dfr-setup && RESTORE_TIME='…' ./dfr-run clone`)과 함께 나온다. 그 줄에서 고친다. `RESTORE_TIME … is after …, the latest time RDS can restore <instance> to`가 나오면 RDS가 아직 그 시각까지 복원할 수 없는 것이다(복원 가능한 마지막 시각은 RDS의 시계보다 몇 분 늦다). 아무것도 복원하지 않았다. 몇 분 기다렸다가 같은 줄을 다시 실행하거나, 더 이른 `RESTORE_TIME`을 준다.

**나중에 호스트에서**: `this host may not read the target's secret`이 나오면(`dfr check`, `dfr start`, `dfr status` 등 시크릿을 읽는 명령) 호스트의 역할이 클론의 시크릿을 읽지 못하는 것이다. 그 권한은 클론의 스크립트가 쓴다. 다시 실행한다(`cd ~/dfr-setup && ./dfr-run clone`: 다시 실행해도 안전하다). `--verbose`는 AWS의 답 전체를 보여 준다. 클론의 스크립트가 도는 동안(클론이 사용 가능해질 때까지 기다린다) 호스트의 `dfr`은 여전히 `no clone yet`을 말하고, 받은 뒤 한 시간 동안은 `the clone's script was fetched at 05:48 UTC (12m ago) and may still run; let it end, or if it stopped, run it again in the same admin shell (getting started, Create the clone)`을 함께 말한다. 스크립트는 관리용 셸의 탭에서 돌고, 거기서 다시 실행해도 안전하다.

### 6단계. 애플리케이션을 DSQL로 옮기기

계획대로 옮긴다. 애플리케이션의 쓰기는 CDC 스트림에 쌓이고, 7단계부터 `run`이 적용한다.

애플리케이션이 몇 분 기다릴 수 있으면 7단계를 먼저 실행한다. 아직 아무것도 쓰지 않았으므로 init의 행 수가 정확히 맞는다.

### 7단계. 복제 시작 (Start replication) [host]

```bash
dfr start
```

명령 하나가 질문 한 번 뒤에 시작 전체를 한다. 아직 준비되지 않은 타깃이면 init이 바꿀 것(DSQL에는 카나리 테이블, 타깃에는 `_dfr_meta`, 기록, 그리고 MySQL이면 복제하는 테이블의 트리거를 저장하고 지운다. 롤백이 다시 만든다)을 보여 주고, 마이그레이션이 끝났는지 묻는다. `yes`를 입력하면 타깃을 준비하고(init), `run`처럼 점검하고, CDC 레코드 30초 분량을 쓰지 않고 변환해 보고, `run`을 시작한다(부팅 때도). 그 단어가 아닌 다른 것을 입력하면 멈추고, 아무것도 바뀌지 않는다. 스크립트는 질문 대신 `dfr start --confirm-migration-complete --yes`를 준다.

지금 있는 데이터베이스(`target.existing`)라면 질문은 `yes` 대신 `target.existing`에 적힌 데이터베이스 이름을 입력하게 하고(다른 단어는 아무것도 바꾸지 않는다), 첫 init은 다음도 점검한다.
- 행이 있는 복제 테이블(`baseline.mode: snapshot`일 때): 첫 적재가 DSQL의 행으로 바꾼다.
- 복제하는 테이블을 외래 키로 가리키는, 복제 밖의 테이블.
- MySQL이면 정의자(definer)가 다른 계정인 저장된 트리거.

앞의 둘은 `--accept-target-rows`로 받아들이기 전까지 멈춘다. 스크립트는 데이터베이스 이름과 함께 `dfr start --confirm-migration-complete --confirm-target app --yes`를 준다.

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

무엇이 시작을 막을지 아무것도 바꾸지 않고 먼저 보려면 `dfr check`를 쓴다. init의 점검과 시작 판단을 실행하고, init이 바꿀 것을 보여 준다.

**화면 읽는 법.** 도구의 화면은 모두 모양이 같다. 첫 줄이 판정이고, 그 아래에 운영자가 볼 항목이 나온다. 항목마다 `→` 뒤에 할 일이 있고, 명령은 따로 줄을 차지한다. 그다음 빈 줄 하나 뒤에 `next:`와 다음 단계의 명령이 나온다. 표시는 `✓` 통과, `!` 확인 필요(고치거나 일부러 받아들인다), `✗` 막음, `·` 참고다. 화면은 할 일만 보여 준다. `--verbose`는 모든 것(통과한 점검, 찾은 사실)을 보여 주고, `--json`은 스크립트를 위해 전부를 준다.

- `5m before cutover_at`: 체크포인트가 없는 샤드는 `baseline.cutover_at`보다 5분 앞에서 읽기 시작한다. `cutover_at`은 관리 셸의 시계에서 오고, 5분까지 빠른 시계도 AWS 요청 서명(SigV4)을 통과하므로, 이 여유가 없으면 `run`이 애플리케이션의 첫 쓰기를 건너뛸 수 있다. cut over 전으로 다시 읽는 것은 클론이 이미 가진 끝부분이고, 같은 값으로 다시 쓰이므로(마지막 쓰기가 이긴다) 일찍 시작해도 안전하다. 저장된 `cutover_at`은 그대로이고, `admin checkpoint reset --to`로 준 위치는 준 그대로 쓴다.
- `start replication before <time>`(타깃이 준비되면 `dfr check`와 `dfr`이 알려 준다): 그 시각이 지나면 cut over 이후 레코드가 Kinesis에서 만료되었을 수 있어서 `run`이 시작을 거부한다. `run`이 읽기 시작하는 곳, 즉 `cutover_at`보다 5분 앞에서부터 Kinesis 보존 기간에서 1분을 뺀 만큼이다.
- `dfr check --verbose`는 init이 찾는 것을 보여 준다. 타깃과 그 writer 인스턴스(`made by dfr setup clone`), 그 클론의 원본, Kinesis 스트림으로 찾은 CDC 스트림, 테이블, `run`이 읽기 시작하는 곳(`reads from    5m before cutover_at …`)이다. 타깃은 **클론**이어야 한다. 첫 init이 타깃의 정체를 기록하고, 이후의 init, `run`, 롤백은 다른 클러스터인 타깃을 거부한다.
- 테이블 경고(어딘가에서 타깃의 컬럼이 DSQL보다 좁다: 더 짧은 `TEXT`, `int8` 대신 `int`, `ENUM`)는 `--verbose`에서 `·`로 보인다. 들어가지 않는 값은 적용하지 못한 레코드(dead letter)가 된다. 타깃의 GENERATED 컬럼은 쓰지 않는다. 타깃이 계산한다.
- 매핑 줄(`--verbose`)은 `N excluded`로 끝난다. 일부러 뺀 것과 맞아야 한다(아래).

**실패하면**: `not started:`와 막는 항목이 나오고, `✗`마다 할 일과 명령이 있다. 단어를 입력한 뒤 init이 실패하면, init의 점검이 아무것도 쓰기 전에 실패한 것이다.

```
not started: init failed: 1 item blocks it; nothing was written
  ✗ baseline  3 of 45 tables differ, each by a few rows more in DSQL: likely
              the application's writes since the cut over (cutover_at
              2026-12-03 04:59 UTC). Counts do not show updated rows: the
              first verification compares every row [baseline_mismatch]
              → accept the counts (verification compares every row later):
    dfr start --accept-row-count-mismatch
```

샘플에서 변환되지 않는 레코드가 나오면 두 번째로 `force`를 묻는다(터미널이 없으면 멈추고, 종료 코드 1).

```
start: init passed, but the 30s sample found records that do not convert
  ✗ conversion  37 records did not convert in app.orders (bad_value 37)
                [conversion_failed]
                → fix the mapping or the policy (policy.lossy,
                  policy.fractional_seconds, policy.zero_date), then start
                  again; --verbose shows each record's error

Type force to start although 37 records do not convert (run sets them aside
as dead letters), or press Enter to stop:
```

| 보이는 것 | 뜻과 조치 |
|---|---|
| `not yet: the host's access to the target is not done` | `target.existing`일 때: 접근 스크립트가 아직 호스트에 데이터베이스 접근 권한을 주지 않았다. 관리용 셸에서 `cd ~/dfr-setup && ./dfr-run access`(3b단계), 그다음 `dfr start`를 다시 실행한다 |
| `✗ baseline  N of M tables differ, each by a few rows more in DSQL` (`baseline_mismatch`) | 그 줄이 보여 주는 `cutover_at` 이후 애플리케이션이 쓴 것이다(`--verbose`의 `(+412)`: DSQL 쪽이 412행 많다). 행 수로는 수정된 행이 보이지 않는다. 그 아래 명령(`dfr start --accept-row-count-mismatch`)을 실행한다. 한 번 더 묻는다. 첫 검증이 그 테이블을 행 단위로 비교한다 |
| `✗ baseline  N of M tables differ, and not only by a few rows more in DSQL` (`baseline_mismatch`) | 음수이거나 큰 차이다. 4단계가 끝나기 전에 클론을 만들었을 가능성이 크다. 남은 변경이 모두 적용된 뒤 클론을 다시 만들고 `dfr start`를 다시 실행한다 |
| `✗ mapping ... target table ... does not exist` | DSQL에 타깃에 없는 테이블이 있다. 타깃에 만들거나 복제에서 뺀다. 빼려면 `dfr config set mapping.exclude_tables+=<schema.table>`, 또는 그 스키마를 `mapping.include_schemas`에서 뺀다. 또는 `dfr start --exclude-unsupported-tables`: init이 그 테이블을 기록하고, `run`은 빼고 복제하며, `dfr status --tables`는 excluded at init으로 보여 준다. 이후 init도 그 테이블을 복제할 수 있게 될 때까지 계속 뺀다 |
| 타깃에 없는 DSQL 컬럼에 대한 `! mapping ...` | 타깃에 컬럼을 더하고 매핑을 새로 읽거나, 그 컬럼을 뺀다. 항목에 두 명령이 다 있다 |
| `✗ start  the baseline is declared (a clone) but run would read from the trim horizon` | 호스트의 설정에 `cutover_at`과 `start: at-timestamp`가 없다. 클론 스크립트가 쓰지 못했다. 그 출력에 이유가 나온다. 항목 아래 명령을 실행한다(관리용 셸에서 `cd ~/dfr-setup && ./dfr-run clone`, 그다음 `dfr start`를 다시 실행) |
| `✗ start  no shard was read yet and records older than the retention period may be gone` | `cutover_at`(다른 날의 고정 시각) 이후 Kinesis 보관 기간보다 오래 지났다. cut over 이후의 변경이 더는 Kinesis에 다 있지 않다. 클론이 그보다 늦은, 알고 있는 시각까지의 변경을 이미 모두 담고 있으면 `baseline.cutover_at`을 그 시각으로 정한다. 아니면 항목 아래의 명령을 실행한다. Kinesis에 있는 것을 읽고, `run`을 시작하고, 모든 테이블을 DSQL에서 다시 채운다(`dfr admin resync --all`) |
| `! baseline  cutover_at … is later than this host's clock` (`cutover_ahead`) | cut over 시각이 이 호스트의 시계보다 5분 넘게 앞서 있다. `run`이 그 전에 쓰인 것을 건너뛴다. 클론을 만든 시각을 dfr이 시각을 보여 주는 형식으로, 따옴표 안에 넣는다: `dfr config set baseline.cutover_at='<cut over time>'`(예: `2026-12-03 04:59 UTC`). 그다음 다시 점검한다. `init --strict`에서는 실패다 |
| `! baseline  cutover_at … is before the Kinesis stream was created` (`cutover_before_stream`) | 그 사이의 변경을 담은 레코드가 없다. 시각이 틀렸으면 클론을 만든 시각을 넣는다(`dfr config set baseline.cutover_at='<cut over time>'`). 클론이 정말 그만큼 오래되었으면 `run`이 돌기 시작한 뒤 모든 테이블을 다시 적재한다(`dfr admin resync --all`) |
| `nothing changed: yes was not typed` | 마이그레이션 질문에 `yes`로 답하지 않았다. 4단계를 먼저 마친 뒤 `dfr start`를 다시 실행한다 |
| `✗ migration  not confirmed complete`(`migration_not_confirmed`, `dfr init`과 `dfr check`) | 마이그레이션이 끝났다고 확인하지 않았다. 4단계를 먼저 마친 뒤 `dfr start`를 실행한다. 시작이 묻는다 |
| `✗ conversion  N records did not convert`(`conversion_failed`) | 30초 샘플에서 매핑이나 정책으로 변환할 수 없는 레코드가 나왔다. 매핑이나 `policy.lossy`, `policy.fractional_seconds`, `policy.zero_date`를 고친 뒤 `dfr start`를 다시 실행한다. 두 번째 질문에 `force`로 답하면 그래도 시작하고, `run`은 그 레코드를 적용하지 못한 레코드(dead letter)로 따로 둔다 |
| `no CDC record of a replicated table was read`(`no_records`) | 샘플을 읽는 동안 복제 대상 테이블에 바뀐 것이 없어서 변환을 해 보지 못했다. 시작은 계속된다. 해 보려면 DSQL에 시험 행을 쓴 뒤 `dfr run --dry-run --duration 2m`을 실행한다(아무것도 쓰지 않는다) |
| `✗ target  the writer instance ... is not an instance of the clone dfr setup clone made` | `target.host`가 클론에 닿지 않는다. `dfr config target.host`로 어디를 가리키는지 본다 |
| `! target  target.host was not written by dfr setup clone` | 직접 적은 호스트다. cut over 때 만든 클론인지 확인한 뒤 받아들인다 |
| `✗ run account ...` 또는 `✗ _dfr_meta the init account lacks a privilege` | 계정이 admin 사용자가 아니다. 그 줄이 빠진 권한을 알려 준다([runbook, Database accounts](runbook.md#database-accounts)) |
| `✗ replication slots ...` (PostgreSQL) | 마이그레이션의 슬롯이 클론에 따라왔다. 그 아래의 `pg_drop_replication_slot` 명령을 실행한다(**클론에서**) |

`not started: run exited with code 2 ...`는 `run`이 시작한 뒤 왜 멈췄는지 알려 준다. `dfr check`가 무엇이 막는지 보여 주고(runbook, Why run does not start), `dfr logs --errors`가 `run`이 남긴 오류를 보여 준다.

> [!WARNING]
> `mapping.exclude_tables`는 정확한 `schema.table` 이름을 항목마다 하나씩 받는다. `app_demo.*` 같은 패턴이나 오타는 아무것과도 맞지 않아 아무것도 빠지지 않는다(init이 경고한다). 스키마 전체는 `mapping.include_schemas`로 정한다. mapping 줄의 `N excluded` 수를 확인한다.

### 8단계. 롤백이 가능할 때까지 기다리기 [host]

```bash
dfr status --wait
```

10초마다 보고, `READY`가 되면 스스로 끝나며(종료 코드 0) 그 화면을 한 번 보여 준다. 터미널에서는 프롬프트 아래 한 줄이 무엇을 기다리는지 말한다(`waiting for READY: DEGRADED (...) · 2m of 30m · Ctrl-C stops`). 길게는 30분 기다린다(더 길게는 `--timeout 2h`, 최대 24h). 그러면 마지막 화면을 그 판정의 종료 코드와 함께 보여 주고 `not READY after 30m: the wait ended (DEGRADED)`라고 말한다. `FROZEN`이면 바로 끝난다(종료 코드 4). Ctrl-C는 기다림만 끝내고, 서비스는 계속 돈다. 모든 변화를 지켜보려면 `dfr status --watch`가 Ctrl-C까지 5초마다 새로 고친다(`read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit`).

- 시작 직후: `DEGRADED  run started 20s ago and has not judged replication yet`(1분 안에 복제를 판정한다).
- `READY  replication is current; N of M tables not verified yet: a rollback refuses them until they match`는 몇 분 안에 나온다. 첫 검증 순환이 모든 테이블을 행 단위로 비교하면 `READY  replication is current (lag 1.8s): safe to roll back`이 된다(큰 DB는 몇 시간 걸린다. `dfr status --verbose`가 지금 비교 중인 테이블과 진행 정도를 보여 준다). 그 `next:` 줄은 순환을 지켜보게 하고(`dfr status --watch`), 1분쯤 비교한 뒤부터는 남은 시간을 5분 단위로 올려서 말한다(`next: continuous verification compares them now, about 2h 5m left (around 16:40 UTC); to follow it:`). 연속 검증이 꺼져 있으면 DSQL이 살아 있을 때 `dfr verify`를 실행하라고 한다.
- **시작 직후의 `verify_mismatch`**는 대개 DSQL과 Aurora가 cut over 때 이미 달랐다는 뜻이다. 예를 들어 마이그레이션이 빠뜨린 컬럼이다(DSQL에서 NULL). "고치기" 전에 파트 D의 [검증이 차이를 보고할 때](#검증이-차이를-보고할-때-when-verification-reports-differences)를 읽는다.

---

## 파트 D. 평상시 운영

### `status` 읽기

무엇이든 `dfr status`부터 본다. 첫 줄이 판정이다. 그 아래 사유마다 할 일이 적혀 있고, 끝에 대괄호로 사유 코드(runbook의 "Status reasons" 표를 찾는 열쇠)가 붙으며, 명령은 따로 줄을 차지한다. 다음에 무엇을 할지 모르겠으면 `dfr`만 실행한다. 호스트의 상태를 읽고 명령 하나를 알려 준다. 아무것도 바꾸지 않는다.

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

`dfr status --verbose`는 모든 줄을 더한다(`--watch --verbose`로 계속 지켜본다).

```
dfr 0.1.0 status: /etc/dsql-fallback-replicator/config.yaml
READY  replication is current (lag 1.8s): safe to roll back

  Lag                 1.8s · last change applied 14:32 UTC (4s ago)
  Changes applied     61,330 in the last hour
  Not applied yet     0 held · 0 dead letters · 0 incomplete transactions
  Shards              2 of 3 active
  Tables              45 ok · 0 with warnings · 0 infeasible · 1 excluded
  Last verified       45 of 45 tables verified
                      · oldest match 11:32 UTC (3h ago): app.orders
  CDC stream          ACTIVE
  Service             pid 4123 · up 3d 2h
  Target              the clone app-fallback of app, as the first
                      init recorded
  Safety margin       6d 23h until unapplied changes expire (retention 168h)
  Notices             no SNS topic: nobody is told when the verdict changes
                      → to be told, set one, then run the preparation again
                        (runbook, Infrastructure):
    dfr config set "observability.sns_topic_arn=<sns-topic-arn>"
  Updated by run      14:31 UTC (12s ago)
```

| 판정 | 종료 코드 | 뜻 |
|---|---|---|
| READY | 0 | 복제가 따라와 있다. `safe to roll back`이면 모든 테이블이 마지막으로 다시 채운 뒤 DSQL과 일치했다. `N of M tables not verified yet`이면 지금 롤백할 때 그 테이블을 검증하거나 받아들일 때까지 거부한다 |
| DEGRADED | 1 | 복제는 되고 있다. 롤백 전에 확인할 것이 있다 |
| BROKEN | 2 | 지금은 복제를 믿을 수 없다. 조치한다 |
| (불가) | 3 | status가 없다(설정 오류, 타깃 접속 불가) |
| FROZEN | 4 | 롤백이 끝났다. 타깃은 애플리케이션의 것이다 |

| 줄 | 뜻 |
|---|---|
| Lag | 지금 롤백하면 잃을 수 있는 것(RPO)과 마지막 변경을 적용한 시각. DSQL에 카나리를 쓸 수 없는 동안은 `not measured`, `run`이 돌지 않는 동안은 `not measured (run down)`(마지막 값은 지금의 지연이 아니다) |
| Changes applied | 최근 1시간에 적용한 변경. `run`이 멈춘 동안은 `none since run stopped`와 마지막 1시간의 건수 |
| Not applied yet | UNIQUE 충돌로 기다리는 레코드(held) · 적용하지 못한 레코드(dead letter) · 일부만 도착한 트랜잭션. 롤백 전에 모두 0이어야 한다 |
| Last verified | 마지막으로 다시 채운 뒤 DSQL과 행 단위로 일치한 테이블 수, 가장 오래된 일치 시각, 아직 검증하지 않은 테이블 |
| Service | `run`의 systemd 유닛: 돌고 있으면 pid와 가동 시간, 아니면 그 이유 |
| Resync | 테이블 다시 채우기(admin resync)가 돌고 있거나 끝나지 않은 채 남았는지, 얼마나 진행했는지 |
| Safety margin | 적용하지 않은 변경이 Kinesis에서 만료되기 전까지 복제기가 멈춰 있어도 되는 시간 |

`·`로 시작하는 줄은 참고(note)다. 판정을 낮추지 않는다(처음 30일의 매핑 경고, 기한이 지난 롤백 시험 실행, SNS 토픽 없음). SNS 토픽이 없다는 참고는 READY 화면에만 나온다. DEGRADED나 BROKEN 사유 아래에서는 `--verbose`의 `Notices` 줄이 그 명령과 함께 보여 준다. 종료 코드가 판정이므로 스크립트와 모니터링에 그대로 쓸 수 있다. `status --json`은 모든 것을 JSON으로 준다.

가장 자주 보게 될 사유:

| 사유 | 판정 | 첫 조치 |
|---|---|---|
| `process_down` | BROKEN | `dfr start`, 그다음 `dfr logs`. `dfr check`가 무엇이 막는지 알려 준다 |
| `starting` | DEGRADED | `run`이 막 시작했고 1분 안에 복제를 판정한다. `dfr status --wait`는 READY가 되면 끝난다 |
| `dlq_pending`, `dlq_threshold` | DEGRADED, BROKEN | `dfr admin dlq`, 원인을 고치고 `dfr admin dlq replay --all` |
| `verify_mismatch` | DEGRADED | 아래 "검증이 차이를 보고할 때"를 본다 |
| `resync_running` | DEGRADED | 다시 채우기가 돌고 있다. `dfr status --wait --timeout 24h`는 READY가 되면 끝난다. 끝날 때까지 롤백하지 않는다 |
| `resync_unfinished` | BROKEN | 중단된 다시 채우기다. 사유가 알려 주는 명령을 다시 실행한다 |
| `table_warnings` | 참고(READY) | `dfr status --tables --verbose`로 한 번 읽어 둔다. 처음 30일 동안 표시된다 |
| `canary_lag` | DEGRADED | 대개 쓰기 burst다. 계속되면 타깃의 부하와 `concurrency.workers`를 확인한다 |
| `canary_stalled` | BROKEN | CDC 스트림의 상태, `status --verbose`, `dfr logs`, CloudWatch 지표를 본다 |
| `headroom_low`, `headroom_critical` | DEGRADED, BROKEN | 타깃을 되살린다. 오래 걸리면 지금 Kinesis 보관 기간을 늘린다 |
| `unmapped_new` | DEGRADED | DSQL에 새 테이블이 생겼다. 타깃에 만들고 `dfr admin mapping refresh`, 그다음 그 행을 복사한다 |
| `sentinel` | BROKEN | 반복된 치명적 오류로 재시작이 멈췄다. 사유가 알려 주는 시각부터 로그를 읽고 원인을 고친 뒤 `dfr start`(재시작이 왜 멈췄는지 보여 주고, `yes`를 입력하면 멈춤을 푼다) |
| `dry_run_overdue` | 참고(READY) | 30일 동안 롤백 시험 실행이 없었다. `dfr rollback --dry-run` |
| `hold` | DEGRADED | 몇 분 이내면 기다린다. lag 없이 그보다 오래면 대개 DSQL이 허용한 중복 값이다(DSQL에 없는 UNIQUE 제약). `status --verbose`가 제약 이름을 보여 준다 |

`run`은 CloudWatch 지표(지연, 적용한 행, dead letter와 hold, DSQL과 다른 테이블)도 보낸다. 자체 대시보드나 모니터링에 쓴다.

### 검증이 차이를 보고할 때 (When verification reports differences)

`dfr verify --tables app.orders`는 테이블 하나를 지금 비교하고, 표본 키와 다른 컬럼을 보여 준다. 결과를 기록하므로 먼저 `verify`를 입력하라고 묻는다. 무엇이든 바꾸기 전에 **어느 쪽이 맞는지** 정한다.

- **cut over 뒤에 바뀐 행이 다르다**: 복제 문제다. DSQL 쓰기 없이 5분 기다린 뒤 `--wait-for-replication`로 다시 확인한다. 그래도 다르면 runbook(Verification)을 따른다.
- **cut over 뒤에 아무도 바꾸지 않은 행만** 같은 컬럼에서 다르다(verify의 항목이 `; none on a row the replicator wrote`로 끝난다. 예: 마이그레이션이 컬럼을 빠뜨려 DSQL에서 `shipping_address`가 NULL): DSQL과 Aurora가 처음부터 다른 데이터로 시작했다. 복제는 정상이다. 데이터가 틀린 쪽을 고친다.

> [!CAUTION]
> `dfr admin resync --tables ...`는 타깃을 DSQL과 같게 만든다. **타깃의 행을 DSQL의 행으로 바꾸고(NULL 포함)**, DSQL에는 있고 타깃에는 없는 행을 복사하고, DSQL에 없는 타깃 행은 지운다. 위의 두 번째 경우라면 타깃의 올바른 값을 DSQL의 NULL로 덮어쓴다. DSQL에 맞는 데이터가 있을 때만 쓴다. 먼저 행 수와 바뀔 내용을 보여 준다. 터미널에서는 그다음 `yes`를 입력하라고 묻고, `run`이 계속 복제하는 동안 백그라운드에서 돈다. `dfr status`가 진행을 보여 주고(알 수 있게 되면 남은 시간도), `dfr logs`가 그 로그를 보여 준다. 그 줄에는 레벨 뒤에 `resync · `가 붙는다(`dfr logs --resync`: 그 줄만). 스크립트에서는 `--yes`를 주면 묻지 않고 포그라운드에서 돈다(runbook, Reloading tables (admin resync)).

### 무엇을 언제 했는가

`dfr logs --activity`는 호스트에서 실행한 최근 명령을 보여 준다. 시각(UTC), 실행한 사람, 명령, 종료 코드, 걸린 시간이 나오고, `run`의 시작과 종료도 들어 있다. 그날의 기록이 되는 명령(start, stop, init, rollback, teardown, 무언가를 바꾸는 admin 명령) 아래에는 그 화면 출력도 남기고, 질문에 입력한 단어도 함께 남긴다(`dfr logs --activity --output`). `observability.activity_log_verbose: true`이면 무언가를 바꾸는 명령마다(configure, config set, verify도) 남기고, `false`이면 하나도 남기지 않는다. 파일은 `/var/log/dsql-fallback-replicator/activity.log`다([runbook, Activity log](runbook.md#activity-log)). `--since`, `--until`, `--grep`은 journalctl처럼 UTC로 명령을 고른다. `dfr logs --activity --since -1h`는 지난 한 시간의 명령을, `dfr logs --activity --since yesterday --grep teardown`은 어제와 오늘의 teardown을 보여 준다.

dfr의 버그(`unexpected internal error: a bug in dfr`)는 마스킹한 traceback을 `/var/log/dsql-fallback-replicator/crash/`에 남기고, 그 파일을 `trace:` 줄에 적는다. 버그를 알릴 때는 명령을 다시 실행하지 말고, 그 파일과 `dfr --version --verbose`의 출력을 GitHub issue에 첨부한다([runbook, Crash files](runbook.md#crash-files)). 파일은 dfr의 것이다(모드 0640). `trace:` 줄이 적은 경로를 `sudo cat`으로 읽는다. 예: `sudo cat /var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt`.

### 저절로 복구되는 것과 손이 가는 것

**아무것도 하지 않아도 되는 것:** EC2 재시작이나 crash(systemd가 다시 띄우고 체크포인트에서 이어 간다), 타깃 failover나 짧은 장애(횟수 제한 없이 재시도하고, 그동안 변경은 Kinesis에서 기다린다), 회전된 시크릿(인증이 실패하면 시크릿을 다시 읽는다), DSQL 장애(이미 Kinesis에 있는 변경은 계속 흐른다. 지연은 `not measured`), Kinesis 스로틀이나 resharding, 몇 분 안에 풀리는 hold.

**손이 가는 것**(절차는 runbook에 있다). 데이터를 바꾸는 명령(`dlq replay`, `checkpoint reset`, `resync` 등)은 먼저 할 일을 보여 준다. 터미널에서는 `yes`를 입력하라고 묻고, 스크립트에서는 `--yes`가 질문을 건너뛴다. `dlq purge`는 `purge`를 입력하라고 묻는다. 대기 중인 dead letter는 타깃이 받지 못한 변경이므로 purge는 그것을 기록하고, purge 뒤 롤백은 그 테이블을 다시 검증되거나(`dfr verify --tables schema.table`) 다시 적재될 때까지 검증되지 않은 것으로 읽는다.

| 상황 | 할 일 | runbook |
|---|---|---|
| 적용하지 못한 레코드 | 원인을 고치고 `dfr admin dlq replay --all` | Dead letters |
| Kinesis 보관 기간보다 긴 장애 | `dfr admin checkpoint reset --all --to oldest`, `dfr start`, 그다음 다시 채우고 검증한다 | Kinesis retention exceeded |
| CDC 스트림 FAILED | 새 CDC 스트림(관리용 셸에서 `cd ~/dfr-setup && ./dfr-run stream`), 그다음 그 스크립트가 출력하는 호스트의 명령 | CDC stream FAILED |
| DSQL에 새 테이블이나 컬럼 | 먼저 타깃에 만들고 `dfr admin mapping refresh`, 그 행을 복사한다 | Adding and excluding tables |
| `password_env`로 쓰는 비밀번호를 바꿨다 | `dfr config set-password <variable>`, 그다음 `dfr start`(물은 뒤 run을 다시 시작한다) | Database accounts |
| 설정을 바꾼다 | `dfr config set KEY=VALUE`, 그다음 그 명령이 출력하는 것(`dfr start`) | Configuration files (config.d) |
| 복제기 업그레이드 | runbook대로 새 버전을 설치하고(`install.sh`가 판정 아래에 이 빌드가 `_dfr_meta`를 마이그레이션하는지 알려 준다. 한 방향이라 이전 버전은 그 뒤에 읽지 못한다. 설치된 빌드의 `_dfr_meta`보다 오래된 빌드는 거부한다) `dfr start`(점검하고, 새 버전에 필요하면 `_dfr_meta`를 마이그레이션하고, 먼저 묻는다) | Upgrading the replicator |

더 긴 장애를 견디려면 Kinesis 보관 기간을 늘린다(최대 8,760시간. 24시간과 7일을 넘는 보관은 별도 요금이 붙는다): `aws kinesis increase-stream-retention-period --stream-name <kinesis-stream-name> --retention-period-hours 336`.

---

## 파트 E. Aurora로 롤백 (Rolling back to Aurora)

target.existing이면 롤백은 그 데이터베이스를 다시 애플리케이션의 것으로 만든다. dfr은 그 설정을 하나도 바꾸지 않았다.

### 시험 실행 (30일마다)

한 번도 해 보지 않은 롤백은 믿을 수 없다. cut over 뒤 첫 몇 주 안에, 그 뒤로는 매달 시험 실행한다.

```bash
dfr rollback --dry-run
```

실제 롤백의 모든 점검, 신뢰 리포트, 계획을 실행하고 시험 실행을 `_dfr_meta`에 기록한다(`dry_run_overdue`는 이 기록부터 센다). 아무것도 묻지 않고, 그 밖에는 아무것도 바꾸지 않는다. 데이터도 복제 상태도 그대로다. 종료 코드 1은 지금 실제로 롤백하면 거부된다는 뜻이다. 애플리케이션이 DSQL에 쓰는 동안에는 시험 실행이 통과하고, 그 쓰기를 확인 항목으로 보여 준다.

```
dry run recorded: rollback would proceed (checks took 4s);
nothing changed on the target
  ! writes  the application changed DSQL 16s ago: a rollback now would leave
            those changes in DSQL (--apply refuses while they arrive)
            → passes from about 11:28 UTC if no write arrives
            → before a real rollback, stop the application's writes to DSQL
              (getting started, Rolling back to Aurora) and check again once
              it passes, or accept them with --force (changes committed in
              DSQL after the freeze stay there):
    dfr rollback

trust report: 4 tables verified, the oldest match 11:24 UTC

plan:
  · first, freeze replication: run stops (exit code 4) and app-fallback
    (us-east-1, account 111122223333) belongs to the application
  · nothing to change in the target's sequences or triggers

next: nothing to do now; on the day of a real rollback, stop the
application's writes to DSQL first, then roll back in a terminal, which asks
before each step (getting started, The real rollback)
More: dfr rollback --dry-run --verbose (6 checks passed)
```

실제 롤백은 그 쓰기가 계속되는 동안 거부한다. 그래서 먼저 쓰기를 멈춘다(아래 1단계). 결과를 팀이 함께 읽는다. 점검이 실패하면 시험 실행은 `next: fix the items above, then rehearse again`과 `dfr rollback --dry-run`으로 끝나고, 그 뒤 한 줄이 다른 길을 말한다. 실제 롤백 날에는 실패한 점검을 일부러 받아들일 수 있다(터미널에서는 롤백이 받아들이기 전에 묻는다).

### 실제 롤백 (The real rollback)

**1. 애플리케이션의 DSQL 쓰기를 멈춘다**(DSQL이 아직 쓰기를 받는다면). 동결 뒤 DSQL에 커밋된 변경은 모두 DSQL에만 남는다. 애플리케이션 변경이 아직 들어오는 동안 `writes` 점검은 실패한다. `run`의 마지막 상태(`run`이 1분마다 쓴다) 전 20초(`evidence.canary_interval_seconds`의 두 배) 동안 적용된 변경이 없고, 그 전의 온전한 1분 동안 적용된 행도 없으면 통과한다. 마지막 쓰기 뒤 길게는 3분이 걸린다. `✗ writes` 항목은 그 글 아래에 언제인지 말한다. `→ passes from about 14:35 UTC if no write arrives`(지연이 너무 크면 `→ passes when the lag drops under 5s`). `dfr rollback --wait 5m`은 그런 점검이 통과할 때까지 10초마다 다시 점검한 뒤 같은 질문을 한다. 대신 받아들이는 것은 없다. 쓰기와 지연만 기다린다. 다른 점검(dead letter, 보류, 검증되지 않은 테이블)이 실패하면 질문 전에 `not waiting: ...; nothing changed`로 멈추고, 기다리는 동안 점검이 나빠지면 거부한다(`rollback refused: 1 check got worse during the wait`).

**2. 지연이 줄어들기를 기다린다** [host]: `dfr status --wait --verbose`. `READY`가 되면 끝난다(종료 코드 0). `Lag`가 5초 미만이고 `Not applied yet`이 `0 held · 0 dead letters · 0 incomplete transactions`인 상태다. 애플리케이션의 쓰기는 판정하지 않는다(롤백의 `writes` 점검이 한다). DSQL이 죽어 있으면 지연은 `not measured`이고 `READY`는 오지 않는다. 이때는 `run`이 도는 상태에서 `dfr status --watch --verbose`가 열린 shard를 모두 `behind 0.0s`로 보일 때까지 지켜본다.

**3. 롤백한다** [host].

```bash
dfr rollback
```

터미널에서는 이 명령이 롤백 전부이고, 한 번에 하나씩 묻는다.

1. 점검과, `✗`마다 할 일
2. 마지막으로 다시 채운 뒤 검증하지 않았거나 일치한 지 오래된 테이블이 있으면 `Type verify to verify ... now`: 그 테이블을 DSQL과 비교하고 다시 점검한다.
3. 받아들일 수 있는 점검이 실패하면 `Type force to roll back although 1 check fails (it is recorded with the rollback), or press Enter to stop:`. 받아들인 점검이 다루는 것(지연, 쓰기, 검증되지 않은 테이블, 차이, 정체를 알 수 없는 타깃)은 보장되지 않는다. DSQL이 죽어 있으면 지연을 잴 수 없으므로 `force`가 늘 필요하다.
4. 이유. 롤백과 함께 기록된다.
5. `Type rollback to freeze replication and hand app-fallback (us-east-1, account 111122223333) to the application, or press Enter to stop:`. 질문과 계획의 첫 줄은 타깃을 설정이 주는 대로 밝힌다. 클러스터 id와 리전(`target.host`에서)과 계정(Kinesis 스트림의 ARN에서)이다. 그래서 스테이징 탭과 운영 탭이 같아 보이는 일이 없다.

점검이 도는 동안 터미널의 한 줄이 지금 하는 일을 말한다(`scanning 12 foreign keys for orphan rows`). 이 줄은 결과 앞에서 지워진다. 그 단어가 아닌 다른 것을 입력하면 멈추고, 아무것도 바뀌지 않는다. 받아들일 수 없는 점검(타깃이 첫 init이 기록한 것과 다른 클러스터)이 실패하면 `rollback refused: target.host is not the cluster the first init recorded; nothing changed`와 `next: point target.host at the clone, then roll back again`으로 끝난다. 검증을 실행할 수 없으면 `could not verify: ...; the checks above stand`라고 말하고 질문을 이어 간다. 점검 후 1분 이상 지나 검증이 실패하면 점검이 얼마나 오래되었는지 말하고, 점검을 먼저 다시 실행한다.

마지막 답 뒤, 동결 바로 앞에서 지연, 쓰기, 보류, dead letter, 미완료 트랜잭션, 재동기화(resync)를 다시 읽는다. 질문에서 보낸 시간도 들어간다. 그동안 나빠진 것은 `force`로 받아들인 것이라도 롤백을 멈춘다(`rollback refused: 1 check got worse during the checks; nothing changed`, 그 아래에 새로 찾은 것이 `now: …`로 나온다). 점검 뒤에 시작된 재동기화는 `force`와 상관없이 언제나 멈춘다. `force`는 점검이 찾은, 돌고 있던 재동기화만 받아들인다. `dfr rollback`을 다시 실행하고 그때 찾은 것을 보고 정한다.

롤백은 한 번에 하나만 돌고, 점검부터 끝까지 진행 중이다. `dfr`과 `dfr status`가 `· in progress  dfr rollback by alice since 14:31 UTC, at its questions; a rollback, resync or teardown is refused until it ends`를 보여 준다. 두 번째 `dfr rollback`은 바로 거부되고(`rollback refused: dfr rollback by alice is in progress ...; nothing changed`), 재동기화와 해체(teardown)도 그렇다. 시험 실행은 거부되지 않는다. 그 단어 전에 Ctrl-C로 끝낸 롤백은 `stopped (Ctrl-C) at the checks: nothing changed`라고 말한다. 질문은 아무도 답하지 않으면 계속 기다리고, 그동안 잠금을 쥔다. 질문에 머문 채 남겨진 터미널은 그 프로세스가 끝날 때까지 다른 롤백을 모두 거부하게 한다. 거부 메시지는 누구에게 물을지(답하거나 그 터미널에서 Ctrl-C)와 어느 프로세스인지(`pid 4242 on ip-10-0-1-5`)를 알려 준다. 질문 단계에서는 아무것도 바꾸지 않았으므로, 남겨진 것임을 확인했다면 그 호스트에서 `sudo kill 4242`로 끝내고 잠금을 푼다([runbook, Commands in progress](runbook.md#commands-in-progress)). 단어를 입력한 뒤의 롤백은 멈추지 않는다. 끝나게 둔다.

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

롤백은 복제를 동결하고, 시퀀스와 AUTO_INCREMENT를 복제된 키 뒤로 옮기고, init이 지운 MySQL 트리거를 다시 만들고, 모든 것을 `_dfr_meta.cutback_log`에 기록한다. 되돌릴 수 없다. 이제부터 클론은 애플리케이션의 것이다.

`--force`로 받아들인 점검은 `accepted with --force (recorded with the rollback):` 아래에 모여, 애플리케이션이 쓰기 전에 아직 손봐야 할 것(타깃, 롤백 계정으로 다시 만든 트리거, 검토할 레코드) 밑에 나온다. 할 일 없이 점검이 알려 두는 것은 맨 뒤 `noted, nothing to do:` 아래에 나온다.

터미널이 없으면 `dfr rollback`은 시험 실행이다(그것을 기록하고 그 밖에는 아무것도 바꾸지 않는다. `would proceed`면 종료 코드 0, `would refuse`면 1). 출력을 파이프로 넘긴 `dfr rollback`(예: `tee`로)도 시험 실행이고, 화면이 파이프를 말한다. 진행할 시험 실행은 `stdout is not a terminal (a pipe?)`로 시작하는 `next:`로 끝나고, 거부할 시험 실행은 `next:` 뒤에 `accept them on purpose: without the pipe (stdout is not a terminal here)`가 나온다. 그날에는 파이프 없이 실행한다. 그러면 묻는다. `dfr rollback --apply --reason "DSQL incident INC-1234"`(실패한 점검을 받아들이려면 `--force`. `--reason`에는 자리표시자 `<why you roll back>`을 그대로 두지 말고 이유를 쓴다)는 터미널에서 같은 점검, 신뢰 리포트, 계획을 보여 주고 `rollback`이라는 단어만 묻는다. `--force` 없이 점검이 실패하면 거기서 거부한다. `--force`를 주었고 점검이 실패하면 질문이 `although 1 check fails (accepted with --force, recorded with the rollback), or press Enter to stop:`으로 끝난다. 출력을 파이프로 넘기거나 `--json`을 주면 점검 전에 거부한다(`rollback refused: stdout is not a terminal (a pipe?), and --apply asks before it freezes replication; nothing changed` 또는 `rollback refused: --json cannot ask, …`, 종료 코드 2). 파이프나 `--json` 없이 실행하면 묻는다. 스크립트는 `dfr rollback --apply --yes --reason "DSQL incident INC-1234"`로 롤백하고, 이것은 아무것도 묻지 않는다. 터미널이 없으면 `--apply`는 전처럼 곧바로 롤백한다.

**4. 확인한다** [host]: `dfr status`가 `FROZEN  rollback completed at <time>`을 보여 준다. `rollback not finished`가 보이면 동결 뒤 단계가 실패한 것이다. 애플리케이션을 옮기기 전에 `dfr rollback`을 다시 실행한다. 남은 것을 보여 주고 묻고(`Type rollback to finish the rollback of app-fallback (us-east-1, account 111122223333)`), 끝난 단계는 건너뛴다. 서비스는 종료 코드 4("롤백으로 동결됨")로 멈춰 있고, 유닛은 이를 정상 종료로 보아 다시 띄우지 않는다(`systemctl status`가 `status=4/NOPERMISSION`으로 보일 수 있다. 권한 문제가 아니다).

**5. 부팅 때 `run`이 켜지지 않게 한다** [host].

```bash
dfr stop --disable
```

**6. 클론을 운영에 맞게 갖춘 뒤, 애플리케이션을 클론의 writer 엔드포인트(`target.host`)로 옮긴다.** 삭제 방지는 클론 스크립트가 켰다. 나머지(백업 보관, reader, 모니터링)를 원래 클러스터에 맞춘다.

`_dfr_meta`는 남겨 둔다. 그 안의 동결 기록이 있어야 누군가 실수로 `run`을 켜도 DSQL의 변경을 애플리케이션의 데이터 위에 덮어쓰지 않는다. 나중에 다시 DSQL로 가려면 새 마이그레이션처럼 모든 테이블을 다시 채운다(runbook, Returning to DSQL after a rollback).

---

## 파트 F. fallback 해체 (Taking the fallback down) (runbook (m))

DSQL이 안정되어 fallback이 더 필요 없으면(또는 롤백한 뒤 애플리케이션이 클론에서 돌면) 해체한다. 해체는 머신마다 하나씩 두 부분이고, 호스트가 먼저다. 호스트 부분에는 AWS 부분이 지우는 정책이 아직 필요하다.

**1. 호스트 부분** [host].

```bash
dfr teardown
```

호스트에서 지금 할 일(마지막 상태와 신뢰 리포트 저장, run을 멈추고 부팅 때도 켜지지 않게 함, `_dfr_meta`와 DSQL canary 삭제), 그 뒤에 관리용 셸이 지울 것과 그것을 지울 리전과 계정(CDC와 Kinesis 스트림, CDC 역할, 호스트의 정책, 클론의 보안 그룹과 파라미터 그룹), 남는 것(클론, 원래 클러스터, DSQL 클러스터, 호스트)을 보여 준다. 그다음 `teardown`을 입력하라고 묻는다. 롤백하지 않았으면 클론은 복제기의 사본일 뿐이므로, 먼저 클론도 지울지 묻는다: `Type delete to delete the clone too (a final snapshot is kept), or press Enter to keep it:`. 저장해 둔 트리거 정의를 복원하지 않았으면 괄호에 그것도 함께 지운다고 붙는다: `(a final snapshot is kept; 2 unrestored trigger definitions are dropped first, with _dfr_meta)`. 롤백한 뒤라면 클론은 애플리케이션의 DB이므로 남는다. 관리용 셸은 설정이 원래 클러스터를 지정하고(`target.clone_of`) 클론에 클론 스크립트가 붙인 태그 `dfr:fallback-of=<original>`가 있을 때만 클론을 지운다. 그렇지 않으면 클론을 남기고 그렇다고 말한다(`target.clone_of`가 없으면 호스트 쪽은 묻지 않는다).

단계가 도는 동안 터미널의 한 줄이 지금 하는 일을 말하고, 10초 이상 걸린 단계는 걸린 시간을 말한다. 관리용 셸이 할 부분을 보여 주며 끝난다.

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

`_dfr_meta` 삭제가 멈추면(예: 저장해 둔 트리거 정의를 복원하지 않았는데 클론을 남긴다) 실행할 명령과 함께 그 자리에서 멈추고, AWS 부분은 기다린다. DSQL canary를 지우지 않았으면 결과 줄이 그 까닭을 말한다. DSQL 클러스터의 다른 복제기가 아직 쓰고 있어 남겼다, DSQL 관리자 역할에 맡겼다(`source.database_role`이 `admin`이 아닐 때. 관리자로 실행할 문장을 함께 보여 준다), 지운 DSQL 클러스터와 함께 사라졌다, 또는 DSQL이 답하지 않아 확인하지 못했다. 마지막 경우에는 DSQL이 답하면, AWS 부분이 호스트의 정책을 지우기 전에 `dfr teardown`을 다시 실행한다. 호스트 부분을 마친 뒤 다시 실행하면 관리용 셸이 할 부분을 다시 보여 준다. canary를 확인하지 못했으면 그 전에 다시 확인한다(남은 것을 지운다). canary를 지우지 못한 동안 `dfr`만 실행하면 AWS 부분이 아니라 그 `dfr teardown`을 알려 준다. AWS 부분은 호스트의 정책이 있는 동안 묻기 전에 그 canary를 알려 주고, 정책이 없어진 뒤에는(이번에 지웠든 그 전에 없었든) 남았을 수 있는 것으로 DSQL 관리자 역할이 실행할 문장과 함께 보여 준다. 그 첫 문장은 두 번 실행하는 `SELECT`로, DSQL 클러스터의 다른 복제기가 아직 canary를 쓰고 있는지 알려 준다. 그렇다면 호스트 부분이 하듯 남겨 둔다.

클론 전이라면(준비는 끝났지만 `./dfr-run clone`을 실행한 적이 없다. 예를 들어 cut over를 취소했다) 타깃도 `_dfr_meta`도 없다. 호스트 부분은 아무것도 읽지 않고, 리포트를 저장하지 않으며, 아무것도 지우지 않는다. run을 멈추고 부팅 때도 켜지지 않게 한 뒤(유닛이 설치되어 있을 때) 기록을 쓰고 다음으로 끝난다.

```
host part done: run is off (no clone was made: nothing else to do here)

next: [admin shell] take the AWS part down; it shows what it deletes, then
asks (getting started, Taking the fallback down):
    cd ~/dfr-setup && ./dfr-run teardown

More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a
      new admin shell: another PC or person, or CloudShell in
      another Region)
```

그다음 AWS 부분의 스크립트는 첫 줄에서 무엇을 해체하는지 말하고(`the preparation for <cluster> in <region> (no clone was made)`), 준비가 만든 것(CDC와 Kinesis 스트림, CDC 역할, 호스트의 정책, MySQL이면 파라미터 그룹 `dfr-<h8>`)을 지우고, 클론과 그 보안 그룹은 `not there:`에 보여 준다. `dfr teardown --delete-clone`은 거부된다. 지울 클론이 없다.

**지금 있는 데이터베이스**(`target.existing`)라면 해체는 그것을 삭제하거나 멈추거나 바꾸지 않는다. 데이터베이스와 데이터는 남고, dfr을 위해 만든 계정도 남는다(완료 화면이 그 문장을 소유자를 위해 출력할 뿐 실행하지 않는다). MySQL이면 호스트 부분이 먼저 저장된 트리거를 각자의 정의자로 다시 만든다. 그렇게 만들 수 없는 것은 상태 디렉터리의 문장 파일에 쓰고 `_dfr_meta`를 남기며, 데이터베이스 소유자가 그 파일로 만든 뒤 `dfr teardown`을 다시 실행하면 끝난다. `--delete-clone`은 거부된다. AWS 부분은 입력한 단어 뒤에, 접근 스크립트가 기록한 인바운드 규칙만 회수한다(runbook, Taking the fallback down).

**2. AWS 부분** [admin shell].

```bash
cd ~/dfr-setup && ./dfr-run teardown
```

`dfr-run`이 호스트에서 해체 스크립트를 받아 그 값을 보여 준다. 스크립트는 지울 것과 없는 것을 보여 주고 `teardown`을 입력하라고 묻는다(스크립트는 대신 `dfr-run`에 `--yes`를 준다. 터미널도 그것도 없으면 아무것도 지우지 않고 종료 코드 2로 끝난다). 순서대로 지우고, 하나마다 기다리며, 이미 없는 것은 건너뛴다. CDC 스트림, CloudFormation 스택(있으면), Kinesis 스트림, CDC 역할, 호스트의 정책, 지우기로 했으면 마지막 스냅숏을 남기고 클론, 그다음 보안 그룹과 파라미터 그룹이다(둘 다 쓰는 DB가 없을 때만). 이전 버전이 배포 사이에 함께 쓰던 역할 `dfr-dsql-cdc`는 실행 줄에 `DELETE_LEGACY_ROLE=yes`를 더하지 않으면 남긴다. 원래 클러스터는 건드리지 않는다. 터미널에서는 기다리는 동안 한 줄이 1초마다 바뀐다(`◌ the clone app-fallback: deleting, 4m 10s`). 마지막 줄 `teardown done:`은 계획에서처럼 `stays (not touched):`로 남는 것을 알려 준다. 남겨 둔 클론, 원래 클러스터, DSQL 클러스터, 호스트, `~/dfr-setup`이고, 이 부분을 가리키는 인용이 붙는다(각각을 어떻게 할지는 아래 3에 있다). 남겨 두기로 한 클론이 원래 클러스터의 fallback으로 태그되어 있고 삭제 방지가 켜진 채 남으면 그 바로 앞에 삭제 방지를 끄는 명령이 나온다. 지울 날에 쓴다. 롤백한 뒤에는(클론이 애플리케이션의 DB다) 나오지 않고, 다른 태그가 붙은 클론에도 나오지 않는다. 한 단계가 실패하면 어느 것인지 말하고(`✗ the Kinesis stream dfr-cdc was not deleted:`와 AWS의 답), 마지막 줄들이 다시 실행할 명령(이미 없는 것은 건너뛴다)과 `teardown not done: stopped at …`을 보여 준다. Kinesis 스트림에 등록된 소비자(다른 읽는 쪽의 것)도 그런 멈춤이다. AWS가 `ResourceInUseException`(`has registered consumers`)으로 거부하고, 스트림 뒤의 것은 아무것도 지우지 않는다. 소비자의 등록을 해제한 뒤 다시 실행한다. 스크립트에는 스트림을 남기고 다음으로 넘어가는 방법이 없다. 기다리는 중의 Ctrl-C는 기다림만 멈추고 AWS의 삭제는 멈추지 않는다. 판정 줄이 AWS가 계속 지우고 있다고 말하니, 다 지워진 뒤 다시 실행한다. 지울 것이 없으면 없는 것을 보여 준 뒤 `teardown done: nothing of this deployment is left to delete`로 끝난다(호스트 부분이 지우지 못한 canary가 있으면 위처럼 그 항목으로 끝난다).

호스트 부분보다 먼저 있던 것만 지운다. 스크립트는 호스트 부분이 끝난 시각 `DONE_AT`(UTC, `dfr-run`이 보여 주는 값 가운데 하나)을 지니고, Kinesis 스트림, 그리로 가는 CDC 스트림, 클론이 언제 만들어졌는지 읽는다. 그보다 뒤에 만들어진 것이 있으면 그 뒤에 다른 준비가 같은 이름을 썼다는 뜻이고, 이 스크립트는 예전 사본이다(셸 기록에서 불렀거나 `--local`로 실행했다). 아무것도 지우지 않고, 묻지 않으며, `--yes`를 주어도 종료 코드 1로 끝난다:

```
  ! kept: the Kinesis stream dfr-cdc (created 2026-12-09 05:02 UTC), the
    clone app-fallback (created 2026-12-09 05:40 UTC): made after this host
    part, so another preparation's

teardown not done: another preparation uses these names; this script, from
the host part's record (2026-12-04 09:12 UTC), deletes nothing
(getting started, Taking the fallback down)
```

그 사본으로는 더 할 일이 없다. 나중의 배포를 해체하려면 먼저 그 호스트에서 그 배포의 호스트 부분을 실행한 뒤, 관리용 셸에서 `cd ~/dfr-setup && ./dfr-run teardown`을 실행한다. 이것은 호스트에서 새 스크립트를 받아 온다. 예전 사본을 `./dfr-run teardown --local`로 실행하지 않는다. 만든 시각을 읽을 수 없는 것도 같은 방식으로 남기고 `(no creation time it can read)`를 붙여 부른다. 그때 두 줄은 찾은 그대로를 말한다: `not known to be older than this host part, so maybe another preparation's`, `another preparation may use these names`. AWS가 무엇을 답했는지 보려면 관리용 셸에서 같은 읽기를 실행한다(클론이면 `aws rds describe-db-clusters --db-cluster-identifier app-fallback --query 'DBClusters[0].ClusterCreateTime'`). 아직 만들어지는 중인 RDS 인스턴스는 `None`을 답하고(사용할 수 있게 된 뒤 해체를 다시 실행한다), `~/.aws/config`의 `cli_timestamp_format`이 `iso8601`(기본값)이나 `wire`가 아니면 스크립트가 읽지 않는 시각이 나온다.

리허설의 파일(`rehearsal.yaml`)은 `dfr teardown`으로 해체하지 않는다. 그것은 서비스의 것이다. 리허설의 호스트 부분은 root로 따로 실행하고 서비스의 유닛을 건드리지 않는다. 이 호스트의 서비스 `config.yaml`이 같은 Kinesis 스트림을 읽으면, 관리용 셸에서 실행하는 리허설의 AWS 부분은 리허설 클론과 그 보안 그룹만 지운다. 나머지는 서비스가 아직 쓴다. 그렇지 않으면(이 호스트에 `config.yaml`이 없거나 다른 스트림이면) 미리 보기의 `in AWS, after:`에 나오는 대로 리허설이 만든 것을 지운다([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).

**3. 직접 지울 것**

- 데이터베이스 역할과 계정은 만들었을 때만 지운다. DSQL에서 admin으로 역할 `dfr_replicator`를 지운다(`dfr setup sql`이 준 권한을 회수한 뒤 `DROP ROLE dfr_replicator;`). 타깃에서는 `dfr_run`과 `dfr_admin`을 지운다.
- 이 fallback을 위해 만든 `run` 알림용 SNS 토픽
- 관리용 셸의 `~/dfr-setup`(스크립트와 정책 파일)
- 호스트에서는 `dfr`이 두 부분이 다 끝났다고 말한 뒤 dfr 자체와 그 파일, 서비스 사용자를 [runbook (m)의 5단계](runbook.md#m-taking-the-fallback-down) 명령으로 지운다. 또는 호스트 자체를 지운다.
- AWS 부분이 지운 클론의 마지막 스냅숏 `<clone>-dfr-final-<yyyymmdd>`: 지울 때까지 저장 요금이 든다(`aws rds delete-db-cluster-snapshot --db-cluster-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`, RDS 인스턴스의 것은 `aws rds delete-db-snapshot --db-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`)
- 남겨 둔 클론과 원래 클러스터: 이 도구는 어느 것도 지우지 않는다(클론은 삭제 방지가 켜져 있다).

**4. 같은 호스트에서 새 fallback** [host]. 두 부분이 다 끝나면 `dfr`은 남은 것이 없다고, 그리고 새 fallback으로 가는 길을 말한다(`dfr --verbose`는 호스트 부분이 끝난 때와 Kinesis 스트림을 어떻게 읽었는지를 더한다).

```
taken down: both parts are done; nothing is left to do

More: a new fallback: move config.yaml and config.d away, then dfr configure
```

이 호스트에서 다시 준비하려면(다른 cut over, 또는 처음부터 하는 테스트) 새 설정을 설치한다. `dfr configure`는 설치된 설정이 없을 때만 설정을 설치하므로(2단계) 먼저 이전 설정을 옮겨 둔다. `config.yaml`과 그 `config.d`다. `config.d`에는 이전 클론의 엔드포인트와 `cutover_at`, `dfr config set KEY=VALUE`로 바꾼 값이 있다. `config.yaml`만 옮기고 `config.d`를 그대로 두면 `dfr configure`는 첫 질문 전에 거부하고(`configure cannot write yet: config.d holds values dfr wrote before`, 2단계) `config.d`에서 dfr이 쓴 파일을 옮기는 명령을 출력한다.

```bash
D=/etc/dsql-fallback-replicator/taken-down-$(date -u +%Y%m%d-%H%M)
sudo mkdir "$D"
sudo mv /etc/dsql-fallback-replicator/config.yaml /etc/dsql-fallback-replicator/config.d "$D"/
dfr configure
```

`dfr configure`는 2단계처럼 묻고 부트스트랩 블록으로 끝나며, `dfr`도 준비한 적 없는 호스트에서처럼 같은 블록을 준다(`taken down`이 아니라 `not yet: the AWS preparation is not done (…)`). 3단계부터 이어 간다. 이전 fallback의 기록과 마지막 리포트는 `/var/lib/dsql-fallback-replicator`에 남고, 부트스트랩 블록이 호스트에서 실행하는 `dfr setup`이 그 기록을 끝낸다. 새 설정은 AWS 부분이 끝난 뒤에만 설치한다. AWS 부분은 설정을 읽고, 기록과 DSQL 클러스터, Kinesis 스트림, 리전, 원래 클러스터, 클론 중 하나라도 다른 설정은 거부한다. 그 전에 같은 설정을 다시 설치하면 아무것도 바뀌지 않는다(`dfr`은 AWS 부분을 먼저 준다). 다른 설정이면 `dfr`이 `with another configuration: …`과 다른 값을 말한다. 이전 설정을 다시 옮겨 놓은 뒤 AWS 부분을 실행한다. 이전 fallback에서 남아 걸릴 수 있는 것이 둘 있다. 새 클론과 이름이 같은 남겨 둔 클론은 클론 스크립트가 그대로 쓴다(지우거나, `dfr configure`에서 새 클론에 다른 이름을 준다). 관리용 셸의 `~/dfr-setup`에는 이전 스크립트와 로그가 남아 있다(아무것도 없이 시작하려면 지운다. 부트스트랩 블록이 다시 만든다).

---

## 알아 둘 한계

- `run`이나 호스트가 멈춰도 알려 주는 것이 없다. 도구는 `run` 밖의 감시를 만들지 않는다. `dfr status`를 정기적으로 보거나, 자체 모니터링(예: systemd 유닛 `dsql-fallback-replicator`, EC2 인스턴스의 상태 검사)으로 호스트를 지켜본다. `run`의 SNS 알림(`observability.sns_topic_arn`)은 `run`이 살아 있는 동안의 판정 변화를 알린다. `run`이 Kinesis 보관 기간(기본 7일)보다 오래 멈춰 있으면 그 사이의 변경을 잃고, 클론은 더 이상 돌아갈 곳이 아니다.
- 타깃은 트랜잭션 단위로 일관되지 않다. 행마다 가장 늦은 변경이 이긴다(last-writer-wins). 롤백 순간 진행 중이던 트랜잭션은 일부만 적용되었을 수 있고, 신뢰 리포트가 그 트랜잭션을 알려 준다.
- DDL은 복제하지 않는다. 타깃을 먼저 바꾸고(`dfr shell target --write`) `dfr admin mapping refresh`를 실행한다.
- 읽기 전용 셸(`--write` 없는 `dfr shell target`, `dfr shell dsql`)은 DB의 읽기 전용 세션 설정을 쓴다. 실수를 막는 장치이고, 보안 경계가 아니다(일부러 `SET`을 하면 풀 수 있고, DSQL의 터미널 세션은 전혀 막지 않는다). 무언가를 바꾸려면 `--write`를 쓴다.
- 복제 중 타깃은 외래 키를 강제하지 않는다. 롤백 점검이 고아 행을 찾는다.
- 기본 키가 없는 테이블은 복제할 수 없다. 복제 대상에서 뺀다.
- MySQL은 NaN, Infinity, 범위 밖 날짜, ±infinity를 담을 수 없다. `policy.lossy`가 처리 방법을 정한다(키 컬럼의 값은 늘 거부된다).
- DSQL은 클러스터당 CDC 스트림을 5개까지 허용하므로, 클러스터 하나에 복제기는 최대 5개다. 이 복제기들은 canary 테이블을 함께 쓴다. 복제기마다 클러스터의 모든 canary 변경을 자기 것으로 받으므로 `source.canary_schema`는 모두 같게 둔다. 해체는 다른 복제기가 canary를 쓰는 동안 그것을 남긴다.

전체 목록은 runbook의 "Known limitations"에 있다.

---

## 명령 한눈에 보기

매핑까지의 줄은 읽기만 하고 아무것도 바꾸지 않는다. SQL 셸은 `--write`가 없으면 읽기 전용 세션 설정으로 열린다. 무언가를 바꾸는 `dfr` 명령은 바꿀 내용을 보여 주고 먼저 묻는다.

| 언제 | 명령 |
|---|---|
| 다음에 할 일 | `dfr`(호스트의 상태를 읽고 명령 하나를 알려 준다) |
| 상태 | `dfr status`, `--watch`, `--wait`(READY까지), `--verbose`, `--json` |
| 복제가 시작할지, 아니면 왜 아닌지 | `dfr check` |
| 로그 | `dfr logs`(`-f`로 따라가기, `--errors`. `--since '2026-12-03 04:59 UTC'`. `--service`나 `--resync`: 한 유닛의 줄만) |
| 이 호스트에서 언제 무엇을 실행했는가 | `dfr logs --activity`(`--output`: 남겨 둔 화면 출력까지. `--since -1h`, `--grep WORD`) |
| 설정 보기 | `dfr config`(점검까지), `dfr config KEY`(값과 그 값을 정한 파일) |
| 매핑 | `dfr status --tables`(`--verbose`: 모든 테이블) |
| 타깃이나 DSQL의 SQL 셸(복제기와 같은 계정과 TLS) | `dfr shell target`, `dfr shell dsql`: 기본은 읽기(강제하지 않는다). 읽기 전용 세션 설정으로 연 psql이나 mysql. 실수를 막는 장치이고 보안 경계가 아니다. 바꾸려면 `--write`. `-c "SELECT ..."`, 파일은 `< file.sql` |
| 준비 명령 출력 | `dfr setup`(터미널에서는 관리용 셸의 블록, 스크립트는 `dfr setup \| less`), 또는 `dfr setup cloudformation`, `dfr setup sql` |
| 설치·업그레이드 | `sudo sh ~/dfr/deploy/install.sh`(업그레이드: runbook, Upgrading the replicator) |
| 설정 작성 | `dfr configure`(`--example`: 모든 설정, 출력만 한다) |
| 설정 변경 | `dfr config set KEY=VALUE`(`KEY+=ITEM`, `KEY-=ITEM`, `KEY=`), `dfr config set-password <variable>` |
| 관리용 셸에서 스크립트 실행 | `cd ~/dfr-setup && ./dfr-run clone`(`prepare`, `stream`, `teardown`도 같다. `target.existing`이면 `cd ~/dfr-setup && ./dfr-run access`). `cd ~/dfr-setup && ./dfr-fetch clone`은 읽어 보도록 받기만 한다 |
| 복제 시작, 또는 설정 변경 적용 | `dfr start`(필요하면 타깃을 준비하고, 점검하고, 돌고 있는 `run`은 다시 시작한다) |
| 복제 중지 | `dfr stop`(`--disable`: 부팅 때도) |
| 시험 실행 / 롤백 | `dfr rollback --dry-run` / `dfr rollback`(터미널에서는 묻는다). 스크립트는 `dfr rollback --apply --yes --reason "..."` |
| 테이블을 DSQL과 대조 | `dfr verify --tables schema.table` |
| 적용하지 못한 레코드 | `dfr admin dlq`, `dfr admin dlq replay --id 17` / `--all` |
| DSQL의 새 테이블 | `dfr admin mapping refresh` |
| 테이블을 DSQL과 같게 만들기(**타깃을 덮어쓴다**) | `dfr admin resync --tables schema.table`(바뀔 내용을 보여 준 뒤 묻는다) |
| 재시작 멈춤 풀기 | `dfr start`(재시작이 왜 멈췄는지 보여 준 뒤 멈춤을 푼다) |
| fallback 해체 | `dfr teardown`, 그다음 `cd ~/dfr-setup && ./dfr-run teardown` |
| 모든 명령 | `dfr --help`, `dfr admin --help` |
