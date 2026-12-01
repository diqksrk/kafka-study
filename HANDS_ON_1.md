# 실습 가이드 — 카프카 스터디 1회차

내 서버(EC2)에 카프카 4.4.0 을 직접 깔고, 토픽에 보내고 읽으며 파티션 · 오프셋 · 컨슈머 그룹을 눈으로 봅니다. 실습마다 단계가 있고, 마지막 실습 6 은 일부러 망가뜨린 고장의 원인을 찾습니다.

| 실습 | 하는 일 |
|---|---|
| 0. 준비 | 압축 풀기, 내 서버로 들어가기, 서버 둘러보기 |
| 1. 직접 깔기 | Java 21 · 카프카 받기 · 지문 확인 · 설정 · 포맷 · 브로커 켜기 |
| 2. 토픽 · 파티션 · 오프셋 | 토픽 만들기 · 디스크의 파티션 폴더 · 보내고 읽기 · 끝 오프셋 · .log 파일 |
| 3. 키와 파티션 | 키 없이 · 키 붙여서 · 파티션을 늘리면 · 많이 보내기 |
| 4. 컨슈머 그룹 | 한 그룹에 둘 · 하나가 나가면 · 다른 그룹 · 랙 · 처음으로 되돌리기 |
| 5. 다 같이 한 그룹 | kafka-host 서버의 브로커에 모두가 같은 그룹으로 · 내 서버에서 그룹 보기 |
| 6. 고장 찾기 | 보냈는데 안 와요 · 둘 중 하나만 일해요 · (먼저 끝났으면) 보낸 것이 사라졌어요 |

## 실습 0. 준비

1:1 메시지로 **`kafka-study.zip`** 을 받아 **다운로드 폴더**에 저장합니다. 안에 내 서버의 열쇠(`key.pem`)와 주소 파일(`ssh_config`)이 들어 있습니다. 명령은 누구나 같습니다. 이름이나 아이디를 바꿔 칠 곳은 없습니다.

이 문서와 실습 가이드 PDF 는 공개 저장소 <https://github.com/diqksrk/kafka-study> 에도 있습니다. 열쇠와 주소 파일은 저장소에 없고 압축에만 있습니다.

### ① 압축 풀고 내 서버로

내 PC 에 맞는 것 하나만 합니다.

**Windows** — PowerShell 에서 한 줄씩 (셋째 줄은 `too open` 이 나올 때만):

```powershell
Expand-Archive "$HOME\Downloads\kafka-study.zip" -DestinationPath $HOME -Force
ssh -F $HOME/kafka-study/ssh_config kafka                    # 내 서버로 들어감
icacls $HOME\kafka-study\key.pem /inheritance:r /grant:r "$($env:USERNAME):(R)"   # too open 일 때만
```

**Mac** — 터미널에서 한 줄씩:

```bash
unzip -o ~/Downloads/kafka-study.zip -d ~
chmod 600 ~/kafka-study/key.pem                     # 키 파일은 나만 읽게 (안 하면 ssh 가 거절)
ssh -F $HOME/kafka-study/ssh_config kafka           # 내 서버로 들어감
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `Expand-Archive … -DestinationPath $HOME` | 받은 zip 을 내 홈 폴더에 풀기 |
| `ssh -F <파일> kafka` | 접속 설정 파일을 읽어 그 안의 kafka(내 서버)로 |
| `icacls … /grant:r` | 키 파일을 나만 읽게 (too open 일 때만) |
| `#` | 주석 — 셸은 무시하는 안내 글 |
| `unzip -o … -d ~` | 받은 zip 을 홈에 풀기 (-o = 덮어쓰기) |
| `chmod 600` | 키 파일을 나만 읽고 쓰게 |

나와야 할 화면 (예시)

```text
PS> ssh -F $HOME/kafka-study/ssh_config kafka
Warning: Permanently added '…' (ED25519) to the list of known hosts.
   ~\_  ####_        Amazon Linux 2023
[ec2-user@user1 ~]$                ← 내 아이디가 보이는 프롬프트
```

**확인** — 프롬프트가 [ec2-user@내 아이디 ~]$ 로 바뀌면 됩니다. 오늘 명령은 모두 이 서버 안에서 칩니다.

**막히면** — Windows: Permissions … too open 이면 icacls 줄을 치고 다시 ssh · Connection timed out 이면 회사 망인지 확인. Mac: Safari 가 압축을 이미 풀었으면 unzip 대신 mv ~/Downloads/kafka-study ~ · UNPROTECTED 면 chmod 줄부터.

### ② 내 서버 둘러보기

접속한 서버에서 이름 · CPU · 메모리 · kafka-host 주소를 보고, 자바가 아직 없는 것을 봅니다.

```bash
hostname                                            # 내 아이디
nproc; free -h | head -2                            # CPU 수 · 메모리
getent hosts kafka-host                             # 실습 5 에서 다 같이 붙을 서버
java -version                                       # 아직 없음 — 실습 1 에서 깖
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `getent hosts kafka-host` | 이 이름이 어느 IP 인지 (/etc/hosts) |
| `;` | 한 줄에 명령 여럿을 차례로 |
| `\|` | 앞 명령의 출력을 뒤 명령으로 넘김 |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ hostname
user1
2
               total        used        free      shared  buff/cache   available
Mem:           3.7Gi       …
172.31.…       kafka-host
-bash: java: command not found
```

**확인** — 내 아이디 · CPU 2 · 메모리 약 3.7Gi · kafka-host 주소가 나오고 java 는 없으면 됩니다. 빈 서버에서 시작합니다.

- 터미널은 Windows 는 **Windows Terminal + PowerShell**, Mac 은 기본 **터미널**입니다. 새 탭은 Windows `Ctrl+Shift+T`, Mac `Cmd+T` 이고, 새 탭마다 `ssh -F $HOME/kafka-study/ssh_config kafka` (Windows 는 `ssh -F $HOME\kafka-study\ssh_config kafka`) 로 내 서버에 들어갑니다.
- 실습 0 의 ① 만 내 PC 에서 치고, **나머지 명령은 모두 내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다.
- 줄 끝이 `\` 인 명령은 다음 줄과 이어지는 한 명령입니다. 두 줄을 한꺼번에 복사해 붙여 넣습니다. `#` 뒤는 설명이라 같이 붙여 넣어도 됩니다.
- 켜 둔 프로듀서 · 컨슈머는 `Ctrl+C` 로 끕니다. 프롬프트가 다시 보이면 꺼진 것입니다.
- 콘솔 컨슈머를 켤 때마다 맨 위에 `The consumer rebalance protocol (KIP-848) is production-ready! …` 한 줄이 나옵니다. 새 기능 안내문이라 그대로 두면 됩니다.

**읽는 법** — 단계마다 **할 일 → 명령 → 나와야 할 화면 → 확인** 순서입니다. 나와야 할 화면은 예시라서 오프셋 · ID · 시각 · 파티션 번호(키가 없는 레코드)는 사람마다 다릅니다.

---

## 실습 1. 내 서버에 카프카를 직접 깔기

빈 서버에 자바(Amazon Corretto 21)와 카프카 4.4.0 을 깔고, 설정 한 줄을 고치고, 저장소를 포맷하고, 브로커를 켭니다. `sudo` 는 ① 한 번뿐이고 나머지는 `ec2-user` 그대로 칩니다.

### ① Java 21 깔기

카프카 브로커는 자바 프로그램입니다. Amazon Corretto 21 을 깔고 판을 봅니다.

```bash
sudo dnf install -y java-21-amazon-corretto-headless     # 1분 안쪽
java -version
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sudo dnf install -y` | 관리자 권한으로 설치 · -y = 묻지 않고 |
| `java-21-amazon-corretto-headless` | 아마존 자바 21 (화면 없는 서버용) |

나와야 할 화면 (예시)

```text
Complete!
[ec2-user@user1 ~]$ java -version
openjdk version "21.0.13.1" 2026-11-17 LTS
OpenJDK Runtime Environment Corretto-21.0.13.1.2 (build 21.0.13.1+2-LTS)
OpenJDK 64-Bit Server VM Corretto-21.0.13.1.2 (build 21.0.13.1+2-LTS, mixed mode, sharing)
```

**확인** — openjdk version "21… 이 나오면 됩니다. 카프카 4.x 브로커는 자바 17 이상에서만 뜹니다.

**막히면** — 판 번호(21.0.x)는 달라도 됩니다 · Complete! 전에 멈춰 보이면 1분 더 기다리기.

### ② 카프카 받고 확인

아파치 공식 주소에서 카프카 4.4.0 을 받고, 받은 파일이 공식 파일과 같은지 지문(sha512)으로 봅니다.

```bash
curl -fO https://dlcdn.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz     # 약 130MB · -f = 실패면 멈춤
sha512sum kafka_2.13-4.4.0.tgz | cut -c1-16                            # 지문 앞 16글자
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `curl -fO <주소>` | 내려받기 · -O 원래 이름 · -f 실패면 멈춤 |
| `sha512sum … \| cut -c1-16` | 파일 지문을 계산해 앞 16글자만 |

나와야 할 화면 (예시)

```text
  % Total    % Received % Xferd  Average Speed  Time    Time    Time   Current
100 129.0M 100 129.0M   0      0 447.4M      0                 0   ← 1초 안에 끝남
[ec2-user@user1 ~]$ sha512sum kafka_2.13-4.4.0.tgz | cut -c1-16
f5ceba8a265ab6bb
```

**확인** — f5ceba8a265ab6bb 가 나오면 공식 파일과 같습니다. 2.13 은 카프카를 만든 스칼라 판, 4.4.0 이 카프카 판입니다.

**막히면** — curl: (22) … 404 면 주소의 dlcdn.apache.org/kafka 를 archive.apache.org/dist/kafka 로 바꿔 다시.

### ③ 풀고 PATH 에 넣기

압축을 ~/kafka 로 풀고, 카프카 명령(bin)을 어디서든 칠 수 있게 PATH 에 넣습니다.

```bash
tar -xzf kafka_2.13-4.4.0.tgz && mv kafka_2.13-4.4.0 ~/kafka
echo 'export PATH=$PATH:$HOME/kafka/bin' >> ~/.bashrc && source ~/.bashrc
ls ~/kafka; kafka-topics.sh --version
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `tar -xzf` | .tgz 묶음 풀기 |
| `&&` | 앞 명령이 성공해야 뒤 명령을 |
| `>> ~/.bashrc` | 파일 끝에 덧붙임 (> 는 덮어씀) |
| `source ~/.bashrc` | 고친 설정을 지금 탭에 바로 적용 |
| `kafka-topics.sh --version` | 카프카 판 확인 (PATH 가 잡혔나) |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ ls ~/kafka; kafka-topics.sh --version
LICENSE  NOTICE  bin  config  libs  licenses  site-docs
4.4.0
```

**확인** — 4.4.0 이 나오면 됩니다. bin 은 명령, config 는 설정 파일, libs 는 자바 라이브러리가 든 폴더입니다.

**막히면** — command not found 면 source ~/.bashrc 를 다시 · 새 탭은 열 때 저절로 읽습니다.

### ④ 설정 한 줄 고치고 읽기

데이터를 쌓을 폴더(log.dirs)를 홈 아래로 바꾸고, 오늘 쓰는 설정 여섯 줄을 읽습니다.

```bash
sed -i 's|^log.dirs=.*|log.dirs=/home/ec2-user/kafka-data|' ~/kafka/config/server.properties
grep -E '^(process.roles|node.id|listeners|advertised.listeners|log.dirs|num.partitions)=' \
  ~/kafka/config/server.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sed -i 's\|찾을\|바꿀\|'` | 파일 안 글자를 그 자리에서 바꿈 |
| `grep -E '^(…)='` | 그 이름으로 시작하는 줄만 보기 |
| `\` | 줄 끝 — 다음 줄로 이어지는 한 명령 |

나와야 할 화면 (예시)

```text
process.roles=broker,controller              ← 한 프로세스가 브로커 + 컨트롤러
node.id=1                                    ← 이 서버의 번호
listeners=PLAINTEXT://:9092,CONTROLLER://:9093   ← 9092 는 클라이언트용 · 9093 은 컨트롤러용
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
   ↑ 남에게 '이 주소로 찾아와' 하고 알려 주는 주소 · 지금은 이 서버 안에서만 통함 (실습 5 에서 바꿈)
log.dirs=/home/ec2-user/kafka-data           ← 방금 바꾼 줄
num.partitions=1                             ← 파티션 수를 안 정하면 1
```

**확인** — log.dirs 가 /home/ec2-user/kafka-data 로 바뀌었으면 됩니다. 기본값 /tmp 는 재부팅 때 지워질 수 있는 임시 폴더입니다.

### ⑤ 저장소 포맷

클러스터 ID 를 하나 만들고, 그 ID 로 데이터 폴더를 포맷합니다 (디스크 포맷과 비슷한 첫 준비).

```bash
KAFKA_CLUSTER_ID=$(kafka-storage.sh random-uuid); echo $KAFKA_CLUSTER_ID
kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c ~/kafka/config/server.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `KAFKA_CLUSTER_ID=$( … )` | 명령 결과를 변수에 담음 |
| `kafka-storage.sh random-uuid` | 클러스터 ID 를 새로 만듦 |
| `format --standalone` | 컨트롤러가 나 하나인 저장소로 포맷 |
| `-t · -c` | 클러스터 ID · 설정 파일 |

나와야 할 화면 (예시)

```text
pJ5A_mfPRGqNyA5gjJUiUw                       ← 클러스터 ID (사람마다 다름)
Bootstrap metadata: BootstrapMetadata(records=[ApiMessageAndVersion(FeatureLevelRecord(…
Formatting dynamic metadata voter directory /home/ec2-user/kafka-data with metadata.version 4.4-IV2.
```

**확인** — Formatting … /home/ec2-user/kafka-data … 가 나오면 됩니다. --standalone 은 '컨트롤러가 나 하나' 라는 뜻입니다.

**막히면** — expected one argument 면 두 줄을 같은 탭에서 다시 · Invalid cluster.id · already formatted 면 이미 한 것.

### ⑥ 브로커 켜기

브로커를 뒤에서 켜고, 로그에서 떴다는 줄을 찾고, 데이터 폴더에 새겨진 ID 를 봅니다.

```bash
kafka-server-start.sh -daemon ~/kafka/config/server.properties      # -daemon = 뒤에서 켜기
sleep 10; grep "Kafka Server started" ~/kafka/logs/server.log
cat ~/kafka-data/meta.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sleep 10` | 10초 기다림 |
| `cat 파일` | 파일 내용을 그대로 보기 |

나와야 할 화면 (예시)

```text
[2026-11-30 08:51:46,262] INFO [KafkaRaftServer nodeId=1] Kafka Server started (kafka.server.KafkaRaftServer)
[ec2-user@user1 ~]$ cat ~/kafka-data/meta.properties
#
#Mon Nov 30 08:51:40 UTC 2026                  ← 만든 시각 · 서버 시계는 UTC (한국 −9시간)
cluster.id=pJ5A_mfPRGqNyA5gjJUiUw              ← ⑤ 의 ID
directory.id=oH3Iy8VZQWq6A73Tsgli_Q
node.id=1
version=1
```

**확인** — Kafka Server started 가 보이면 내 서버의 9092 에서 브로커가 기다리고 있습니다.

**막히면** — 아무것도 안 나오면 10초 뒤 grep 줄만 다시 · ERROR 가 보이면 tail -20 ~/kafka/logs/server.log.

---

## 실습 2. 토픽 · 파티션 · 오프셋

파티션 3개짜리 토픽 `orders` 를 만들고, 디스크의 파티션 폴더와 그 안의 `.log` 파일까지 봅니다. 명령의 `--bootstrap-server localhost:9092` 는 '내 서버의 브로커에게 묻는다' 는 뜻입니다.

### ① 토픽 만들고 보기

파티션 3개짜리 토픽 orders 를 만들고, 파티션마다 어느 브로커가 맡았는지 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-topics.sh` | 토픽을 만들고 · 보고 · 바꾸는 도구 |
| `--bootstrap-server localhost:9092` | 처음 물어볼 브로커 — 내 서버의 브로커 |
| `--create · --describe` | 만들기 · 자세히 보기 |
| `--topic orders` | 다룰 토픽 이름 |
| `--partitions 3` | 파티션 수 |

나와야 할 화면 (예시)

```text
Created topic orders.
Topic: orders  TopicId: LnKD…  PartitionCount: 3  ReplicationFactor: 1  Configs: min.insync.replicas=1,…
    Topic: orders  Partition: 0  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
    Topic: orders  Partition: 1  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
    Topic: orders  Partition: 2  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
```

**확인** — 파티션 0 · 1 · 2 세 줄이 보이면 됩니다. Leader: 1 은 그 파티션을 맡은 브로커 번호(node.id)입니다.

**막히면** — --bootstrap-server 는 '어느 브로커에 물어볼까' — 오늘은 내 서버의 localhost:9092.

### ② 디스크에서 보기

데이터 폴더에 파티션마다 폴더가 생겼는지, 파티션 폴더 안에 어떤 파일이 있는지 봅니다.

```bash
ls ~/kafka-data
ls ~/kafka-data/orders-0
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `ls ~/kafka-data` | 데이터 폴더 안 보기 (~ = 내 홈) |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ ls ~/kafka-data
__cluster_metadata-0       log-start-offset-checkpoint  orders-0  orders-2
cleaner-offset-checkpoint  meta.properties              orders-1  recovery-point-offset-checkpoint …
[ec2-user@user1 ~]$ ls ~/kafka-data/orders-0
00000000000000000000.index  00000000000000000000.log  00000000000000000000.timeindex
leader-epoch-checkpoint  partition.metadata
```

**확인** — orders-0 · 1 · 2 폴더가 보이면 됩니다. 파티션 하나 = 폴더 하나, 레코드는 .log 파일에 쌓입니다.

### ③ 세 줄 보내기

첫 줄로 콘솔 프로듀서를 켜고, > 가 뜨면 아래 세 줄을 한 줄씩 치고 Enter. 다 쳤으면 Ctrl+C.

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
hello
kafka
study
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-console-producer.sh` | 한 줄 치면 레코드 하나를 보내는 도구 |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
>hello
>kafka
>study
>^C
```

**확인** — > 뒤에 친 세 줄이 레코드 세 건으로 브로커에 갔습니다. 아무 대답이 없어도 정상입니다.

**막히면** — hello · kafka · study 세 줄에는 # 설명을 붙이지 않습니다 — 프로듀서 안에서는 # 도 글자로 보냅니다.

### ④ 처음부터 읽기

파티션 · 오프셋 · 키를 같이 보이게 하는 보기 설정 파일을 만들고, orders 를 처음부터 읽습니다.

```bash
printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > ~/show.properties   # 보기 설정
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties                # 다 보이면 Ctrl+C
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `printf "…\n…" > 파일` | 여러 줄을 파일로 저장 (> = 새로 씀) |
| `kafka-console-consumer.sh` | 토픽을 읽어 화면에 찍는 도구 |
| `--from-beginning` | 읽은 자리가 없으면 맨 처음부터 |
| `--formatter-config ~/show.properties` | 보기 설정 — 파티션 · 오프셋 · 키도 찍음 |

나와야 할 화면 (예시)

```text
The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out. …
Partition:1     Offset:0        null    hello
Partition:1     Offset:1        null    kafka
Partition:1     Offset:2        null    study
^CProcessed a total of 3 messages
```

**확인** — 세 줄이 한 파티션에 오프셋 0 · 1 · 2 로 보이면 됩니다. 파티션 번호는 사람마다 다를 수 있고, null 은 '키 없음' 입니다.

**막히면** — 맨 위 'consumer rebalance protocol (KIP-848) …' 한 줄은 안내문입니다 — 그대로 두면 됩니다.

### ⑤ 파티션마다 끝 오프셋

파티션마다 끝 오프셋을 보고, 같은 토픽을 한 번 더 읽어 봅니다.

```bash
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties --max-messages 3       # 세 건 읽고 저절로 끝
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-get-offsets.sh` | 파티션마다 끝 오프셋 (토픽:파티션:끝) |
| `--max-messages 3` | 세 건 읽고 저절로 끝 |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
orders:0:0
orders:1:3                    ← 파티션 1 의 다음 번호는 3 (0 · 1 · 2 가 찼음)
orders:2:0
Partition:1     Offset:0        null    hello            ← 다시 읽어도 그대로
Processed a total of 3 messages
```

**확인** — 끝 오프셋은 '다음에 붙을 번호' 라 세 건이면 3 입니다. 다시 읽어도 같은 세 줄 — 카프카는 읽어도 지우지 않습니다.

### ⑥ 파일 안 들여다보기 (먼저 끝났으면)

파티션 폴더의 .log 파일을 하나씩 열어, 내가 보낸 글이 어디에 어떤 모양으로 들어 있는지 봅니다.

```bash
for f in ~/kafka-data/orders-*/0*.log; do
  echo "== $f"; kafka-dump-log.sh --print-data-log --files $f | grep payload
done
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `for … do … done` | 같은 명령을 여럿에 되풀이 |
| `kafka-dump-log.sh --print-data-log --files` | 로그 파일 안의 레코드를 그대로 찍음 |

나와야 할 화면 (예시)

```text
== /home/ec2-user/kafka-data/orders-0/00000000000000000000.log
== /home/ec2-user/kafka-data/orders-1/00000000000000000000.log
| offset: 0 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 0 headerKeys: [] payload: hello
| offset: 1 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 1 headerKeys: [] payload: kafka
| offset: 2 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 2 headerKeys: [] payload: study
== /home/ec2-user/kafka-data/orders-2/00000000000000000000.log
```

**확인** — 세 줄이 한 파티션의 .log 안에 오프셋 · 시각 · 크기와 함께 있으면 됩니다. keySize: -1 은 키가 없다는 뜻입니다.

**막히면** — 파일 셋 중 둘은 비어 있는 게 정상입니다(③ 의 세 줄이 한 파티션에 갔으니).

---

## 실습 3. 키와 파티션

키가 없을 때와 있을 때 레코드가 어느 파티션으로 가는지, 파티션 수를 늘리면 같은 키가 어디로 가는지 봅니다.

### ① 키 없이 열 줄

1 부터 10 까지 열 줄을 키 없이 보내고, 파티션마다 몇 건이 됐는지 봅니다.

```bash
seq 1 10 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders     # 1~10 을 키 없이
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `seq 1 10 \|` | 1 ~ 10 을 한 줄씩 만들어 넘김 |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
orders:0:10                   ← 열 줄이 한 파티션으로 (어느 쪽인지는 사람마다)
orders:1:3
orders:2:0
```

**확인** — 열 줄이 한 파티션에 몰리면 됩니다. 키가 없으면 그 파티션에 16KB(batch.size)를 보낼 때까지 붙어 있습니다.

### ② 키를 붙여서

'키:값' 으로 읽게 하는 설정을 만들고, kang · han · kim 의 cart · pay 를 보낸 뒤 키 있는 것만 읽습니다.

```bash
printf "parse.key=true\nkey.separator=:\n" > ~/key.properties        # "키:값" 으로 읽게
printf "kang:cart\nhan:cart\nkim:cart\nkang:pay\nhan:pay\nkim:pay\n" | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --reader-config ~/key.properties                    # 읽기 설정 — '키:값' 을 나눠 보냄
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties | grep -v null    # 키 있는 것만 · 다 보이면 Ctrl+C
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--reader-config ~/key.properties` | 읽기 설정 — '키:값' 을 나눠 보냄 |

나와야 할 화면 (예시)

```text
Partition:2     Offset:0        kim     cart
Partition:2     Offset:1        kim     pay
Partition:1     Offset:3        han     cart
Partition:1     Offset:4        han     pay
Partition:0     Offset:10       kang    cart
Partition:0     Offset:11       kang    pay
```

**확인** — kang 은 0, han 은 1, kim 은 2 — 누가 해도 같은 파티션이고, 키마다 cart → pay 순서 그대로면 됩니다.

**막히면** — 오프셋 숫자와 줄 순서는 사람마다 다릅니다 · 파티션 번호만 맞으면 됩니다.

### ③ 파티션을 늘리면 (1)

새 토픽 resize(파티션 3)에 kang · han · kim 을 한 번 보내고, 파티션을 4개로 늘립니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic resize --partitions 3
printf "kang:1\nhan:1\nkim:1\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic resize --reader-config ~/key.properties
kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic resize --partitions 4    # 3 → 4
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic resize | head -1
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--alter --partitions 4` | 파티션 수 바꾸기 (늘리기만 됨) |
| `\| head -1` | 첫 줄만 |

나와야 할 화면 (예시)

```text
Created topic resize.
Topic: resize  TopicId: …  PartitionCount: 4  ReplicationFactor: 1  Configs: …
```

**확인** — PartitionCount: 4 가 보이면 됩니다. 이미 들어 있는 레코드는 원래 파티션에 그대로 있습니다.

### ④ 파티션을 늘리면 (2)

같은 키를 한 번 더 보내고 처음부터 읽습니다. 그리고 파티션을 2개로 줄여 봅니다.

```bash
printf "kang:2\nhan:2\nkim:2\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic resize --reader-config ~/key.properties
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic resize --from-beginning \
  --formatter-config ~/show.properties --max-messages 6
kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic resize --partitions 2      # 줄여 보기
```

나와야 할 화면 (예시)

```text
Partition:0     Offset:0        kang    1
Partition:0     Offset:1        han     2              ← han: 1 → 0
Partition:1     Offset:0        han     1
Partition:1     Offset:1        kang    2             ← kang: 0 → 1
Partition:1     Offset:2        kim     2              ← kim: 2 → 1
Partition:2     Offset:0        kim     1
Error while executing topic command : The topic resize currently has 4 partition(s); 2 would not be an increase.
[…] ERROR …InvalidPartitionsException: … (TopicCommand)    ← 같은 거절의 로그 두 줄 · 정상
```

**확인** — 같은 키의 1 과 2 가 다른 파티션에 있으면 됩니다. 늘리면 키의 자리가 바뀌고, 줄이기는 아예 안 됩니다.

### ⑤ 많이 보내 보기 (먼저 끝났으면)

새 토픽 spread 에 키 없이 3만 건을 한꺼번에 보내고, 파티션마다 몇 건이 됐는지 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic spread --partitions 3
kafka-producer-perf-test.sh --topic spread --num-records 30000 --record-size 100 --throughput -1 \
  --command-property bootstrap.servers=localhost:9092
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic spread
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-producer-perf-test.sh` | 많이 보내 보는 성능 시험 도구 |
| `--num-records · --record-size` | 몇 건 · 한 건 몇 바이트 |
| `--throughput -1` | 속도 제한 없이 |
| `--command-property bootstrap.servers=…` | 브로커 주소를 프로듀서 설정으로 줌 (--bootstrap-server 도 됨) |

나와야 할 화면 (예시)

```text
30000 records sent, 19404.915912 records/sec (1.85 MB/sec), 33.13 ms avg latency, 592.00 ms max latency, …
spread:0:10289
spread:1:8857
spread:2:10854
```

**확인** — 초당 만 건 넘게 나가고 세 파티션이 비슷하게 나뉘면 됩니다. 키가 없으면 16KB 씩 보내고 다음 파티션으로 옮깁니다.

**막히면** — 숫자는 서버마다 다릅니다 · 비슷하게만 나뉘면 됩니다.

---

## 실습 4. 컨슈머 그룹

터미널 탭을 **셋** 씁니다. 탭마다 같은 명령(`ssh -F … kafka`)으로 내 서버에 들어갑니다. 탭 ① · ② 는 컨슈머를 켜 두는 곳, 탭 ③ 은 명령을 치는 곳입니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

### ① 한 그룹에 컨슈머 둘

탭 ① · ② 에서 같은 그룹 g1 으로 컨슈머를 켜고, 탭 ③ 에서 누가 어느 파티션을 맡았는지 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g1 \
  --formatter-config ~/show.properties --command-property client.id=tab1       # 탭 ①

kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g1 \
  --formatter-config ~/show.properties --command-property client.id=tab2       # 탭 ②

kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1   # 탭 ③ · 그룹 보기
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--group g1` | 컨슈머 그룹 g1 로 — 파티션을 나눠 맡음 |
| `--command-property client.id=tab1` | 이 컨슈머에 붙이는 이름표 |
| `kafka-consumer-groups.sh --describe` | 그룹이 어디까지 읽었나 · 랙 · 누가 맡았나 |

나와야 할 화면 (예시)

```text
GROUP  TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID   HOST        CLIENT-ID
g1     orders  0          12              12              0    tab1-de64…    /127.0.0.1  tab1
g1     orders  1          5               5               0    tab1-de64…    /127.0.0.1  tab1
g1     orders  2          2               2               0    tab2-f57c…    /127.0.0.1  tab2
```

**확인** — 파티션 셋을 tab1 이 둘, tab2 가 하나 맡으면 됩니다. 새 그룹이라 읽은 자리(CURRENT)가 지금 끝(LOG-END)입니다.

**막히면** — Group g1 not found 거나 CURRENT-OFFSET 이 - 면 5초 뒤 다시 (켜지는 중 · 첫 커밋 전).

### ② 보내면 누가 받나

탭 ③ 에서 kang · han · kim 에게 하나씩 보내고, 탭 ① · ② 에 무엇이 오는지 봅니다.

```bash
printf "kang:a\nhan:b\nkim:c\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic orders --reader-config ~/key.properties                          # 탭 ③
```

나와야 할 화면 (예시)

```text
탭1   Partition:0        Offset:12       kang    a
탭1   Partition:1        Offset:5        han     b
탭2   Partition:2        Offset:2        kim     c
```

**확인** — kang · han 은 탭 ① 에, kim 은 탭 ② 에 오면 됩니다. 레코드는 그 파티션을 맡은 컨슈머에게만 갑니다.

### ③ 하나가 나가면

탭 ② 를 Ctrl+C 로 끄고, 탭 ③ 에서 그룹을 다시 보고 한 번 더 보냅니다.

```bash
# 탭 ② 에서 Ctrl+C — 그다음 10초쯤 뒤 탭 ③ 에서
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1
printf "kang:d\nhan:e\nkim:f\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic orders --reader-config ~/key.properties
```

나와야 할 화면 (예시)

```text
GROUP  TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID   HOST        CLIENT-ID
g1     orders  0          13              13              0    tab1-de64…    /127.0.0.1  tab1
g1     orders  1          6               6               0    tab1-de64…    /127.0.0.1  tab1
g1     orders  2          3               3               0    tab1-de64…    /127.0.0.1  tab1
탭1   kang d  ·  han e  ·  kim f            ← 셋 다 탭1 로
```

**확인** — 파티션 셋을 모두 tab1 이 맡고 d · e · f 가 다 탭 ① 에 오면 됩니다. 그룹이 다시 나눈 것(리밸런스)입니다.

### ④ 다른 그룹은 전부 받는다

탭 ② 에서 다른 그룹 g2 로 처음부터 읽습니다. 탭 ① 의 g1 은 그대로 둡니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g2 --from-beginning \
  --formatter-config ~/show.properties                                      # 탭 ②
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--group g2 --from-beginning` | 커밋이 없는 새 그룹이라 처음부터 |

나와야 할 화면 (예시)

```text
Partition:2     Offset:0        kim     cart
Partition:2     Offset:1        kim     pay
…
Partition:0     Offset:13       kang    d
                              ← 지금까지 보낸 레코드 전부
```

**확인** — g2 는 처음부터 전부 받습니다. 탭 ① 의 g1 에는 아무 변화가 없습니다 — 그룹마다 읽은 자리가 따로입니다.

### ⑤ 랙 보기

탭 ① · ② 를 모두 끄고 다섯 건을 더 보낸 뒤, g1 이 얼마나 밀렸는지 봅니다.

```bash
# 탭 ① · ② 모두 Ctrl+C — 그다음 탭 ③ 에서
seq 1 5 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1
```

나와야 할 화면 (예시)

```text
Consumer group 'g1' has no active members.
GROUP  TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
g1     orders  0          14              14              0    -            -     -
g1     orders  1          7               12              5    -            -     -
g1     orders  2          4               4               0    -            -     -
```

**확인** — 다섯 건이 몰린 파티션에 LAG 5 가 보이면 됩니다. 랙 = 끝 오프셋 − 그룹이 읽은 자리 = 아직 안 읽은 양.

### ⑥ 처음으로 되돌려 다시 읽기

g1 의 읽은 자리를 맨 처음으로 되돌리고, 탭 ① 에서 g1 으로 다시 켭니다.

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --topic orders \
  --reset-offsets --to-earliest --execute                                   # 탭 ③
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g1 \
  --formatter-config ~/show.properties                     # 탭 ① · 다 보이면 Ctrl+C
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--reset-offsets --to-earliest` | 그룹의 읽은 자리를 맨 앞으로 |
| `--execute` | 정말 바꿈 — 빼면 미리 보기(dry-run)만 |

나와야 할 화면 (예시)

```text
GROUP  TOPIC   PARTITION  NEW-OFFSET
g1     orders  0          0
g1     orders  1          0
g1     orders  2          0
탭1   Partition:0        Offset:0        null    …      ← 처음부터 전부 다시
```

**확인** — NEW-OFFSET 이 0 이 되고 g1 이 처음부터 다시 받으면 됩니다. 되돌리면 같은 레코드를 두 번 처리하게 됩니다.

**막히면** — Assignments can only be reset if the group 'g1' is inactive … 면 아직 켜진 탭이 있는 것 — 다 끄고 다시.

---

## 실습 5. 다 같이 한 그룹 — kafka-host 서버에 붙기

이번에는 모두가 `kafka-host` 서버의 브로커 하나에 같은 그룹으로 붙습니다. **② · ④ 는 각자 칩니다.** ① · ③ · ⑤ 는 `kafka-host` 서버에서만 치는 단계라 화면을 같이 봅니다. ④ 에서는 내 서버에서 `kafka-host` 의 브로커에게 그룹을 물어, 맞힌 대로 나뉘었나 봅니다.

### ① 다른 서버에서도 붙게 (kafka-host 서버에서만 — 화면을 같이 봄)

kafka-host 브로커가 알려 줄 주소를 kafka-host:9092 로 바꾸고 토픽 study(파티션 6)를 만듭니다.

```bash
sed -i 's|PLAINTEXT://localhost:9092|PLAINTEXT://kafka-host:9092|' ~/kafka/config/server.properties
kafka-server-stop.sh; while pgrep -f kafka.Kafka > /dev/null; do sleep 1; done      # 다 꺼질 때까지
kafka-server-start.sh -daemon ~/kafka/config/server.properties; sleep 10
kafka-broker-api-versions.sh --bootstrap-server kafka-host:9092 | head -1    # 새 주소로 답하나
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic study --partitions 6
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `PLAINTEXT://kafka-host:9092` | 클라이언트에게 알려 줄 주소 (advertised.listeners) |
| `kafka-server-stop.sh` | 브로커 끄기 |
| `while pgrep -f … ; do sleep 1; done` | 그 프로세스가 사라질 때까지 1초씩 기다림 |
| `kafka-broker-api-versions.sh` | 브로커 판 정보 (첫 줄에 주소) |

나와야 할 화면 (예시)

```text
WARNING: kafka-broker-api-versions.sh is deprecated …          ← 안내 · 넘어가도 됨
kafka-host:9092 (id: 1 rack: null isFenced: false) -> (        ← 브로커가 kafka-host 로 답함
Created topic study.
```

**확인** — kafka-host:9092 (id: 1 … 로 시작하는 줄이 보이고 study 토픽이 생기면 됩니다.

**막히면** — 그 줄이 localhost:9092 로 시작하면 sed 가 안 먹은 것 · 아무것도 안 나오면 브로커가 아직 안 뜬 것 — 10초 뒤 다시.

### ② 다 같이 한 그룹으로

내 서버의 탭 ① 에서 kafka-host 서버의 study 토픽을 같은 그룹 study-room 으로 읽습니다.

```bash
kafka-console-consumer.sh --bootstrap-server kafka-host:9092 --topic study --group study-room \
  --formatter-config ~/show.properties --command-property client.id=$(hostname)       # 탭 ①
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--bootstrap-server kafka-host:9092` | kafka-host 서버의 브로커로 — 다 같이 붙는 곳 |
| `client.id=$(hostname)` | 내 서버 이름을 이름표로 ($( ) = 명령 결과) |

나와야 할 화면 (예시)

```text
The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out. …
                              ← 에러 없이 기다리면 됨 (kafka-host 에서 보낼 때까지)
```

**확인** — 에러 없이 기다리면 됩니다. 내 서버의 브로커가 아니라 kafka-host 서버의 브로커에 붙은 것입니다.

**막히면** — could not be established 가 계속 나오면 Ctrl+C 후 getent hosts kafka-host 로 주소부터 확인.

### ③ kafka-host 가 보내면 (kafka-host 서버에서만 — 화면을 같이 봄)

kafka-host 서버에서 키 k1 ~ k60 으로 60건을 보냅니다. 각자 탭 ① 에 몇 번 파티션 것이 오나 봅니다.

```bash
for i in $(seq 1 60); do echo "k$i:msg-$i"; done | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic study --reader-config ~/key.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `for i in $(seq 1 60)` | 1 ~ 60 으로 키:값 60 줄 만들기 |

나와야 할 화면 (예시)

```text
탭1   Partition:4        Offset:0        k3      msg-3
탭1   Partition:4        Offset:1        k4      msg-4
…
탭1   Partition:5        Offset:0        k1      msg-1
탭1   Partition:5        Offset:1        k16     msg-16
…            ← 예: user2 라면 파티션 4 · 5 것만 (사람마다 다름)
```

**확인** — 내 탭 ① 에 몇몇 파티션의 레코드만 오면 됩니다. Partition 숫자를 봐 두세요 — 다음 단계에서 맞춰 봅니다.

**막히면** — 아무것도 안 오면 ② 가 아직 붙는 중이었거나, 사람이 파티션(6)보다 많은 것 — 다음 단계 화면에서 확인.

### ④ 내 서버에서 그룹 보기

내 탭 ② 에서 kafka-host 의 브로커에게 그룹 study-room 을 묻고, 맞힌 대로 나뉘었나 봅니다.

```bash
kafka-consumer-groups.sh --bootstrap-server kafka-host:9092 --describe --group study-room      # 탭 ②
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--bootstrap-server kafka-host:9092` | kafka-host 서버의 브로커로 — 다 같이 붙는 곳 |
| `--describe --group study-room` | 그룹 study-room 의 파티션마다 누가 · 어디까지 |

나와야 할 화면 (예시)

```text
GROUP       TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID    HOST           CLIENT-ID
study-room  study  0          10              10              0    host-9421…     /172.31.1.0    host
study-room  study  1          9               9               0    host-9421…     /172.31.1.0    host
study-room  study  2          13              13              0    user1-e2c6…    /172.31.7.19   user1
study-room  study  3          6               6               0    user1-e2c6…    /172.31.7.19   user1
study-room  study  4          14              14              0    user2-7d32…    /172.31.14.62  user2
study-room  study  5          8               8               0    user2-7d32…    /172.31.14.62  user2
← user2 라면 마지막 두 줄(4 · 5)이 내 것 — ③ 에서 탭 ① 에 온 Partition 숫자와 같음
```

**확인** — 내 아이디(CLIENT-ID) 줄의 PARTITION 이 탭 ① 에 온 파티션과 같으면 됩니다. Range 로 맞힌 것과도 같은지 봅니다.

**막히면** — 줄이 사람 수만큼 안 보이거나 LAG 가 0 이 아니면 5초 뒤 다시 · 탭 ② 가 끊겼으면 ssh 로 다시 들어가서.

### ⑤ 한 사람이 나가면 (kafka-host 서버에서만 — 화면을 같이 봄)

한 사람만 탭 ① 을 Ctrl+C 로 끕니다. 10초 뒤 kafka-host 서버에서 그룹을 다시 보고 한 번 더 보냅니다.

```bash
# 한 사람만 탭 ① 에서 Ctrl+C — 10초 뒤 kafka-host 서버에서
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group study-room
for i in $(seq 61 90); do echo "k$i:msg-$i"; done | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic study --reader-config ~/key.properties
```

나와야 할 화면 (예시)

```text
GROUP       TOPIC  PARTITION  …  CONSUMER-ID    HOST           CLIENT-ID
study-room  study  2          …  host-9421…     /172.31.1.0    host       ← user1 이 맡던 2 를 넘겨받음
study-room  study  3          …  user2-7d32…    /172.31.14.62  user2      ← user1 이 맡던 3 을 넘겨받음
…           (0 · 1 은 host, 4 · 5 는 user2 — 그대로)
```

**확인** — 나간 사람의 파티션을 남은 사람이 넘겨받으면 됩니다(누가 받을지는 이름 순). 다 보면 모두 탭 ① 을 Ctrl+C.

---

## 실습 6. 고장 찾기

고장을 띄우고, 왜 안 오는지 **원인을 각자 찾습니다.** 보는 순서는 아래 '안 올 때 보는 순서' 에 있습니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 고장 3 은 1 · 2 를 먼저 끝냈을 때 해 봅니다. 탭 셋을 그대로 씁니다.

### 고장 1 보냈는데 안 와요 (원인은 각자)

events 토픽에 다섯 건을 보낸 뒤 새 그룹 report 로 읽습니다. 왜 안 오는지 찾고, 오게 고칩니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events --partitions 3
seq 1 5 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events --group report \
  --formatter-config ~/show.properties                  # 10초 봐도 안 옴 → Ctrl+C
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group report        # 원인 찾기
```

나와야 할 화면 (예시)

```text
^CProcessed a total of 0 messages
GROUP   TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
report  events  0          5               5               0    -            -     -
report  events  1          0               0               0    -            -     -
report  events  2          0               0               0    -            -     -
```

**확인** — CURRENT-OFFSET 이 처음부터 LOG-END 와 같다는 것을 보면 원인을 찾은 것입니다. 고친 뒤 다섯 건이 오면 성공.

**막히면** — 새 그룹은 어디부터 읽기 시작하나? · 읽은 자리를 옮기는 명령은 실습 4 ⑥ 에 있습니다.

### 고장 2 둘 중 하나만 일해요 (원인은 각자)

alerts 토픽을 같은 그룹 ops 의 컨슈머 둘로 읽고 세 건을 보냅니다. 한쪽에만 오는 이유를 찾습니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alerts                  # 탭 ③
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic alerts --group ops \
  --formatter-config ~/show.properties                                   # 탭 ① 과 탭 ② 에서
printf "kang:a1\nhan:a2\nkim:a3\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic alerts --reader-config ~/key.properties                        # 탭 ③
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ops --members  # 원인
```

나와야 할 화면 (예시)

```text
탭1   Partition:0  kang a1  ·  han a2  ·  kim a3      탭2   (아무것도 안 옴)
GROUP  CONSUMER-ID              HOST        CLIENT-ID         #PARTITIONS
ops    console-consumer-26eb…   /127.0.0.1  console-consumer  1
ops    console-consumer-af20…   /127.0.0.1  console-consumer  0
```

**확인** — #PARTITIONS 가 1 과 0 이면 원인 근처입니다. 왜 하나뿐인지는 --describe --topic alerts 에 있습니다.

**막히면** — 토픽을 만들 때 무엇을 안 적었나? · 고친 뒤에는 탭 ① · ② 를 껐다 켜야 다시 나눕니다.

### 고장 3 보낸 것이 사라졌어요 (먼저 끝났으면 · 원인은 각자)

탭 ① 에서 orders 를 읽는 동안 탭 ③ 에서 환불 한 건을 보냅니다. 탭 ① 에 안 오는 이유를 찾습니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group shop \
  --formatter-config ~/show.properties                                   # 탭 ①
echo "kim:refund" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic oders \
  --reader-config ~/key.properties                                       # 탭 ③
kafka-topics.sh --bootstrap-server localhost:9092 --list                                  # 원인 찾기
```

나와야 할 화면 (예시)

```text
WARN [Producer clientId=console-producer] … {oders=UNKNOWN_TOPIC_OR_PARTITION} …
__consumer_offsets
alerts
events
oders
orders
resize · spread              ← 실제로는 한 줄에 하나씩 · spread 는 실습 3 ⑤ 를 했을 때만
```

**확인** — --list 에 만든 적 없는 토픽이 보이면 원인을 찾은 것입니다. 그 토픽의 파티션 수도 봅니다.

**막히면** — WARN 줄을 다시 읽어 보기 · 탭 ① 의 토픽 이름과 탭 ③ 의 토픽 이름을 한 글자씩 비교.

---

## 안 올 때 보는 순서

보내는 쪽에서 받는 쪽으로 네 군데를 차례로 봅니다.

| 순서 | 묻는 것 | 명령 (앞에 `--bootstrap-server localhost:9092`) | 볼 곳 |
|---|---|---|---|
| 1 | 토픽이 있나? 파티션은 몇 개? | `kafka-topics.sh --list` · `--describe --topic <이름>` | 이름 오타 · `PartitionCount` |
| 2 | 레코드가 들어왔나? | `kafka-get-offsets.sh --topic <이름>` | 파티션마다 끝 오프셋이 늘었나 |
| 3 | 그룹이 어디까지 읽었나? | `kafka-consumer-groups.sh --describe --group <그룹>` | `CURRENT-OFFSET` · `LOG-END-OFFSET` · `LAG` |
| 4 | 컨슈머가 붙어 있나? | `kafka-consumer-groups.sh --describe --group <그룹> --members` | `#PARTITIONS` 가 0 이면 노는 컨슈머 |

자주 보는 말

| 화면 | 뜻 |
|---|---|
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | 브로커가 꺼져 있음 — 실습 1 ⑥ 으로 다시 켜기 |
| `UNKNOWN_TOPIC_OR_PARTITION` | 없는 토픽 이름 — 오타인지 보기 (보내는 쪽이면 토픽이 저절로 생길 수 있음) |
| `GroupIdNotFoundException … Group … not found` | 그 이름의 그룹이 아직 없음 — 컨슈머가 켜지는 중이거나 이름 오타 |
| `Assignments can only be reset if the group … is inactive` | 그룹의 컨슈머가 켜져 있음 — 모두 끈 뒤에 되돌리기 |
| `… would not be an increase` | 파티션은 줄일 수 없음 |
| `curl: (22) The requested URL returned error: 404` | 받을 주소가 바뀜 — 실습 1 ② 의 '막히면' |

## 끝나고

내 서버에서 브로커를 끄고 나옵니다.

```bash
kafka-server-stop.sh
exit
```

서버는 스터디가 끝나면 지워집니다. 서버가 지워지면 열쇠도 쓸모가 없으니 내 PC 의 `kafka-study` 폴더와 다운로드 폴더의 `kafka-study.zip` 을 지웁니다. 열쇠 파일(`key.pem`)은 남에게 보내지 않습니다.

- Windows — `Remove-Item -Recurse -Force $HOME\kafka-study, $HOME\Downloads\kafka-study.zip`
- Mac — `rm -rf ~/kafka-study ~/Downloads/kafka-study.zip`
