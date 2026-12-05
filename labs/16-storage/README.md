# 실습 16. 파티션은 파일이다 — 세그먼트 · 컴팩션

브로커 `b1` 의 데이터 폴더를 열어 파티션이 폴더, 세그먼트가 파일인 것을 보고, `kafka-dump-log.sh` 로 배치 · 인덱스를 엽니다. 컴팩션 토픽에 같은 키로 여러 번 써서 키마다 마지막 값만 남는 것을 봅니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **노드 여섯이 아직 없거나 클러스터가 망가졌으면** — 내 서버에서 아래 세 줄로 여섯을 처음부터 포맷하고 켠 뒤 실습 16 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · `--fresh` = 노드 여섯의 데이터를 지우고 다시 · 1 ~ 2분).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh --fresh
> source ~/.bashrc
> ```
>
> 실습 14 를 건너뛰었으면 ① 에서 볼 `r3` 토픽을 먼저 만듭니다.
>
> ```bash
> kafka-topics.sh --bootstrap-server $BS --create --topic r3 --partitions 3 --replication-factor 3
> seq 1 1000 | kafka-console-producer.sh --bootstrap-server $BS --topic r3
> ```

### ① 파티션 = 폴더

브로커 b1 의 데이터 폴더를 봅니다. 토픽-파티션마다 폴더가 하나씩이고, 폴더 안은 세그먼트 파일입니다.

```bash
ls ~/cluster/b1 | grep -v -e __consumer_offsets -e checkpoint      # 이 둘은 빼고
ls -1 ~/cluster/b1/r3-2 | head -3                 # 세그먼트 파일 셋
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `ls ~/cluster/b1 \| grep -v -e __consumer_offsets -e checkpoint` | b1 의 데이터 폴더(`log.dirs`) 안을 봅니다. 토픽-파티션마다 폴더가 하나 — `r3-2` 는 'r3 토픽의 2번 파티션' 입니다. `grep -v -e … -e …` 는 둘 중 하나라도 든 줄을 뺍니다 — 그룹 오프셋 토픽 `__consumer_offsets` 의 폴더 50개와 브로커가 쓰는 기록 파일(`…-checkpoint`) 넷. |
| `__cluster_metadata-0` | 브로커도 메타데이터 로그를 한 벌 가집니다 — 실습 13 에서 Observer 로 가져가던 그것. `meta.properties` 는 실습 13 의 포맷이 적은 파일(클러스터 ID · node.id)입니다. |
| `ls -1 ~/cluster/b1/r3-2 \| head -3` | 한 파티션의 파일을 한 줄에 하나씩(`-1`) 앞의 셋만(`head -3`). 세그먼트 하나는 이름이 같은 파일 셋 — `.log`(레코드) · `.index`(오프셋 → 파일 위치) · `.timeindex`(시각 → 오프셋). 그 뒤의 `leader-epoch-checkpoint` 는 리더 에포크마다 시작 오프셋을 적은 것(실습 15 의 잘라내기에 씀)입니다. |

나와야 할 화면 (예시)

```text
__cluster_metadata-0
meta.properties
r3-0
r3-1
r3-2
safe-0
00000000000000000000.index
00000000000000000000.log
00000000000000000000.timeindex
```

**확인** — 토픽-파티션 폴더가 있고, 그 안에 .log · .index · .timeindex 가 있으면 됩니다.

### ② 세그먼트 — 이름은 첫 오프셋

세그먼트를 1MB 로 줄인 seg 토픽에 100바이트 × 3만 건을 보내고, 파일이 몇 개로 나뉘는지 봅니다.

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic seg --replication-factor 3 \
  --config segment.bytes=1048576                   # 1MB 마다 새 세그먼트 (최소값)
kafka-producer-perf-test.sh --topic seg --num-records 30000 --record-size 100 --throughput -1 \
  --command-property bootstrap.servers=$BS
wc -c ~/cluster/b1/seg-0/*.log                    # 파일마다 바이트 수
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--config segment.bytes=1048576` | 이 토픽의 세그먼트를 1MB 마다 새 파일로 나눕니다(기본 1GB · 4.x 에서 줄일 수 있는 최소가 1MB). 실습에서 파일이 여러 개로 나뉘는 것을 보려는 값이고, 현업은 기본값을 씁니다. |
| `kafka-producer-perf-test.sh … --throughput -1` | 1회차의 부하 도구 — 100바이트 레코드 3만 건을 속도 제한 없이(`-1`) 보냅니다. 3MB 쯤이라 세그먼트가 넷으로 나뉩니다. |
| `wc -c ~/cluster/b1/seg-0/*.log` | 세그먼트의 `.log` 파일마다 바이트 수(`-c`)와 합(`total`). 이름 20자리 = 그 파일의 첫 오프셋(베이스 오프셋)이라, 찾는 오프셋이 어느 파일에 있는지 이름만으로 압니다. 1MB 를 넘기 전에 다음 파일로 넘어가고, 마지막 파일이 지금 쓰는 액티브 세그먼트입니다. |

나와야 할 화면 (예시)

```text
30000 records sent, 30518.819939 records/sec (2.91 MB/sec), 472.61 ms avg latency, …
1041728 /home/ec2-user/cluster/b1/seg-0/00000000000000000000.log
1041728 /home/ec2-user/cluster/b1/seg-0/00000000000000009472.log
1041728 /home/ec2-user/cluster/b1/seg-0/00000000000000018944.log
 174207 /home/ec2-user/cluster/b1/seg-0/00000000000000028416.log
3299391 total
```

**확인** — 세그먼트 넷 — 이름(= 첫 오프셋)이 0 · 9472 · 18944 · 28416 이면 됩니다. 마지막이 쓰는 중.

### ③ kafka-dump-log 로 파일 열기

첫 세그먼트를 열어 배치 한 줄 · 레코드 한 줄 · 인덱스 몇 줄을 봅니다.

```bash
cd ~/cluster/b1/seg-0
kafka-dump-log.sh --files 00000000000000000000.log | sed -n 3p
kafka-dump-log.sh --print-data-log --files 00000000000000000000.log | sed -n 4p | cut -c1-110
kafka-dump-log.sh --files 00000000000000000000.index | head -3; cd ~
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `cd ~/cluster/b1/seg-0` | 세그먼트 파일이 있는 폴더로 갑니다 — 아래 명령은 파일 이름만 씁니다. 끝의 `cd ~` 로 홈으로 돌아옵니다. |
| `kafka-dump-log.sh --files` | 1회차의 파일 열기 도구. 옵션 없이는 배치(레코드 묶음)마다 한 줄 — 첫 · 끝 오프셋 · `producerId`(멱등 프로듀서 번호 · 값은 매번 다름) · `partitionLeaderEpoch`(그 배치를 쓴 리더의 에포크) · 파일 안 위치(`position`) · 크기. |
| `\| sed -n 3p` | 출력의 셋째 줄만 — 앞 두 줄은 파일 이름 · 시작 오프셋입니다. 다음 줄의 `sed -n 4p` 는 넷째 줄(첫 레코드). |
| `--print-data-log` | 배치 줄 아래에 레코드마다 한 줄(`\| offset: …`)을 더 찍고 값(`payload`)까지 보입니다. `cut -c1-110` 은 긴 줄의 앞 110자만. |
| `kafka-dump-log.sh --files … .index` | 인덱스 파일은 '오프셋 → .log 안 바이트 위치' 를 듬성듬성(기본 4KB 마다) 적은 것입니다. 오프셋 300 을 찾으면 295 의 위치로 바로 가서 거기서부터 읽습니다. |

나와야 할 화면 (예시)

```text
baseOffset: 0 lastOffset: 147 count: 148 … producerId: 10000 … partitionLeaderEpoch: 0 … position: 0 … size: 16277 …
| offset: 0 CreateTime: 1796488711090 keySize: -1 valueSize: 100 sequence: 0 headerKeys: [] payload: YQHHN…
Dumping 00000000000000000000.index
offset: 295 position: 16277
offset: 443 position: 32554
```

**확인** — 배치 한 줄에 첫 · 끝 오프셋 · producerId · 리더 에포크가 있고, 인덱스가 '오프셋 → 파일 위치' 면 됩니다.

**막히면** — No such file 이면 cd 가 안 된 것 — 앞 단계에서 seg 를 만들었나 · ls 로 파일 이름 확인.

### ④ 컴팩션 토픽에 같은 키로 여러 번

키마다 마지막 값만 남기는 addr 토픽을 만들고, 키 셋(kang · han · kim)으로 여섯 건을 보냅니다.

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic addr --replication-factor 3 \
  --config cleanup.policy=compact --config segment.ms=10000 --config min.cleanable.dirty.ratio=0.01
printf 'kang:seoul\nhan:busan\nkim:daegu\nkang:incheon\nhan:ulsan\nkang:suwon\n' | \
  kafka-console-producer.sh --bootstrap-server $BS --topic addr --reader-config ~/key.properties
kafka-console-consumer.sh --bootstrap-server $BS --topic addr --from-beginning \
  --formatter-config ~/show.properties --max-messages 6
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--config cleanup.policy=compact` | 이 토픽은 시간 · 크기로 지우는 대신(기본 `delete`), 키마다 마지막 값만 남기고 앞의 값을 지웁니다(컴팩션). 회원별 최신 주소처럼 '키의 지금 상태' 를 담는 토픽에 씁니다. |
| `--config segment.ms=10000 --config min.cleanable.dirty.ratio=0.01` | 실습에서 빨리 보려는 두 값. 컴팩션은 액티브 세그먼트는 건드리지 않으므로 10초가 지나면 다음 쓰기에서 새 세그먼트로 넘기고(`segment.ms`), 정리 안 된 부분이 1% 만 넘어도 정리합니다(기본 50%). |
| `printf 'kang:seoul\n…' \|` | 여섯 줄을 보냅니다. `~/key.properties` 가 `:` 앞을 키로 읽습니다 — kang 셋 · han 둘 · kim 하나. |
| `--formatter-config ~/show.properties --max-messages 6` | 1회차의 보기 설정(파티션 · 오프셋 · 키를 같이 찍음)으로 여섯 건 읽고 끝. |

나와야 할 화면 (예시)

```text
Created topic addr.
Partition:0     Offset:0        kang    seoul
Partition:0     Offset:1        han     busan    ·   Offset:2  kim  daegu   ·   Offset:3  kang  incheon
Partition:0     Offset:4        han     ulsan    ·   Offset:5  kang  suwon
Processed a total of 6 messages
```

**확인** — 여섯 건이 오프셋 0 ~ 5 로 다 보이면 됩니다. 아직 정리 전이라 같은 키의 옛 값도 남아 있습니다.

### ⑤ 기다리면 키마다 마지막 값만

15초 뒤 한 건을 더 보내 세그먼트를 넘기고, 30초 기다린 뒤 처음부터 다시 읽습니다.

```bash
sleep 15; echo lee:jeju | \
  kafka-console-producer.sh --bootstrap-server $BS --topic addr --reader-config ~/key.properties
sleep 30; kafka-console-consumer.sh --bootstrap-server $BS --topic addr --from-beginning \
  --formatter-config ~/show.properties --max-messages 4
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `sleep 15; echo lee:jeju \|` | 15초 기다린 뒤 한 건 더 씁니다. 10초(`segment.ms`)가 지난 세그먼트라 이 쓰기가 새 세그먼트를 열고, 앞 여섯 건이 든 세그먼트는 닫혀 정리 대상이 됩니다. |
| `sleep 30; kafka-console-consumer.sh …` | 로그 클리너(브로커 안 정리 스레드)는 15초마다 정리할 것을 찾습니다. 30초 기다린 뒤 처음부터 다시 읽습니다. |
| `Offset:2 · 4 · 5 · 6` | 키마다 마지막 값만 남았고 오프셋은 바뀌지 않았습니다 — 지운 자리(0 · 1 · 3)는 비어 있고, 컨슈머는 빈 자리를 건너뜁니다. lee(6)는 액티브 세그먼트에 있어 정리와 상관없이 남습니다. |

나와야 할 화면 (예시)

```text
Partition:0     Offset:2        kim     daegu
Partition:0     Offset:4        han     ulsan
Partition:0     Offset:5        kang    suwon
Partition:0     Offset:6        lee     jeju
Processed a total of 4 messages
```

**확인** — 키마다 마지막 값만 남고, 오프셋은 2 · 4 · 5 · 6 그대로(사이가 빔)면 됩니다.

**막히면** — 여섯 건이 그대로면 정리가 아직 — 30초 더 기다렸다 다시 읽기 · tail ~/cluster/logs/b1/log-cleaner.log.

### ⑥ 툼스톤 — 키를 지우기 (먼저 끝났으면)

kang 의 값을 null 로 보내(툼스톤) 지웁니다. 정리 뒤 kang 은 null 로 보이다가 나중에 사라집니다.

```bash
echo kang:NULL | kafka-console-producer.sh --bootstrap-server $BS --topic addr \
  --reader-config ~/key.properties --reader-property null.marker=NULL
kafka-console-consumer.sh --bootstrap-server $BS --topic addr --from-beginning \
  --formatter-config ~/show.properties --max-messages 5
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--reader-property null.marker=NULL` | 값이 `NULL` 이면 null 로 보내라는 설정(4.4 콘솔 프로듀서). 키는 있고 값이 null 인 레코드가 툼스톤(삭제 표시)입니다. |
| `--max-messages 5` | 다섯 건 읽고 끝 — 마지막이 `kang null`. 툼스톤은 정리 뒤에도 `delete.retention.ms`(기본 1일) 동안 남아, 늦게 읽는 컨슈머도 '지워졌다' 를 알게 합니다. |

나와야 할 화면 (예시)

```text
Partition:0     Offset:2        kim     daegu
Partition:0     Offset:4        han     ulsan
Partition:0     Offset:5        kang    suwon
Partition:0     Offset:6        lee     jeju
Partition:0     Offset:7        kang    null
```

**확인** — kang 의 마지막 값이 null 로 보이면 됩니다. delete.retention.ms(기본 1일)가 지나면 그 툼스톤도 정리됩니다.

[← 실습 15](../15-durability/README.md) · [전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md) · [실습 17 →](../17-reassign/README.md)
