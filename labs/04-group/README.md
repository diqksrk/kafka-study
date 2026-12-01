# 실습 4. 컨슈머 그룹

터미널 탭을 **셋** 씁니다. 탭마다 같은 명령(`ssh -F … kafka`)으로 내 서버에 들어갑니다. 탭 ① · ② 는 컨슈머를 켜 두는 곳, 탭 ③ 은 명령을 치는 곳입니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** · **왜 이렇게 치나** 가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **뒤처졌으면** — 내 서버에서 아래 세 줄을 치면 앞 실습을 한 번에 해 두어 실습 4 부터 할 수 있습니다([solutions/catch-up.sh](../../solutions/catch-up.sh) · 이미 한 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
> bash catch-up.sh 4
> source ~/.bashrc
> ```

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

**왜 이렇게 치나**

- **탭을 셋 여는 이유** — 켜 둔 컨슈머는 탭을 차지하고 기다립니다. 컨슈머 둘(탭 ① · ②)과 명령 칠 곳(탭 ③)이 따로 필요합니다.
- **둘 다 --group g1 인 이유** — 같은 그룹이면 파티션을 나눠 맡습니다. 한 파티션은 그룹 안의 한 컨슈머만 읽습니다.
- **client.id 를 붙이는 이유** — 그룹 화면의 CLIENT-ID 칸에 나올 이름표입니다. 안 주면 둘 다 console-consumer 라 누가 누군지 모릅니다.
- **CURRENT 가 LOG-END 와 같은 이유** — 새 그룹은 켜진 순간의 끝부터 읽습니다(기본값 latest). 그래서 랙이 0 입니다.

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

**왜 이렇게 치나**

- **탭 ③ 에서 보내는 이유** — 탭 ① · ② 는 컨슈머가 차지하고 있습니다.
- **키를 붙여 보내는 이유** — 실습 3 에서 kang 0 · han 1 · kim 2 를 봤으니, ① 의 그룹 화면으로 어느 탭에 올지 미리 맞혀 볼 수 있습니다.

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

**왜 이렇게 치나**

- **10초쯤 기다리는 이유** — 컨슈머가 나가면 그룹이 파티션을 다시 나눕니다(리밸런스). 몇 초 걸립니다.
- **한 번 더 보내는 이유** — 다시 나눈 뒤 정말 tab1 이 셋 다 받는지 봅니다.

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

**왜 이렇게 치나**

- **다른 그룹 g2 로 읽는 이유** — 그룹마다 읽은 자리를 따로 적습니다. 서비스마다 같은 토픽을 처음부터 따로 다 읽는 방법입니다.
- **--from-beginning 이 먹는 이유** — g2 는 처음 보는 그룹이라 읽은 자리(커밋)가 없습니다. 커밋이 있는 그룹에 주면 효과가 없습니다.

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

**왜 이렇게 치나**

- **탭 ① · ② 를 끄는 이유** — 켜져 있으면 바로 읽어 가서 랙이 0 입니다. 꺼 둬야 밀린 양이 보입니다.
- **LAG 5 가 한 줄에만 있는 이유** — 키 없이 보낸 다섯 건이라 한 파티션에 몰립니다(실습 3 ① 과 같음).
- **has no active members** — 다 껐으니 지금 그룹에 컨슈머가 없다는 안내입니다 — 정상.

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

**왜 이렇게 치나**

- **다 끈 지금 하는 이유** — 되돌리기는 그룹에 켜진 컨슈머가 없을 때만 됩니다. 켜진 컨슈머가 있으면 읽은 자리를 곧 다시 적어 버리기 때문입니다.
- **--execute 를 붙이는 이유** — 빼면 바뀔 자리만 보여 주고(미리 보기) 실제로는 안 바꿉니다. 실수로 바꾸지 않게 한 안전장치입니다.
- **--to-earliest** — 남아 있는 것 중 맨 앞으로. 다른 곳으로도 됩니다 — `--to-latest` · `--to-offset` · `--to-datetime` · `--shift-by`.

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

[← 실습 3](../03-key/README.md) · [전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md) · [실습 5 →](../05-together/README.md)
