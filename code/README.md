# 자바로 보내고 읽기

스터디의 코드 장에 나온 프로듀서 · 컨슈머 그대로입니다. 콘솔 명령으로 한 일을 자바 코드로 하면 이 모양입니다. 빌드 도구 없이 자바 파일 하나를 바로 실행하고(단일 파일 실행), 라이브러리는 카프카 폴더에 들어 있는 `kafka-clients` 를 씁니다.

- [OrderProducer.java](OrderProducer.java) — `orders` 에 키 `kang` · 값 `cart` 한 건을 보내고, 어느 파티션 몇 번에 들어갔는지 찍습니다.
- [OrderConsumer.java](OrderConsumer.java) — 그룹 `g1` 으로 `orders` 를 읽어 파티션 · 오프셋 · 키 · 값을 찍습니다.

## 돌리기

실습 1(자바 · 카프카 깔기)과 실습 2 ①(토픽 `orders`)을 한 뒤, 내 서버에서 칩니다. 서버에 git 이 없어서 파일은 `curl` 로 받습니다.

```bash
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/code/OrderProducer.java
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/code/OrderConsumer.java
java -cp "$HOME/kafka/libs/*" OrderProducer.java
java -cp "$HOME/kafka/libs/*" OrderConsumer.java          # 다 보이면 Ctrl+C
```

나와야 할 화면 (예시 · 실습 서버에서 돌린 것)

```text
send() returned                              ← send() 가 먼저 돌아옴
partition=0 offset=12                        ← 콜백은 브로커가 받은 뒤에
partition=0 offset=0 key=null value=1        ← 컨슈머: 그룹이 읽은 자리부터
partition=0 offset=1 key=null value=2
…
```

첫 실행은 자바 파일을 컴파일하느라 몇 초 걸립니다.

## 볼 곳

- **`send() returned` 가 먼저** 찍힙니다. `send()` 는 보내기를 맡기고 바로 돌아오고, 결과는 브로커가 받은 뒤 콜백으로 옵니다.
- 컨슈머의 `subscribe` 는 읽을 토픽을 정할 뿐이고, 그룹에 들어가는 것은 첫 `poll` 때입니다.
- 커밋하는 줄이 없습니다. 기본이 자동 커밋이라 5초마다 읽은 자리가 저절로 저장됩니다. 그래서 다시 켜면 커밋한 자리부터 읽습니다.
- 그룹 `g1` 은 실습 4 에서 쓴 그룹이라, 실습 4 를 했으면 그때 읽은 자리 뒤부터 나옵니다. 처음부터 보려면 실습 4 ⑥ 처럼 되돌리거나 코드의 `group.id` 를 바꿉니다.
- 컨슈머를 `Ctrl+C` 로 끄고 바로 다시 켜면 30 ~ 45초쯤 아무것도 안 올 수 있습니다. 강제로 끈 컨슈머는 그룹에서 바로 빠지지 않고, 브로커가 45초(`session.timeout.ms`) 동안 기다린 뒤에 파티션을 다시 나누기 때문입니다.
