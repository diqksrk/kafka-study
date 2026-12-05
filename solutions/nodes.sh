# 카프카 스터디 3회차 — 노드 여섯 도우미 (ready-3.sh 가 ~/cluster/nodes.sh 로 복사하고 ~/.bashrc 에서 읽음)
#
#   node-up c1 c2 c3     켜기 (포트가 열릴 때까지 기다림)
#   node-down b2         정상 종료 — kafka-server-stop.sh 와 같은 TERM 신호, 프로세스가 사라질 때까지 기다림
#   node-kill b3         강제 종료 — kill -9 (정리할 틈 없이)
#   nodes                여섯이 켜졌나 한 줄로
#   $BS                  브로커 셋 주소 — 명령은 --bootstrap-server $BS (하나가 꺼져도 다른 주소로)
#   $CS                  컨트롤러 셋 주소 — kafka-metadata-quorum.sh --bootstrap-controller $CS
#
# 노드: 컨트롤러 c1 c2 c3 (node.id 101 ~ 103 · 포트 9191 ~ 9193) · 브로커 b1 b2 b3 (node.id 1 ~ 3 · 포트 9091 ~ 9093)
# 설정 ~/cluster/<노드>.properties · 데이터 ~/cluster/<노드>/ · 로그 ~/cluster/logs/<노드>/server.log

export BS=localhost:9091,localhost:9092,localhost:9093
export CS=localhost:9191,localhost:9192,localhost:9193
KAFKA_CL="$HOME/cluster"

_node_ok() {
  case "$1" in
    c1|c2|c3|b1|b2|b3) return 0 ;;
    *) echo "노드 이름은 c1 c2 c3 b1 b2 b3 중 하나입니다 (받은 것: '$1')"; return 1 ;;
  esac
}

# 그 노드의 자바 프로세스 번호 — 명령줄에 cluster/<노드>.properties 가 있는 것 ([c] 는 pgrep 자신에 안 걸리게)
_node_pid() { pgrep -f "[c]luster/$1\.properties"; }

_node_port() {
  case "$1" in
    c*) echo $((9190 + ${1#c})) ;;
    b*) echo $((9090 + ${1#b})) ;;
  esac
}

node-up() {
  local n heap log base t0
  for n in "$@"; do
    _node_ok "$n" || return 1
    if _node_pid "$n" > /dev/null; then echo "$n 이미 켜져 있음"; continue; fi
    if [ ! -f "$KAFKA_CL/$n/meta.properties" ]; then echo "$n 은 아직 포맷하지 않았습니다 (kafka-storage.sh format)"; return 1; fi
    heap="-Xmx384M -Xms384M"
    [ "${n:0:1}" = c ] && heap="-Xmx160M -Xms160M"
    mkdir -p "$KAFKA_CL/logs/$n"
    # 다 켜졌다는 표시 = 이번에 server.log 에 새로 찍힌 'Kafka Server started' (컨트롤러 · 브로커 같음)
    log="$KAFKA_CL/logs/$n/server.log"
    base=0
    [ -f "$log" ] && base=$(stat -c %s "$log")
    LOG_DIR="$KAFKA_CL/logs/$n" KAFKA_HEAP_OPTS="$heap" kafka-server-start.sh -daemon "$KAFKA_CL/$n.properties"
    t0=$SECONDS
    while true; do
      [ -f "$log" ] && [ "$(stat -c %s "$log")" -lt "$base" ] && base=0     # 한 시간마다 로그 파일이 바뀌면 처음부터
      if [ -f "$log" ] && tail -c +$((base + 1)) "$log" | grep -q "Kafka Server started"; then break; fi
      if ! _node_pid "$n" > /dev/null; then
        echo "$n 이 켜지다 꺼졌습니다 — tail -20 $log"; return 1
      fi
      if [ $((SECONDS - t0)) -ge 90 ]; then
        echo "$n 이 90초 안에 다 켜지지 않았습니다 — tail -20 $log"; return 1
      fi
      sleep 1
    done
    echo "$n 켜짐 (포트 $(_node_port "$n") · $((SECONDS - t0))초)"
  done
}

node-down() {
  local n pid t0
  for n in "$@"; do
    _node_ok "$n" || return 1
    pid=$(_node_pid "$n" || true)     # 꺼져 있으면 빈 값 (set -e 인 스크립트에서 불러도 멈추지 않게)
    if [ -z "$pid" ]; then echo "$n 이미 꺼져 있음"; continue; fi
    kill -TERM $pid
    t0=$SECONDS
    while _node_pid "$n" > /dev/null; do
      if [ $((SECONDS - t0)) -ge 120 ]; then echo "$n 이 2분 안에 안 꺼졌습니다 — node-kill $n"; return 1; fi
      sleep 1
    done
    echo "$n 꺼짐 (정상 종료 · $((SECONDS - t0))초)"
  done
}

node-kill() {
  local n pid
  for n in "$@"; do
    _node_ok "$n" || return 1
    pid=$(_node_pid "$n" || true)     # 꺼져 있으면 빈 값 (set -e 인 스크립트에서 불러도 멈추지 않게)
    if [ -z "$pid" ]; then echo "$n 이미 꺼져 있음"; continue; fi
    kill -9 $pid
    echo "$n 강제 종료 (kill -9)"
  done
}

nodes() {
  local n line=""
  for n in c1 c2 c3 b1 b2 b3; do
    if _node_pid "$n" > /dev/null; then line="$line$n:on  "; else line="$line$n:off  "; fi
  done
  echo "$line"
}
