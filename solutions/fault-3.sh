#!/usr/bin/env bash
# 카프카 스터디 3회차 실습 18 — 장애 만들기 (ready-3.sh 가 ~/fault-3.sh 로 받아 둠)
#
#   bash ~/fault-3.sh 1     장애 1 — 주문이 안 들어가요
#   bash ~/fault-3.sh 2     장애 2 — 읽기가 멈췄어요
#   bash ~/fault-3.sh 3     장애 3 — 브로커 하나가 놀아요 (먼저 끝낸 사람만)
#
# 무엇을 망가뜨리는지는 일부러 화면에 찍지 않습니다 — 원인은 실습 가이드의 '보는 순서' 로 찾습니다.
# 앞 장애에서 꺼 둔 노드가 있으면 먼저 여섯을 다 켜고 시작합니다 — 장애마다 같은 출발점.
set -uo pipefail
# shellcheck disable=SC1090
source "$HOME/cluster/nodes.sh"
export PATH=$PATH:$HOME/kafka/bin

quiet() { "$@" > /dev/null 2>&1; }
make_topic() { kafka-topics.sh --bootstrap-server "$BS" --create --if-not-exists --topic "$@" > /dev/null 2>&1; }
send() { printf "$2" | kafka-console-producer.sh --bootstrap-server "$BS" --topic "$1" > /dev/null 2>&1; }

case "${1:-}" in 1|2|3) quiet node-up c1 c2 c3 b1 b2 b3 ;; esac

case "${1:-}" in
1)
  make_topic bill --partitions 1 --replication-factor 3 --config min.insync.replicas=3
  send bill 'o1\no2\n'
  quiet node-down b3
  echo "장애 1 준비 끝 — bill 토픽에 주문(o3)을 보내 보세요"
  ;;
2)
  make_topic ledger --replica-assignment 2:3
  send ledger 'l1\nl2\nl3\n'
  quiet node-down b3
  send ledger 'l4\nl5\n'
  quiet node-down b2
  quiet node-up b3
  echo "장애 2 준비 끝 — ledger 토픽을 처음부터 읽어 보세요"
  ;;
3)
  make_topic hot --partitions 6 --replication-factor 3
  send hot 'h1\nh2\nh3\nh4\nh5\nh6\n'
  quiet node-down b3
  quiet node-up b3
  echo "장애 3 준비 끝 — hot 토픽을 보내고 읽는 일이 브로커마다 고르게 가는지 보세요"
  ;;
*)
  echo "장애 번호를 주세요 (1 · 2 · 3). 예: bash ~/fault-3.sh 1"; exit 1
  ;;
esac
