# Telegram → Gate.io 실시간 실행기

`python -m live`로 실행합니다. 신규 메시지와 수정 메시지를 모두 받고,
`trading_message_parser`의 액션을 Gate.io USDT 무기한 선물 주문으로 변환합니다.

시작할 때 Gate API 키가 설정되어 있으면 DRY-RUN/LIVE 여부와 관계없이 선물
계좌를 한 번 조회하여 `total`, `available`, `unrealised_pnl`, 4% 여유금과
96% 주문 기준금을 로그로 출력합니다. 키가 없으면 조회를 건너뛰었다고
출력합니다. LIVE 모드에서 시작 계좌 조회가 실패하면 실행을 중단합니다.

기본값은 `GATE_LIVE_TRADING=false`인 dry-run입니다. 이 상태에서는 Telegram
메시지 수신·파싱·상태 기록만 하고 Gate.io의 주문/취소 API는 호출하지 않습니다.

실주문 전 준비:

1. 루트 `.env.example`의 Gate.io 항목을 기존 `.env`에 추가합니다.
2. 출금 권한 없이 선물 거래 권한만 가진 API 키를 사용합니다.
3. 봇 전용 Gate.io 계정/서브계정을 준비합니다.
4. dry-run 로그를 확인한 뒤에만 `GATE_LIVE_TRADING=true`와
   `GATE_DEDICATED_ACCOUNT=true`를 함께 설정합니다.

주요 안전 동작:

- BTC/ETH와 원웨이 교차 마진 포지션만 지원 (`GATE_MARGIN_MODE=cross`)
- 레버리지는 메시지 값과 `MAX_LEVERAGE` 중 더 엄격한 제한 적용
- BTC와 ETH는 각각 한 포지션씩 동시에 보유 가능
- BTC·ETH의 활성 진입 비중은 공용 시드 기준 합산 100% 이하
- 메시지/event 및 액션 중복 방지용 원자적 JSON 상태 저장
- 봇이 SQLite에 기록한 주문만 취소
- 전체 청산은 `reduce_only`와 `close=true`, 부분 청산은 `reduce_only` 사용
- 명확하지 않은 메시지는 주문하지 않고 `REVIEW_REQUIRED`로 기록

중단은 `Ctrl+C`를 사용합니다. Telethon 콜백에서는 읽음 처리 API를 호출하지
않으므로 메시지를 받는 것 자체로 읽음 확인을 전송하지 않습니다.

## 차수별 진입 주문

각 차수의 `비중`은 종목별 별도 시드가 아니라 진입 시점에 Gate.io에서 조회한
USDT 선물 계좌의 `total` 잔고에 대한 비율입니다. BTC와 ETH 계획이 동시에
활성화될 수 있지만 두 계획의 진입 비중 합계가 100%를 넘는 신규 계획은
거부합니다. 주문 계산에서는 `MARGIN_RESERVE_PCT=4`를 먼저 제외하여 잔고의
96%만 사용하고, 나머지 4%는 수수료와 가격 변동을 위한 여유금으로 남깁니다.
Gate의 `available` 잔고에서도 이 여유금을 뺀 금액이 신규 주문에 충분한지
추가로 검사합니다.

차수별 주문 금액은 다음과 같이 계산합니다.

단, 정확히 1~5차 진입이고 원문 비중이 모두 20%일 때만 실행 비중을
1차 20%, 2차 25%, 3차 20%, 4차 20%, 5차 15%로 변경합니다.
그 외 차수/비중은 원문 그대로 사용합니다. 파싱 결과는 원문 비중을 유지하고,
주문 수량 계산과 LIVE/DRY-RUN 신호 상태에는 변경된 실행 비중을 사용합니다.
`entry weights` 로그에서 `source_weights`와 `execution_weights`를 비교할 수 있습니다.
총 비중(100%), 시드 여유금, 각 차수 내 가격별 균등 분할은 바뀌지 않습니다.

```text
계좌 잔고 = 진입 직전 GET /futures/usdt/accounts 응답의 total
주문 가능 시드 = 계좌 잔고 × (100 - MARGIN_RESERVE_PCT) / 100
차수 증거금 = 주문 가능 시드 × 비중 / 100
차수 명목가치 = 차수 증거금 × 메시지 레버리지
가격별 배정 금액 = 차수 명목가치 / ENTRY_GRID_POINTS
가격별 계약 수 = floor(가격별 배정 금액 / (해당 가격 × quanto_multiplier))
```

매수/매도 구간은 양 끝 가격을 포함한 기본 4개 가격
(`ENTRY_GRID_POINTS=4`)으로 균등 분할합니다. 차수 비중도 네 주문에 1/4씩
배정한 뒤 각 가격에서 계약 수를 별도로 계산합니다. 모든 진입은 GTC
지정가이며, 메시지에 TP/SL이 있으면 각 진입 주문에 같은 TP/SL을
첨부합니다. 최소 계약 수량보다 작은 개별 주문은 건너뜁니다.
