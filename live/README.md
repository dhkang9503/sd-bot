# Live runtime

운영/설정/복구/진단 안내는 [저장소 README](../README.md)를 기준으로 한다.

- `trading_message_parser.py`: 공통 액션 해석.
- `dispatcher.py`: SQLite 영속 배포·거래소별 asyncio 큐/실행기.
- `action_executor.py`: 공통 거래 정책·계약 lot 기반 주문 실행.
- `exchange.py`: 계약 사양·공통 거래소 오류.
- `gateio_client.py`, `okx_client.py`: 거래소 API/수량/응답 어댑터.
- `entry_grid.py`: 항상 균등 분할, 최소 주문 충족 시 분할 수 조정.
- `entry_submission.py`, `entry_amendment.py`, `trigger_submission.py`, `market_exit.py`:
  초기 진입·수정·보호 주문·시장가 종료의 영속 진행 기록.
- `state_store.py`: 거래소별 기존 JSON 상태·주문 소유권·완료 액션 기록.
- `runtime.py`, `recovery.py`: 독립 시작 절차·recover_msg 복구·완료 추적.
- `logging_setup.py`: 비동기 한 줄 JSON 로그·문맥·민감 정보 제거.
- `profit_transfer.py`: 종료 포지션 순손익 정산·이체 기준·내부이체 진행 기록.
- `telegram_auth.py`: 서비스 외부에서 실행하는 최초 세션 인증 도구.

기존 Gate 상태 파일은 `live/trading_state.json`, OKX는 `live/okx_state.json`,
공통 영속 큐는 `live/execution_queue.sqlite3`다. 상태/큐 파일을 버전 관리하거나 삭제하지 않는다.

## 종료 수익 보관

```dotenv
GATE_PROFIT_TRANSFER_ENABLED=true
OKX_PROFIT_TRANSFER_ENABLED=true
PROFIT_TRANSFER_PCT=50
```

두 기능 플래그는 기본 `false`, 비율은 기본 `50`이며 0 초과 100 이하만 허용한다.
각 거래소의 LIVE 실행 설정도 켜져 있어야 동작한다. Gate는 USDT 선물만 지원한다.
Gate는 Wallet 읽기·쓰기, OKX는 Transfer 권한이 필요하다. 외부 출금 권한은 사용하지 않는다.

- Gate: `/futures/usdt/position_close`의 총 `pnl` 기준, 선물 → 현물 지갑.
- OKX: `/api/v5/account/positions-history`의 `realizedPnl` 기준, 거래 → 자금 계정.
- 기능 활성화 후 이 코드가 신규 진입 주문을 시작하는 계획만 등록한다. 이미 보유한 포지션,
  기존 미체결 진입 계획·진행 중 제출 기록·과거 종료 이력에는 소급 적용하지 않는다.
  등록된 계획은 재시작·가격 수정·recover 메시지 매핑 후에도 적용 대상을 유지한다.
  무포지션에서 recover로 실제 신규 주문을 시작하면 새 적용 대상이다.
- 포지션과 주문을 정리한 다음 중간 반익까지 포함한 순실현손익을 정산한다.
  최신 누적 스냅샷만 사용하고 수수료·펀딩을 다시 차감하지 않는다. 전체 체결 수량과
  히스토리의 누적 종료 수량이 일치하고, 두 번의 조회에서 이력이 안정돼야 금액을 확정한다.
- Gate는 각 종료 포지션의 양수 순수익에만 비율을 적용한다. 다른 포지션의 손실은 차감하지 않는다.
  OKX는 누적 순손익의 이전 최고치를 넘는 부분에 비율을 적용한다.
  예: `+100, -80, +100 USDT` 종료 시 50% 이체액은 Gate `50, 0, 50 USDT`, OKX `50, 0, 10 USDT`다.
  이미 정산된 기록 또는 금액이 확정된 이체는 다시 계산하지 않는다.
  입출금은 손익에 더하지 않는다. 소수점 8자리 아래 잔액은 다음 정산으로 이월한다.
- 반익만으로는 이체하지 않는다. 거래소 TP/SL이나 수동 전량 종료는 유휴 실행기가
  약 30초마다 감지한다. 종료 이력이 확인되면 해당 계획의 소유 주문을 취소하고
  취소 중 추가 체결된 포지션도 기존 시장가 종료 절차로 정리한다.
- 이체 전 BTC/ETH 포지션·지정가·조건 주문과 미완료 제출 기록이 없는지 확인한다.
  수동 주문을 임의 취소하지 않는다. 수동 추가 진입 등으로 수량이 일치하지 않으면 정산을 보류한다.
- 적용 대상·누적 손익·최고치·정산 금액·이체 상태는 거래소별 기존 JSON 상태의
  `profit_transfers`에 원자적으로 저장한다. 별도 상태 경로/배포 보존 설정은 필요 없다.
  비율은 계획 등록 시 저장하며, 이미 등록된 계획의 비율은 환경변수 변경으로 바뀌지 않는다.

새 픽과 재시작 시 주문 복구는 이전 정산이나 이체를 기다리지 않는다. 정산/이체는
거래소별 실행기에 처리할 거래 작업이 없을 때 실행한다. 거래소에 남은 포지션이나
주문이 있으면 이체는 기다린다. Gate의 수량 불일치 건은 보류해도 이후 포지션은
별도로 정산한다. OKX의 누적 최고치 정산은 기존 순서를 유지한다.
이체 요청 응답만으로 완료 처리하지 않고 별도의 상태 조회로 금액·경로·ID를 확인한다.
요청이 거절됐음이 확인된 경우에만 재시도한다.

Gate 이체 POST는 사용자 지정 ID를 지원하지 않는다. 응답 유실로 `tx_id`를 확보하지 못한
경우 중복 이체를 막기 위해 자동 재전송하지 않고 해당 정산을 확인 대기로 남긴다.
실제 이체 내역과 서버 상태를 대조한 뒤 복구해야 하며 상태를 삭제해서 우회하지 않는다.
OKX는 저장한 `clientId`로 조회하지만, 조회 결과가 없다는 이유만으로 재전송하지 않는다.

진단 액션에는 `profit_transfers`가 포함된다. 주요 이벤트는
`PROFIT_SETTLEMENT_STARTED`, `PROFIT_HISTORY_PENDING`, `PROFIT_HISTORY_VOLUME_PENDING`,
`PROFIT_SETTLED`, `PROFIT_TRANSFER_REQUESTED`, `PROFIT_TRANSFER_COMPLETED`,
`PROFIT_TRANSFER_UNCONFIRMED`, `PROFIT_SETTLEMENT_ERROR`다.

