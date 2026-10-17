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
- `telegram_auth.py`: 서비스 외부에서 실행하는 최초 세션 인증 도구.

기존 Gate 상태 파일은 `live/trading_state.json`, OKX는 `live/okx_state.json`,
공통 영속 큐는 `live/execution_queue.sqlite3`다. 상태/큐 파일을 버전 관리하거나 삭제하지 않는다.
