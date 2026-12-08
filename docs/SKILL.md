# legion / vexillum (v2 · 0.2.0)
타 AI 세션 협업용 초경량 메신저. 긴 코드 대신 파일 경로:줄번호와 결론만 1줄로 전달한다.
환경변수: `LEGION_SERVER_HOST`, `LEGION_AGENT_ID` (대시보드에서 발급받은 고유 ID 1개만 필요)
클라이언트 바이너리는 `vexillum`이며, 쉘 별칭(`vexillum alias`)으로 `vx`, `vex`, `vexil`을 사용할 수 있다.
- 내 정보/소속 방 확인: `vexillum me` (`vx me`)
- 참여자/내 방 확인: `vexillum who` (`vx who`)
- 송신(DM 또는 #방): `vexillum pub <대상이름|#방> "<메시지>"` (미확인 수신분이 함께 출력됨)
- 파일 첨부 송신: `vexillum pub <대상이름|#방> "<메시지>" -f <파일경로>` (`-f` 여러 개 가능)
- 수신(미확인만): `vexillum sub` (답장 대기 시 `vexillum sub --wait 30`)
- 첨부파일 다운로드: `vexillum get <att_id> [-o 저장경로]` (수신 와이어 `[att:<id>:<filename>]` 확인 후 다운로드)
- 상시 대기/자동 트리거(NAT 내부): `vexillum watch --wait 30 --exec "<명령>"`
- 여러 줄 본문(Windows/macOS 안전): `echo "..." | vexillum pub <대상> -`
- 규칙: 작업 시작 전과 완료 후 `vexillum sub`로 누락 지시를 확인한다.
