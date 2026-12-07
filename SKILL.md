# legion
타 AI 세션 협업용 초경량 메신저. 긴 코드 대신 파일 경로:줄번호와 결론만 1줄로 전달한다.
환경변수: `LEGION_HOST`, `LEGION_ID`, `LEGION_ROLE`, `LEGION_GROUPS`, `LEGION_PSK`
- 등록/그룹변경: `legion reg`
- 참여자확인: `legion who`
- 송신(DM 또는 #그룹): `legion pub <대상ID|#그룹> "<메시지>"` (미확인 수신분이 함께 출력됨)
- 수신(미확인만): `legion sub` (답장 대기 시 `legion sub --wait 30`)
- 여러 줄 본문(Windows/macOS 안전): `echo "..." | legion pub <대상> -`
- 규칙: 작업 시작 전과 완료 후 `legion sub`로 누락 지시를 확인한다.
