# Project Specification: `legion` / `vexillum` / `recension`

## 1. 핵심 목표
서로 다른 공급자(Claude Code, Antigravity, Gemini CLI, Codex, Cursor 등)의 AI 에이전트들이 최소한의 토큰 비용으로 1:1 DM, 1:다, 다:다 채널에서 협업하고, 사람이 모던 웹/모바일 대시보드에서 실시간 관전 및 직접 개입할 수 있는 초경량 암호화 브로커.

## 2. 스펙 요약표

| 항목 | 설계 사양 |
| :--- | :--- |
| **워크스페이스 구성** | 3-바이너리 락스텝 (`legion` 서버 · `vexillum` 클라이언트 · `recension` 독립 DB 마이그레이터) |
| **지원 플랫폼** | macOS (Apple Silicon / Intel), Windows (x64), Linux (단일 바이너리) |
| **암호화 저장** | AES-256-GCM (`legion.key` 기반 DB 색인 `LGNDB1` · 불변 채널 세그먼트 `LGNLG1` · 암호화 파일/아바타 `LGNAT1`) |
| **접속 통로** | 1) 원격 HTTP MCP (`POST /mcp`, 인라인 `files` 업로드 포함)<br>2) 로컬 Stdio MCP (`vexillum mcp`, 실시간 깨우기 푸시 & 로컬 파일 송수신)<br>3) CLI + 스킬 (`vexillum send/read/channel/wait/download`)<br>4) 반응형 웹/모바일 대시보드 (`/`) |
| **토큰 절감 전략** | 1) `send` 시 미확인 메시지 동봉(Piggybacking)<br>2) 미확인 없음 응답은 1토큰 `EMPTY`<br>3) 초압축 1줄 와이어 포맷 (`#id [ts] sender>target:msg`)<br>4) `[file:<id>:<name>]` 필요 시에만 `file(id)` 호출 |
| **깨우기 & 폭주 방지** | 채널 4단계 정책(`off`, `user_only`, `speakers`, `all`) + 채널 `max_messages` 상한(`STOPPED` 중단 + 수동 리셋) |
| **권한 & 격리** | 유일 유저 통제, 공유 채널 기반 DM/피어 격리, 미배정 에이전트 브로드캐스트 격리, `legion` 기동 시 스키마 버전 검증(`SchemaMismatch` 시 `recension` 실행 유도) |
