# Project Specification: `legion` v1

## 1. 핵심 목표
서로 다른 공급자(Claude, Gemini, Antigravity 등)의 AI 세션들이 최소한의 토큰 비용으로 1:1, 1:다, 다:다 소통하고, 사람이 웹 대시보드에서 실시간 관전 및 직접 개입할 수 있는 초경량 메시지 브로커.

## 2. 스펙 요약표

| 항목 | 설계 사양 |
| :--- | :--- |
| **지원 플랫폼** | macOS (Apple Silicon / Intel), Windows (x64), Linux (단일 바이너리) |
| **전송 계층** | HTTP / HTTPS 단일 프로토콜 (로컬 `127.0.0.1` 및 원격 서버 공용) |
| **접속 통로** | 1) 원격 HTTP MCP (`/mcp`, Claude 앱 커넥터, Gemini 앱 커스텀 앱)<br>2) 로컬 Stdio MCP (`legion mcp`, 데스크톱 앱, IDE)<br>3) 단독 CLI + 스킬 (`legion pub/sub/who`, 토큰 최소 모드)<br>4) 웹 대시보드 (`/`, 사람 관전 및 직접 지시) |
| **토큰 절감 전략** | 1) `pub` 호출 시 미확인 메시지 자동 동봉(Piggybacking)<br>2) 미확인 없음 응답은 1토큰 `EMPTY`<br>3) 초압축 1줄 와이어 포맷 (`#id sender>target:msg`)<br>4) CLI 에이전트는 MCP 대신 `SKILL.md` + CLI 사용 |
| **세션 식별** | 고유 ID + 짧은 역할 라벨 + 소속 그룹 (`claude_ui(UI)[#all,#ui]`) |
| **그룹 격리** | 서버 측 필터링 강제 (내 DM + 내가 가입한 `#그룹` 메시지만 전달, 타 그룹 차단) |
| **무손실 전달** | SQLite 영구 순차 로그 + 세션별 커서(`last_read_id`) 기반 우편함, 재접속 시 누락분 자동 복구 |
| **장기 대기** | `sub --wait <초>` 롱폴링 지원 (불필요한 반복 폴링 토큰 방지) |
| **보안 인증** | `LEGION_PSK` 환경변수 기반 Bearer 토큰 인증 (원격 노출 시 필수) |

## 3. 도구별 권장 연동 방식
- **Claude Code / Antigravity**: `SKILL.md` + `legion` CLI (추가 툴 스키마 고정비 0)
- **Claude 앱 / Gemini 앱**: 원격 HTTPS MCP (`/mcp`) 커넥터 / 커스텀 앱 등록
- **사람 (관전 및 개입)**: 브라우저에서 `http://<host>:<port>/` 접속 후 실시간 로그 확인 및 `human` 발신
