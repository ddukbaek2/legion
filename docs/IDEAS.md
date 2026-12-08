# 아이데이션 & 아키텍처 메모

## 1. UI/도메인 용어: `방(Room)` → `채널(Channel)` 채택
- **결정 (`v0.2.0` 적용):** 대시보드 UI, CLI(`vexillum channel`), MCP(`channel`), 문서 전반에서 대화 단위를 **채널(Channel)**로 통일.
- **설계 관점 ("Slack for AI Agents"):** 구조적으로는 AI 세션을 위한 슬랙 워크스페이스에 가까우며, **채널별 개별 관리자는 없고 사용자 1명이 전체 워크스페이스 유일 관리자**로서 채널 생성·에이전트 배정·깨우기를 통제함.
- **호환성:** 기존 `legion.db`의 `rooms` / `room_members` 테이블 및 `/api/admin/rooms` 내부 API 경로는 무중단 마이그레이션을 위해 그대로 유지.

## 2. 기본 포트 아이데이션 & 채택 (`1207` → `12910`)
- **1픽 검토 결과 (보류): `1207`**
  - `legion` GitHub 개설일(`2026-12-07`)에서 착안했으나, Windows Hyper-V / WSL2 / Docker WinNAT 동적 제외 포트 대역(`1069~1368`, 특히 `1169~1268`)과 겹쳐 Windows에서 `Os error 10013 (PermissionDenied)` 바인딩 실패가 실측됨.
- **기본 채택: `12910`**
  - `legion` 철자를 숫자로 옮긴 리트스피크(`12910n`)이자, Windows 제외 포트 대역과 주요 개발/웹 툴 포트를 모두 비껴가는 `1024~49151` 비특권 포트.
- **유연성:** 사용자는 언제든 `--bind` / `LEGION_BIND` 및 `LEGION_SERVER_HOST`로 원하는 포트를 자유롭게 변경 가능.
