---
trigger: always_on
description: legion 프로젝트 Git 브랜치(dev/release) 및 버전 태깅 워크플로우 규칙
---

# Git 브랜치 및 릴리즈 규칙

## 브랜치 구성
- `dev`: 기본 개발 브랜치. 모든 기능 개발, 리팩토링, 버그 수정, 문서 갱신은 반드시 `dev`에서 수행한다.
- `release`: 안정화/배포 전용 브랜치(저장소 기본 브랜치). `release`에 직접 개발 커밋을 하지 않으며, `dev`에서 충분한 테스트를 거친 뒤 **사용자가 명시적으로 릴리즈를 지시한 경우에만** 머지한다.

## 버전 관리 및 태깅
- 버전 체계는 SemVer(`MAJOR.MINOR.PATCH`)를 따르며, 시작 릴리즈 버전은 `0.0.1`이다.
- 태그는 `v<MAJOR.MINOR.PATCH>` 형식(예: `v0.0.1`)의 annotated tag로 `release` 브랜치의 머지 커밋에 부여한다.
- `Cargo.toml`의 `workspace.package.version`이 단일 버전 기준이며, 서버(`legion`)와 클라이언트(`vexillum`)는 한쪽만 패치되더라도 **무조건 동일한 버전을 락스텝(Lockstep)으로 유지**한다. 서버(`crates/legion/src/broker.rs`) 및 클라이언트 MCP(`crates/vexillum/src/mcp.rs`) 메타데이터 모두 `env!("CARGO_PKG_VERSION")`을 사용한다.

## 릴리즈 절차
- **사전 승인 필수:** 사용자가 명시적으로 릴리즈를 지시하기 전까지는 절대 `release` 브랜치 머지 및 버전 태깅을 수행하지 않는다.
1. `dev` 브랜치에서 구현을 마치고 `cargo check` 및 `cargo test`(필요 시 `cargo build --release` 및 수동 검증) 통과를 확인한다.
2. `dev`에서 `Cargo.toml`(및 `Cargo.lock`) 버전을 대상 릴리즈 버전으로 갱신해 커밋하고 `origin dev`에 푸시한다.
3. `release` 브랜치로 전환하여 `dev`를 머지한다: `git merge --no-ff dev -m "release: v<버전>"`
4. 머지 커밋에 버전 태그를 부여한다: `git tag -a v<버전> -m "Release v<버전>"`
5. `release` 브랜치와 태그를 푸시한다: `git push origin release` 및 `git push origin v<버전>`
6. 릴리즈 완료 후 다음 작업을 위해 `dev` 브랜치로 복귀한다: `git checkout dev`
