---
trigger: always_on
description: 대용량 파일 작업 시 Deadline Exceeded 타임아웃 및 장시간 단일 턴 지연 방지 규칙
---

# 대용량 작업 및 타임아웃(`Deadline Exceeded`) 방지 규칙

## 1. 대용량 파일 단일 응답 통째 출력 금지 (청크 분할 작성 필수)
- `write_file` 또는 단일 `edit_file` 호출 1회에 **800줄(약 25KB) 이상**의 코드를 한꺼번에 생성하지 않는다. 한 번의 스트리밍 출력이 길어지면 API RPC 제한 시간 초과(`Deadline Exceeded`)가 발생한다.
- 부분 수정이 가능한 경우 전체 파일을 다시 쓰지 않고 반드시 `edit_file`로 대상 함수·블록만 국소 편집한다.
- `crates/legion/src/web.html` 등 수천 줄 규모의 단일 파일을 전면 개편해야 할 때는 반드시 **파트별 분할 쓰기(`Overwrite` + `Append`)**로 나누어 작성한다:
  1. 1단계 (`Overwrite: true`): HTML 헤더 및 `<style>` CSS 블록
  2. 2단계 (`Append: true`): `<body>` 레이아웃 및 `<dialog>` 마크업 블록
  3. 3단계~4단계 (`Append: true`): `<script>` 상태·렌더링 로직과 이벤트·초기화 로직 분할 추가

## 2. 대규모 업데이트의 단계별(Stage) 분할 실행
- 백엔드(`db.rs`, `broker.rs`), 마이그레이터(`recension`), 클라이언트(`vexillum`), 웹 UI(`web.html`), 문서를 동시에 변경하는 대규모 작업은 한 실행 턴에 몰아서 처리하지 않고 아래 단위로 끊어 검증하며 진행한다:
  1. **백엔드 · 클라이언트 · 마이그레이터 구현 및 `cargo test` 통과**
  2. **웹 UI(`web.html`) 분할 작성 및 문법/DOM 검증**
  3. **문서(`README.md`, `docs/`) 갱신 및 최종 점검**

## 3. 컨텍스트 절약형 파일 탐색 (전체 파일 반복 읽기 금지)
- `db.rs`, `broker.rs`, `web.html` 같은 대형 파일을 처음부터 끝까지 반복해서 `read_file` 하지 않는다.
- 먼저 `grep -n`으로 수정 대상 심볼·섹션의 정확한 줄 번호를 찾은 뒤, `read_file`의 `StartLine`·`EndLine`을 지정해 필요한 구간(100~300줄 이내)만 읽는다.

## 4. 독립 조사·작업의 위임
- 광범위한 코드 검색이나 메인 작업과 분리 가능한 독립 검증은 `research` 등 서브에이전트를 활용해 메인 대화의 컨텍스트 압축(Compaction) 빈도와 턴 지연을 줄인다.
