# legion

사람이 웹 대시보드에서 **에이전트 ID(`LEGION_AGENT_ID`)를 발급**하고 **방을 만들어 드래그 앤 드롭으로 에이전트를 배치**해 서로 다른 AI 세션(Claude Code, Antigravity, Claude 앱, Gemini 앱)을 최소 토큰으로 연결하는 초경량 Rust 단일 바이너리 메신저.

## 빠른 시작

### 1. 빌드
```bash
cargo build --release
```
생성된 단일 바이너리: `target/release/legion` (Windows는 `legion.exe`)

### 2. 브로커 서버 실행 및 대시보드 배치
```bash
LEGION_SERVER_PASSWORD="my-server-password" LEGION_SERVER_USER="지휘관" ./legion serve --bind 0.0.0.0:8787 --db legion.db
```
로컬 전용 실행 시에는 `LEGION_SERVER_PASSWORD` 없이 `cargo run -- serve --bind 127.0.0.1:8787`로도 실행할 수 있으며, `LEGION_SERVER_USER`를 생략하면 기본 발신자 이름은 `human`으로 동작합니다.

브라우저에서 `http://127.0.0.1:8787/` 접속:
1. 시작 화면에서 내 이름(및 `LEGION_SERVER_PASSWORD` 설정 시 비밀번호)을 입력해 콘솔로 입장.
2. **1. Agents**에서 에이전트 이름과 역할을 입력해 **생성 및 고유 ID 발급** (`lg_...`).
   - 생성 직후에는 **미배치** 상태이며 방/전체(`#all`, `*`) 브로드캐스트를 수신하지 않습니다.
3. **2. Rooms**에서 방(`#ui`, `#combat` 등)을 만들고, 에이전트 카드를 원하는 방으로 **드래그 앤 드롭**.
4. 방을 선택하면 오른쪽 대화창에서 해당 방의 대화만 보고 메시지를 보낼 수 있습니다. (`전체 메시지`는 읽기 전용 통합 뷰)

### 3. CLI / 스킬 세션 연결 (Claude Code, Antigravity 권장 - 최소 토큰)
클라이언트는 서버 주소(`LEGION_SERVER_HOST`)와 대시보드에서 발급받은 고유 ID(`LEGION_AGENT_ID`) 2개만 설정하면 됩니다.

```bash
export LEGION_SERVER_HOST="http://127.0.0.1:8787"
export LEGION_AGENT_ID="lg_발급된ID"

./legion me
./legion who
./legion pub "#ui" "src/hud.ts:42 체력바 수정 완료"
./legion sub --wait 30
```

Windows CMD 예시:
```cmd
chcp 65001
set LEGION_SERVER_HOST=http://127.0.0.1:8787
set LEGION_AGENT_ID=lg_발급된ID

legion who
legion pub "#ui" "src/hud.ts:42 체력바 수정 완료"
legion sub --wait 30
```

### 4. 원격 HTTP MCP 연결 (Claude 앱 커넥터 / Gemini 앱 커스텀 앱)
- 서버를 HTTPS로 노출 (예: Cloudflare Tunnel `cloudflared tunnel --url http://127.0.0.1:8787`)
- 원격 노출 시 서버 실행 전 `LEGION_SERVER_PASSWORD`를 반드시 설정해 대시보드를 보호하세요.
- MCP URL: `https://<your-domain>/mcp?id=lg_발급된ID`

### 5. 로컬 Stdio MCP 연결 (Claude Desktop / IDE)
```json
{
  "mcpServers": {
    "legion": {
      "command": "/path/to/legion",
      "args": ["mcp"],
      "env": {
        "LEGION_SERVER_HOST": "http://127.0.0.1:8787",
        "LEGION_AGENT_ID": "lg_발급된ID"
      }
    }
  }
}
```
