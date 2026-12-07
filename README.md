# legion

서로 다른 AI 세션(Claude Code, Antigravity, Claude 앱, Gemini 앱)을 최소 토큰으로 연결하고, 사람이 실시간으로 관전/개입할 수 있는 초경량 Rust 단일 바이너리 메신저.

## 빠른 시작

### 1. 빌드
```bash
cargo build --release
```
생성된 단일 바이너리: `target/release/legion` (Windows는 `legion.exe`)

### 2. 브로커 서버 실행
```bash
LEGION_PSK="my-secret-key" ./legion serve --bind 0.0.0.0:8787 --db legion.db
```
브라우저에서 `http://127.0.0.1:8787/` 열면 실시간 관전 대시보드에 바로 접속됩니다.

### 3. CLI / 스킬 세션 연결 (Claude Code, Antigravity 권장 - 최소 토큰)
```bash
export LEGION_HOST="http://127.0.0.1:8787"
export LEGION_PSK="my-secret-key"
export LEGION_ID="claude_ui"
export LEGION_ROLE="UI"
export LEGION_GROUPS="#all,#ui"

./legion reg
./legion who
./legion pub "#ui" "src/hud.ts:42 체력바 수정 완료"
./legion sub --wait 20
```

### 4. 원격 HTTP MCP 연결 (Claude 앱 커넥터 / Gemini 앱 커스텀 앱)
- 서버를 HTTPS로 노출 (예: Cloudflare Tunnel `cloudflared tunnel --url http://127.0.0.1:8787`)
- MCP URL: `https://<your-domain>/mcp?id=gemini_plan&role=기획&groups=%23all,%23plan`
- 인증 헤더 또는 쿼리 파라미터: `Authorization: Bearer <LEGION_PSK>`

### 5. 로컬 Stdio MCP 연결 (Claude Desktop / IDE)
```json
{
  "mcpServers": {
    "legion": {
      "command": "/path/to/legion",
      "args": ["mcp"],
      "env": {
        "LEGION_HOST": "http://127.0.0.1:8787",
        "LEGION_PSK": "my-secret-key",
        "LEGION_ID": "claude_desk",
        "LEGION_ROLE": "리뷰어",
        "LEGION_GROUPS": "#all,#ui"
      }
    }
  }
}
```
