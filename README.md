# Local Gemini Multi-Key/Model Rotating Proxy

Proxy HTTP chạy local, đứng giữa AI agent (Cline, OpenCode, ...) và Gemini API.
Tự xoay tua cặp `(API key, model)` khi gặp 429, agent không cần biết.

> **Dành cho AI agent / contributor:** đọc `AGENTS.md` trước khi sửa code.
> Mọi thay đổi source làm docs lạc hậu thì **bắt buộc update docs trong cùng change**
> (rule chi tiết tại `AGENTS.md` §5).

## Chạy

1. Tạo file key từ mẫu rồi điền API key thật vào (file này nằm ngoài git, không bị commit):

```bash
cp config/keys.example.json config/keys.json   # Windows PowerShell: Copy-Item config/keys.example.json config/keys.json
```

2. Cài đặt & chạy:

```bash
npm install
npm start
```

> Nếu cổng đã bị chiếm (đang có instance khác chạy), proxy log rõ lỗi và thoát ngay —
> **không start 2 instance cùng lúc** (2 process cùng ghi `state.json` sẽ đá nhau).

> **Mặc định proxy chỉ nghe trên `127.0.0.1` (loopback)** — an toàn vì proxy không có
> authentication, ai trên cùng LAN/Wi-Fi gọi được thì đốt hết quota key của bạn.
> Muốn expose ra mạng phải chủ động set `"host": "0.0.0.0"` trong `config/config.json`
> (và tự chịu trách nhiệm che chắn).

3. Trỏ agent tới OpenAI-compatible endpoint:

- Base URL: `http://localhost:8787/v1`
- API key: bất kỳ (proxy bỏ qua, dùng key thật phía sau)
- Model: `auto` (proxy tự chọn model theo priority + quota), hoặc tên model cụ thể trong `config/models.json`.

## Endpoint

| Method | Path | Mô tả |
|---|---|---|
| POST | `/v1/chat/completions` | OpenAI-compatible chat (hỗ trợ `stream: true` SSE, tool/function-calling: `tools`, `tool_choice`, `tool_calls`). Khi `upstream_mode=openai_compat`: body được forward nguyên bản (chỉ đổi `model`) tới endpoint OpenAI-compat của Google, không qua `api/translate.js` |
| POST | `/v1beta/models/:modelAction` | **Gemini-native**: truyền body thô lên Gemini, chọn cặp `(key, model)`, fallback 429/5xx. `:modelAction` là `modelName:action` (ví dụ `gemini-2.5-flash:generateContent`). Hỗ trợ `generateContent` và `streamGenerateContent`. |
| GET | `/v1beta/models` | Danh sách model theo **shape Google** `{ models: [{ name: "models/<id>", displayName, supportedGenerationMethods }] }` (SDK Google parse đúng) |
| GET | `/v1/models` | Danh sách model đang cấu hình |
| GET | `/admin/status` | Debug: quota đã dùng / còn lại từng cặp (key, model) + `upstream_mode` đang chạy |
| GET | `/health` | Health check |

### Gemini-native

- Không dịch format request/response (truyền body thô, trả response gốc Gemini).
- Forward byte SSE gốc, **không ghi `[DONE]`**.
- Chỉ hỗ trợ `generateContent` và `streamGenerateContent`.
- `respect_agent_model: true` để dùng model agent gửi (xoay key trong model đó); mặc định `true` (proxy xoay key trong model đó; đặt `false` để proxy xoay cả danh sách model).
- Auth: bỏ qua `x-goog-api-key` và `?key=` từ client, chỉ dùng key thật từ config.

### Client ngắt kết nối (Stop/Esc/cancel)

- **Non-stream và stream, cả 3 nhánh (`openai_compat`, `translate`, native `/v1beta`):**
  client ngắt giữa chừng → proxy abort upstream ngay, **không** tính quota, không set cooldown.
- **Ngắt trong giai đoạn MỞ stream** (đợi connect + header + chunk SSE đầu — agent bấm Stop
  trước khi byte đầu về): proxy abort upstream, trả reservation, **không** `recordSuccess`
  cho client đã chết, không fallback tiếp, không gửi gì thêm (lỗi nội bộ 499).
- Ngắt **giữa** stream (đã có dữ liệu): stream đóng lại, không ghi `[DONE]`, không tính quota.

### openai_compat (`upstream_mode` mặc định)

- Body OpenAI của agent được forward **nguyên bản** (chỉ đổi `model` theo cặp proxy đã chọn)
  tới `POST /v1beta/openai/chat/completions` của Google, auth `Authorization: Bearer <key>`.
- **thoughtSignature roundtrip:** Google trả signature tại
  `tool_calls[].extra_content.google.thought_signature`. Agent OpenAI chuẩn KHÔNG echo field
  lạ này → khi replay history sẽ bị 400. Proxy nhúng sig vào `tool_call_id` dạng
  `callsig_<name>_<rand>_<sig>` khi trả client và dựng lại `extra_content` khi nhận history
  (`api/signatureShim.js`). Agent không cần biết điều này.
- Stream: gom event SSE ở mức event, forward payload gốc, tự ghi `[DONE]` nếu upstream thiếu.
- Chi tiết bằng chứng live test: [`docs/openai-compat-spike.md`](docs/openai-compat-spike.md).

### Legacy (`upstream_mode=translate`)

- Dịch format OpenAI ↔ Gemini native qua `api/translate.js` rồi gọi `generateContent`.
- Streaming do `api/server.js` xử lý, có **defer chunk** khi `tool_calls` thiếu thoughtSignature.

## Cấu hình

- `config/keys.json` — danh sách key (`id`, `api_key`, `enabled`). **Không nằm trong git** (đã `.gitignore`); tạo từ mẫu `config/keys.example.json`.
- `config/models.json` — danh sách model (`name`, `priority` càng nhỏ càng ưu tiên, `limits: {rpm, rpd, tpm}`).
- `config/config.json` — `port`, `host` (**mặc định `127.0.0.1`** — chỉ nghe loopback; set `0.0.0.0` để expose ra LAN, proxy không có auth nên đây là hành động chủ động), `strategy` (`round_robin_key_then_model` mặc định, hoặc `priority_model_first`), `state_file`, `log_level`, `request_timeout_ms`, `first_byte_timeout_ms` (**mặc định `20000`** — thời gian đợi connect + header + **chunk SSE đầu tiên**; quá hạn thì coi model TREO và fallback sang model khác (504 timeout là lỗi tạm thời), đồng thời **phạt model đó 45s** để các request kế tiếp bỏ qua nó — luôn bị kẹp bởi `request_timeout_ms`; không đặt quá thấp vì model có thinking + prompt dài có thể lâu mới ra chunk đầu), `max_fallback_attempts`, `respect_agent_model` (**mặc định `true`** — tôn trọng model agent gửi; đặt `false` để proxy xoay tất cả model), `default_cooldown_seconds` (số >= 0 — validate lúc nạp config), `upstream_mode` (**`openai_compat` mặc định** — passthrough body OpenAI gốc tới endpoint OpenAI-compat của Google `/v1beta/openai/chat/completions`, bỏ qua `api/translate.js`; `translate` — legacy, dịch format OpenAI ↔ Gemini native). Override bằng biến môi trường `UPSTREAM_MODE` (ưu tiên hơn config file).
- File state (`state_file`, mặc định `data/state.json`) — ghi atomic (tmp rồi rename) **có retry** khi file bị antivirus/process khác giữ đúng lúc rename trên Windows (lỗi `EPERM: ... rename ...` trước đây làm mất lần ghi đó); retry đồng bộ 3 lần + 1 lần an toàn sau 1s, vẫn fail thì lần ghi ở mutation kế tiếp sẽ bù. File tmp cũ được dọn tự lúc khởi động.

Quota reset ngày tính theo **nửa đêm Pacific Time** (theo Gemini free-tier).

## Test

```bash
npm test
```

**187/187 test pass** (28 suite) — gồm 38 test cho nhánh `upstream_mode=openai_compat` (kèm test cho `respect_agent_model` xoay đúng model), 3 test loader cho `respect_agent_model` mặc định `true`, 12 test `tests/signatureShim.test.js`, 4 test `tests/concurrency.test.js` cho persist bền với Windows EPERM (retry, self-heal, dọn tmp, safety-net) và 7 test `tests/abortOnDisconnect.test.js` cho abort upstream khi client ngắt (3 non-stream + 4 stream trong giai đoạn MỞ stream).
Kèm 10 test cho timeout byte đầu + circuit breaker theo model (timeout 504 giờ fallback
sang model khác thay vì treo, request sau không thử lại model đang bị phạt) và 5 test unit
signal cho 2 hàm stream (`tests/geminiStream.test.js`, `tests/openaiClient.test.js`).

## Tài liệu khác

- [`AGENTS.md`](AGENTS.md) — contract module, quy trình làm việc bắt buộc cho contributor/agent.
- [`gemini-proxy-plan.md`](gemini-proxy-plan.md) — spec gốc (thuật toán chọn cặp, cooldown, edge cases).
- [`PLAN-openai-compat-migration.md`](PLAN-openai-compat-migration.md) — kế hoạch chuyển sang endpoint OpenAI-compat + trạng thái thực hiện.
- [`docs/openai-compat-spike.md`](docs/openai-compat-spike.md) — bằng chứng live test Q1–Q7 (thoughtSignature, error shape, 5xx).