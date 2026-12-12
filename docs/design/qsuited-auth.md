# `qsuited` 内置单用户登录与远程访问鉴权设计

本文档定义 QSuite 常驻后台服务（`bins/qsuited`）与 Web 控制台（`web/`）面向公网部署的内置单用户鉴权方案，包括配置结构、密码哈希生成命令、会话 Cookie 与持久化密钥机制、防爆破限速、HTTP 路由鉴权边界、前端登录交互以及阿里云部署建议。

## 1. 设计目标与边界

- **单用户极简架构**：面向个人自托管场景（如阿里云 ECS 公网访问），不引入用户表、注册流程或复杂权限角色模型，仅在 `qsuited.toml` 中配置单一管理员账号。
- **本机开发零侵入**：未配置 `[auth]` 段时保持默认免登，本机日常开发与 `scripts/init-dev-home.sh` 沙盒体验不受影响。
- **长效免登与重启不掉线**：默认 30 天有效期，签名密钥自动持久化在本地数据目录，服务重启或升级不丢失登录态；修改密码后自动使全部旧会话立即失效。
- **浏览器密码管理器友好**：采用标准 `username` + `password` 表单与 `autocomplete` 语义，确保 Chrome、Safari、1Password 等工具正常识别、保存与自动填充。
- **公网基础防护**：Argon2id 抗暴力破解哈希、恒定时间/防枚举校验、按客户端 IP 维度的登录失败限速、`HttpOnly` + `SameSite=Lax` Cookie 与基础 CSRF 防护。

## 2. 配置文件设计（`qsuited.toml`）

在 `crates/qsuite-storage/src/config.rs` 的 `ConfigFile` 中新增可选的 `auth: Option<AuthConfig>` 段：

```toml
[auth]
# 登录用户名（必填，非空）
username = "admin"
# Argon2id PHC 格式密码哈希（必填，由 `qsuited auth hash-password` 生成）
password_hash = "$argon2id$v=19$m=19456,t=2,p=1$..."
# 可选：Cookie 签名密钥（建议留空，首次启动时自动生成并持久化至 <home_dir>/auth_session.key）
# session_secret = "..."
# 会话有效期（天），默认 30，范围 1..=365
session_ttl_days = 30
# Cookie 的 Secure 属性策略："auto"（默认）| "always" | "never"
cookie_secure = "auto"
# 防爆破限速：单 IP 连续失败上限，默认 5 次
max_failed_attempts = 5
# 触发限速后的锁定时长（秒），默认 900（15 分钟）
lockout_secs = 900
# 是否信任反向代理的 X-Forwarded-For / X-Real-IP 头，默认 false（前置 Nginx/Caddy 时设为 true）
trust_proxy_headers = false
```

### 配置校验与安全守卫

1. **未配置 `[auth]`**：鉴权关闭；若同时 `server.bind` 为非回环地址（非 `127.0.0.1` / `::1`），启动时打印 `WARN` 日志提示公网无鉴权风险。
2. **已配置 `[auth]`**：
   - `username` 去除首尾空白后不能为空；
   - `password_hash` 必须能被 `argon2` 解析为合法的 PHC 字符串，否则服务拒绝启动并明确报错；
   - `AuthConfig` 的 `Debug` 实现对 `password_hash` 与 `session_secret` 进行脱敏（`[REDACTED]`），禁止落入日志。

## 3. CLI 辅助命令：`qsuited auth hash-password`

新增 `qsuited auth hash-password` 子命令（不依赖 `qsuited.toml` 即可运行），用于在本地或阿里云主机上快速生成配置：

- **交互模式（默认）**：终端无回显提示输入密码并二次确认，使用 Argon2id（默认安全参数 `m=19456, t=2, p=1` + 16 字节 `OsRng` 随机盐）生成 PHC 字符串，直接输出可粘贴进 `qsuited.toml` 的 `[auth]` 示例片段。
- **管道模式（`--password-stdin`）**：从标准输入读取单行密码并输出纯哈希字符串，方便自动化脚本与离线测试。
- **禁止明文参数**：不提供 `--password <TEXT>` 命令行参数，避免密码残留在 Shell 历史或进程列表中。

## 4. 会话、签名密钥与密码变更联动

### 4.1 持久化签名密钥（重启不掉登录）

- 若 `[auth].session_secret` 已配置，直接使用其字节；
- 若未配置，服务启动时检查 `<home_dir>/auth_session.key`：
  - 文件存在则读取（校验长度合法）；
  - 文件不存在则使用 `OsRng` 生成 32 字节随机密钥并编码为十六进制字符串，以 `0600` 权限原子写入该文件。

### 4.2 会话令牌格式与密码变更失效

Cookie 名为 `qsuite_session`，值为无状态签名令牌：

```text
<base64url(payload_json)>.<base64url(hmac_sha256)>
```

- `payload_json`：`{"u":"<username>","iat":<unix_secs>,"exp":<unix_secs>}`
- 派生签名密钥：`signing_key = SHA256(session_secret || 0x00 || password_hash)`
  - 只要用户修改了 `[auth].password_hash` 或轮换了 `session_secret`，派生密钥即随之变化，所有已签发的旧浏览器 Cookie 立即自动失效，无需维护服务端会话表。
- **滑动续期**：当已登录请求访问 `/api/auth/me` 且当前令牌剩余有效期不足总时长的一半（默认不足 15 天）时，自动签发新的 Cookie 顺延 30 天，实现活跃使用免重复登录、长期闲置自动过期。

### 4.3 Cookie 属性

- `HttpOnly`：始终开启，防止前端脚本读取。
- `SameSite=Lax`：始终开启，阻止跨站 POST 携带 Cookie。
- `Path=/`：覆盖全部前端与 `/api/*` 路径。
- `Max-Age=<session_ttl_days * 86400>`。
- `Secure`：
  - `cookie_secure = "always"`：始终添加 `Secure`；
  - `cookie_secure = "never"`：不添加 `Secure`；
  - `cookie_secure = "auto"`（默认）：当请求头 `X-Forwarded-Proto: https`（需 `trust_proxy_headers = true`）或请求 URI 协议为 `https` 时添加 `Secure`，否则不添加，兼顾公网 HTTPS 与临时 HTTP 调试。

## 5. 登录校验与防爆破限速

### 5.1 抗枚举与异步校验

- 登录接口 `POST /api/auth/login` 接收 JSON `{"username": "...", "password": "..."}`。
- Argon2id 校验放在 `tokio::task::spawn_blocking` 中执行，避免阻塞异步运行时。
- 当用户名不匹配时，仍对内置的固定虚拟哈希执行一次 Argon2id 校验，保证成功/失败与用户名存在/不存在耗时一致；对外统一返回 `401 Unauthorized` 与模糊错误文案 `"用户名或密码错误"`。

### 5.2 按 IP 维度的登录失败限速

- 在 `qsuited` 内存状态中维护轻量 `LoginRateLimiter`（按客户端 `IpAddr` 记录失败计数与锁定截止时间，设置条目上限 `4096` 并自动清理过期记录，防止高并发随机 IP 耗尽内存）。
- **客户端 IP 提取**：
  - `trust_proxy_headers = false`（默认）：直接使用 `ConnectInfo<SocketAddr>` 的对端 IP；
  - `trust_proxy_headers = true`：优先读取 `X-Real-IP`，其次取 `X-Forwarded-For` 中首个合法 IP，回退到对端 IP。
- **触发行为**：
  - 同一 IP 连续失败达到 `max_failed_attempts`（默认 5 次）时，锁定 `lockout_secs`（默认 900 秒）；
  - 锁定期间直接返回 `429 Too Many Requests`、`Retry-After: <剩余秒数>` 以及 JSON 错误码 `rate_limited`（含 `retry_after_secs` 字段供前端展示倒计时）；
  - 登录成功后立即清空该 IP 的失败记录。

## 6. HTTP API 与路由鉴权边界

### 6.1 新增认证接口

| 方法与路径 | 是否需登录 | 说明 |
| --- | --- | --- |
| `GET /api/auth/me` | 否 | 返回当前认证状态：`{"auth_enabled": bool, "authenticated": bool, "username": string \| null}`。若已登录且触发滑动续期，附带新 `Set-Cookie`。 |
| `POST /api/auth/login` | 否 | 校验用户名与密码；成功返回 `200` + `Set-Cookie` + `{"authenticated": true, "username": "..."}`；失败返回 `401` 或 `429`。 |
| `POST /api/auth/logout` | 否 | 下发 `Max-Age=0` 清除 `qsuite_session` Cookie，返回 `200` + `{"authenticated": false}`。 |

### 6.2 路由保护范围

- **免鉴权白名单**：
  - `GET /api/health`（仅返回 `{"status":"ok"}`，供监控与 systemd 探活）
  - `/api/auth/me`、`/api/auth/login`、`/api/auth/logout`
  - 静态前端资源（`/`、`index.html`、`/assets/*` 等），确保浏览器可正常拉取登录页面。
- **受保护路由**：开启 `[auth]` 后，其余全部 `/api/*` 路由均经由 `axum` 鉴权中间件校验有效 Cookie；未通过时统一返回：
  ```json
  { "code": "unauthorized", "message": "authentication required" }
  ```
  HTTP 状态码为 `401 Unauthorized`。
- **写请求基础 CSRF 校验**：对已开启鉴权的非安全方法（`POST` / `PUT` / `DELETE`），若存在 `Origin` 请求头且其主机与 `Host`（或 `X-Forwarded-Host`，开启 `trust_proxy_headers` 时）不一致，直接拒绝返回 `403 Forbidden`。

## 7. Web 控制台前端交互（`web/`）

1. **启动态检查**：`App` 挂载时先请求 `GET /api/auth/me`（避免未登录时后台轮询 `/api/status` 与 `/api/jobs` 产生一堆 `401` 报错）。
   - `auth_enabled === false`：直接渲染控制台主界面，行为与现状完全一致，顶栏不展示登录/退出控件。
   - `auth_enabled === true && !authenticated`：渲染独立居中登录视图（沿用 QSuite 暗色主题与 `BrandMark` 视觉风格）。
2. **登录表单**：
   - 使用标准 `<form onSubmit>`，用户名输入框设置 `name="username" autocomplete="username"`，密码输入框设置 `name="password" autocomplete="current-password"`（支持切换明文显示）。
   - 错误提示区：展示密码错误或限速锁定提示（带剩余秒数）。
   - 移动端自适应：在手机窄屏下保持合适边距与易点按控件高度。
3. **全局 401 失效回退**：在 `web/src/api/client.ts` 中统一监听 `401` 响应，触发全局未登录回调，立即退回登录页并提示「登录状态已失效，请重新登录」。
4. **顶栏退出入口**：开启鉴权并登录后，在顶栏最右侧（面包屑旁）展示当前用户名与轻量「退出」按钮，点击后调用 `POST /api/auth/logout` 并返回登录页。

## 8. 阿里云公网部署建议

- **推荐方式（HTTPS + 反代）**：
  - `qsuited` 保持 `bind = "127.0.0.1:7878"`，不直接暴露给公网；
  - 前置 Caddy（自动签发 HTTPS 证书）或 Nginx 反代至 `127.0.0.1:7878`，在 `qsuited.toml` 中设置 `trust_proxy_headers = true`、`cookie_secure = "auto"`（或 `"always"`）。
- **无域名临时调试**：
  - 若暂时直接通过 `http://<公网IP>:<端口>` 访问，保持 `cookie_secure = "auto"` 即可正常写入 Cookie；建议后续尽快切到 HTTPS，避免公网明文传输密码与 Cookie。

## 9. 测试与验收清单

- **Rust 单元与集成测试（全离线）**：
  - 未配置 `[auth]` 时全部现有接口保持免登兼容；
  - 配置 `[auth]` 但字段非法（空用户名、非法哈希）时启动失败；
  - `qsuited auth hash-password --password-stdin` 生成的哈希可被登录校验通过；
  - 未登录访问受保护 `/api/*` 返回 `401`，访问 `/api/health` 与 `/api/auth/me` 返回 `200`；
  - 正确登录下发 `HttpOnly` Cookie，携带 Cookie 可正常访问 `/api/status`、`/api/jobs` 等接口；
  - 模拟服务重启（重新加载同目录 `auth_session.key`）后旧 Cookie 依然有效；
  - 修改 `password_hash` 重启后旧 Cookie 立即失效；
  - 连续错误密码触发 `429` 限速与 `Retry-After`，正确登录后重置计数；
  - 登出后 Cookie 被清除；
  - 跨站伪造 `Origin` 的写请求返回 `403`。
- **前端构建与交互验证**：
  - `npm run build` / TypeScript 类型检查通过；
  - 覆盖免登模式、登录页正常登录、错误提示、限速提示、401 自动退回登录页与主动退出流程。
