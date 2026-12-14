# Origin 配置指南

## 问题描述

Web UI 的 POST 请求（如手动切换模型）返回错误：
```json
{"error": {"code": "FORBIDDEN", "message": "仅限本机控制台提交"}}
```

## 根本原因

服务器绑定到 `127.0.0.1`，但浏览器访问时使用 `localhost`，导致 Origin header 不匹配。

## 解决方案

### 方案 1：使用环境变量（推荐）

创建启动脚本 `start-console.bat`：

```batch
@echo off
set CONSOLE_ALLOWED_ORIGINS=http://localhost:8080,http://127.0.0.1:8080
cd /d E:\trainInfer\console
python server.py --port 8080
pause
```

或 Linux/Mac:

```bash
export CONSOLE_ALLOWED_ORIGINS="http://localhost:8080,http://127.0.0.1:8080"
python server.py --port 8080
```

### 方案 2：使用命令行参数

```bash
python server.py --port 8080 \
  --allowed-origins "http://localhost:8080,http://127.0.0.1:8080"
```

### 方案 3：生产环境配置

如果使用域名访问，配置对应的 Origin：

```bash
export CONSOLE_ALLOWED_ORIGINS="https://traininfer.example.com"
python server.py --port 8080
```

## 配置优先级

1. 命令行参数 `--allowed-origins`（最高）
2. 环境变量 `CONSOLE_ALLOWED_ORIGINS`
3. 默认值 `http://127.0.0.1:{port}`（最低）

## 安全说明

- **仅在 `--auth-mode none` 时生效**：如果启用了 token 或 rbac 认证，Origin 检查会被跳过
- **默认只允许本地访问**：防止 CSRF 攻击
- **生产环境建议**：使用明确的域名白名单，而不是 `*` 或 `localhost`

## 验证配置

启动后检查日志：
```
INFO: Allowed origins: ['http://localhost:8080', 'http://127.0.0.1:8080']
```

或测试 API：
```bash
curl -X POST http://localhost:8080/api/tidal/scheduler/handoff \
  -H "Origin: http://localhost:8080" \
  -H "Content-Type: application/json" \
  -d '{"target":"text"}'
```

应该返回成功而不是 FORBIDDEN 错误。

## 故障排查

如果仍然出现 FORBIDDEN 错误：

1. **检查 Origin header**：
   ```bash
   curl -v -X POST http://localhost:8080/api/... 2>&1 | grep Origin
   ```

2. **检查环境变量是否生效**：
   ```bash
   echo $CONSOLE_ALLOWED_ORIGINS
   ```

3. **检查命令行参数**：
   ```bash
   python server.py --help | grep allowed-origins
   ```

4. **查看服务器日志**：
   启动时应该显示配置的 origins

## 最佳实践

1. **开发环境**：使用环境变量配置 localhost 和 127.0.0.1
2. **测试环境**：配置测试域名
3. **生产环境**：
   - 使用明确的域名白名单
   - 启用认证（token 或 rbac）
   - 使用 HTTPS
4. **不要**：
   - 不要硬编码 IP 到代码中
   - 不要使用 `*` 作为 Origin（安全风险）
   - 不要在代码中修改默认行为