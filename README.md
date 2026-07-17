# Dify 文件夹增量同步服务

该服务递归扫描一个只读源目录，通过 Dify Knowledge API 将新增、更新、删除和重新出现的文件同步到一个知识库。它不修改 Dify 前后端，不直接访问 Dify 的数据库、对象存储或向量库。

## 前置条件

1. 在 Dify 中配置可用的默认 Embedding Provider 和模型；目标知识库可以是刚创建、尚未上传文档的空知识库。
2. 创建 Knowledge API Key。
3. 将 Dify 的 `UPLOAD_FILE_SIZE_LIMIT` 设为 `100`，将 `NGINX_CLIENT_MAX_BODY_SIZE` 设为高于 100 MB（例如 `120M`），然后重启 Dify API、Worker 和 Nginx。
4. 准备一个同步服务只读可访问的源目录，以及彼此独立的持久数据目录和临时工作目录。

## 配置

复制 `.env.example` 为 `.env`，至少填写：

- `SOURCE_HOST_DIR`：宿主机源目录；Compose 将它只读挂载到 `/source`。
- `DIFY_BASE_URL`：Knowledge API 的 `/v1` 根地址。
- `DIFY_DATASET_ID`：目标知识库 ID。
- `DIFY_API_KEY`：Knowledge API Key；不要提交真实值。

Dify 地址按部署方式选择：

- 与 Dify Nginx 在同一 Docker 网络：`http://nginx/v1`。
- Docker Desktop 访问宿主机：使用 Dify Nginx 映射到宿主机的端口，例如当前 Compose 默认的
  `http://host.docker.internal:8080/v1`。
- 企业内网或公网域名：`https://dify.example.com/v1`，并保持 `VERIFY_TLS=true`。

扫描周期、扩展名、100 MB 上限、稳定性等待、同步/OCR 并发和索引轮询均可通过 `.env.example` 中的变量调整。源目录、SQLite 目录和临时目录不得互相包含。

## 运行

先检查 Compose 展开结果：

```bash
docker compose --env-file .env config
```

构建并启动单实例服务：

```bash
docker compose --env-file .env up -d --build
```

查看 JSON 日志与健康状态：

```bash
docker compose logs -f folder-sync
docker compose exec folder-sync /app/.venv/bin/dify-folder-sync healthcheck
```

无需等待下一个扫描周期，可让正在运行的服务立即扫描一次；该命令只通知现有主进程，不会启动第二个同步实例：

```bash
docker compose exec folder-sync /app/.venv/bin/dify-folder-sync scan-now
```

停止服务：

```bash
docker compose down
```

容器启动时会先清理上次遗留的受管临时目录、校验知识库和来源元数据字段、恢复未完成任务，然后立即扫描；后续默认每 300 秒扫描一次。正常停止会停止接收新任务并等待已接收任务完成。

首次向空知识库上传时，服务会自动使用 `high_quality` 和自动分段初始化索引，并让 Dify 选择默认 Embedding 模型，无需先手工上传文档。更换 `DIFY_DATASET_ID` 后会自动使用该知识库独立的 SQLite 状态文件；旧知识库状态会保留且不会被复用。

## 本地开发与验证

需要 Python 3.12 和 uv：

```bash
uv sync
uv run dify-folder-sync --help
uv run pytest -q tests
uv run ruff format --check .
uv run ruff check .
uv run mypy src
```

本地完整 OCR 运行时使用 `uv sync --extra ocr`。OCR 模型和 LibreOffice 依赖较大，生产镜像会在构建阶段准备并运行冒烟测试。

## 支持格式与行为

- 直接上传：DOCX、XLSX、TXT、Markdown、CSV、数字版 PDF。
- LibreOffice 转换后上传：DOC 转 DOCX、XLS 转 XLSX；PPT 与 PPTX 转为 Dify 支持的 PDF。
- OCR 文本入库：PNG、JPG、JPEG、TIFF、扫描 PDF，以及混合 PDF 中没有文本层的页面。
- 删除源文件只会停用 Dify 文档；相同路径恢复时会重新启用，内容变化时再更新原文档。
- 未变化文件不会重复上传或索引；重命名或移动按旧路径停用、新路径创建处理。
- 根目录断开或扫描不完整时禁止批量停用。

## 故障恢复与升级

SQLite 是任务状态真相来源。创建响应不确定、索引中、元数据待写、启停和重试等待状态都会持久化；重启后从对应阶段恢复。请持久化 `DATA_HOST_DIR`，不要手工编辑其中的 SQLite 文件。

升级时先停止旧容器并备份数据目录，再构建新镜像并启动。当前首版只支持一个服务实例写入同一个 SQLite 文件。

运行日志只记录源相对路径并统一脱敏 API Key 与 Authorization。不要把 `.env`、数据目录、临时目录或 OCR 输入样本放入镜像构建上下文。
