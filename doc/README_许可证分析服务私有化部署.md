# 许可证分析服务私有化部署 README

> 基于当前代码交付版本编写。服务采用 Docker Compose 部署，包含许可证分析 API 和 MongoDB；许可证规则库在首次启动时自动导入。

## 1. 服务基本信息

许可证分析服务对上传的软件包和 GitHub 仓库 URL 进行许可证识别、许可证分类和静态冲突分析，通过 REST API 返回异步任务状态和结果。

| 项目 | 内容 |
| --- | --- |
| 服务名称 | 许可证分析服务（License Analysis API） |
| 接口版本 | `1.0.0` |
| 部署方式 | Docker Compose |
| 已验证环境 | Linux x86-64、Docker 28.2.2、Docker Compose 2.37.1；已完成 Compose 启动、规则库自动导入、健康检查及 `.tar.gz` 上传检测联调 |
| API 端口 | `8002/tcp`，可通过 `.env` 的 `LICENSE_API_PORT` 修改 |
| 健康检查 | `GET /health` |
| 在线接口文档 | `http://<服务器IP>:8002/docs` |

### 功能范围

| 场景 | 状态 | 说明 |
| --- | --- | --- |
| 上传软件包检测 | 已实现 | 上传 `.zip`、`.whl`、`.tar`、`.tar.gz`、`.tar.bz2`、`.tar.xz`、`.tgz` 后异步解压扫描 |
| GitHub 仓库 URL 检测 | 已实现 | 服务端执行 `git clone --depth 1` 后扫描 |
| 软件包清单检测 | 未实现 | 尚未提供软件名/版本/生态清单解析和自动下载接口 |
| 本地目录检测 | 已实现（Python 调用） | `license_check(<目录绝对路径>)`，不作为平台 HTTP 接口 |

服务不依赖源图（Sourcegraph）或其他代码检索平台。核心检测依赖本地 ScanCode Toolkit 与 MongoDB 许可证规则库；GitHub URL 场景另外依赖 `git` 和网络访问。

## 2. 交付物及目录结构

```text
license-check/
├── Dockerfile                              # API 镜像构建文件
├── docker-compose.yml                      # API + MongoDB 编排文件
├── .env.example                            # 部署配置样例
├── .dockerignore                           # 缩小镜像构建上下文
├── docker/mongo-init.sh                    # 首次启动时导入规则库
├── run_http_service.py                     # FastAPI/Uvicorn 入口
├── requirements.txt                        # Python 依赖（含上传所需 python-multipart）
├── scancode_toolkit-31.1.1rc0-py3-none-any.whl
├── src/
│   ├── http_service.py                     # API、上传安全校验、异步任务
│   ├── http_license_api.py                 # ScanCode 扫描与规则库查询
│   ├── licensedb.py                        # MongoDB 规则库访问
│   └── ltree.py                            # 许可证树和冲突分析
├── database/data/
│   ├── license_info.json                   # 许可证信息和分类
│   └── license_term.json                   # 许可证条款
├── runtime/                                # 首次启动自动创建，不纳入交付版本控制
│   ├── mongo/                              # MongoDB 持久化数据
│   └── api/                                # API 缓存、临时扫描和日志目录
└── doc/
    ├── README_许可证分析服务私有化部署.md
    └── 许可证分析接口使用说明.md
```

## 3. 软件环境和依赖组件

| 项目 | 要求/说明 |
| --- | --- |
| 操作系统 | 推荐 Ubuntu Server 22.04/24.04 LTS、x86-64 |
| Docker Engine | 24.0+（当前以 28.2.2 验证） |
| Docker Compose Plugin | 2.20+（当前以 2.37.1 验证） |
| CPU/内存 | 最低 4 核/8 GB，推荐 8 核/16 GB |
| 磁盘 | 最低 50 GB，推荐 100 GB；按软件包大小和并发量扩容 |

容器镜像包含 Python 3.12、ScanCode、FastAPI、Uvicorn、`git`、ICU 运行/编译依赖。MongoDB 使用官方 `mongo:7.0` 镜像。宿主机不需要安装 Python、ScanCode 或 MongoDB。

## 4. 服务、容器和启动依赖关系

| Compose 服务 | 容器职责 | 启动依赖 |
| --- | --- | --- |
| `mongo` | 许可证规则库、任务和检测结果持久化；首次空库时自动导入规则库 JSON | 无 |
| `license-api` | 接收上传包和 URL，解压/拉取，执行扫描并写入 MongoDB | 等待 `mongo` 健康检查通过 |

```text
链源罗盘 ──HTTP 8002──> license-api ──> MongoDB
                              ├──> 本地 ScanCode Toolkit
                              └──> GitHub（仅 URL 检测）
```

上传包和 URL 任务均由 API 进程中的 FastAPI 后台任务执行。服务重启会将未完成任务标记为失败，调用方应重新提交；后续可按实际并发和可靠性要求拆分独立 Worker。

## 5. 网络端口和存储目录

| 端口/目录 | 用途 |
| --- | --- |
| `8002/tcp` | 唯一对外开放的 REST API 端口 |
| `mongo:27017` | 仅 Docker 内部网络使用，不映射宿主机 |
| `runtime/mongo/` | MongoDB 持久化数据，含规则库、任务和结果 |
| `runtime/api/work/` | 上传包、解压源码和 URL 克隆仓库；任务结束自动清理 |
| `runtime/api/scancode-cache/` | ScanCode 缓存 |
| `runtime/api/scancode-tmp/` | ScanCode 临时文件 |

建议通过防火墙或反向代理仅允许平台网段访问 `8002`。当前 API 不内置认证和 TLS，生产部署应由平台网关/反向代理提供 HTTPS 和访问控制。

## 6. 配置文件及必须修改参数

```bash
cd /opt/license-check
cp .env.example .env
chmod 600 .env
vi .env
```

部署前必须把 `MONGO_ROOT_PASSWORD` 改成高强度密码。主要参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `MONGO_ROOT_USERNAME` | `sca` | MongoDB 管理账号 |
| `MONGO_ROOT_PASSWORD` | 无安全默认值 | 必须修改；仅保存在服务器 `.env` |
| `MONGODB_DB` | `sca` | 业务数据库名 |
| `LICENSE_API_PORT` | `8002` | 宿主机映射端口 |
| `LICENSE_API_UPLOAD_MAX_BYTES` | `524288000` | 单包上传上限，500 MiB |
| `LICENSE_API_EXTRACT_MAX_BYTES` | `2147483648` | 解压后总大小上限，2 GiB |
| `LICENSE_API_EXTRACT_MAX_FILES` | `20000` | 单包解压文件数上限 |

## 7. 实际部署步骤和执行命令

将完整源码交付目录复制到服务器，例如 `/opt/license-check`，然后执行：

```bash
cd /opt/license-check
cp .env.example .env
chmod 600 .env
vi .env                     # 必须修改 MONGO_ROOT_PASSWORD

docker compose --env-file .env build
docker compose --env-file .env up -d
docker compose --env-file .env ps
```

首次启动时 MongoDB 会执行 `docker/mongo-init.sh`，把 `database/data/license_info.json` 和 `license_term.json` 导入 `sca` 数据库。该初始化脚本仅在 `runtime/mongo/` 为空的首次初始化时自动运行。

离线部署时，需预先在联网环境构建 API 镜像并拉取 MongoDB 镜像，然后导出后带入服务器：

```bash
# 联网构建机
docker compose --env-file .env build
docker pull mongo:7.0
docker save -o license-analysis-images.tar license-analysis-api:1.0.0 mongo:7.0

# 离线服务器
docker load -i license-analysis-images.tar
docker compose --env-file .env up -d --no-build
```

> `docker save` 中的 API 镜像标签须与 `.env` 的 `LICENSE_API_IMAGE_TAG` 一致。

## 8. 数据库及规则库初始化、备份和恢复

首次 `docker compose up -d` 自动初始化许可证规则库，并在 API 首次连接时创建：

- `license_info`：许可证信息与分类；
- `license_term`：许可证条款；
- `license_api_tasks`：URL 和上传包任务；
- `license_api_repo_latest`：URL 检测的最近结果。

检查规则库：

```bash
docker compose --env-file .env exec mongo mongosh \
  -u "$MONGO_ROOT_USERNAME" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin \
  --eval 'db.getSiblingDB("sca").license_info.countDocuments()'
```

备份前停止 API 或确保没有运行任务；至少完整备份 `runtime/mongo/`。恢复到新服务器时，在停止服务后恢复该目录，再启动 Compose；不要对已有 Mongo 数据目录重复执行初始化导入。

## 9. 启动、停止、状态检查和日志

```bash
# 启动/重建后启动
docker compose --env-file .env up -d

# 停止容器（保留 runtime/ 持久化数据）
docker compose --env-file .env stop

# 重新启动
docker compose --env-file .env start

# 状态和健康检查
docker compose --env-file .env ps
curl -fsS http://127.0.0.1:8002/health

# 查看日志
docker compose --env-file .env logs -f license-api
docker compose --env-file .env logs -f mongo
```

如需删除容器但保留数据，使用 `docker compose down`，不要删除 `runtime/`。`docker compose down -v` 不适用于本项目的 bind mount 数据目录，但删除 `runtime/mongo/` 会永久清空规则库、任务和结果。

## 10. 部署完成后的功能验证

### 10.1 API 健康检查

```bash
curl -fsS http://127.0.0.1:8002/health
```

预期返回包含 `"status":"success"`、`"service":"license-analysis"`。

### 10.2 上传软件包检测

准备一个包含源码和 LICENSE 文件的测试压缩包，提交：

```bash
curl -sS -X POST 'http://127.0.0.1:8002/api/license/v1/packages/upload' \
  -F 'package=@./example-package.tar.gz'
```

记录返回的 `task_id`，查询：

```bash
curl -sS 'http://127.0.0.1:8002/api/license/v1/task/<task_id>'
curl -sS 'http://127.0.0.1:8002/api/license/v1/result/<task_id>'
```

预期任务最终为 `success`，结果中有 `results.license:`、`results.license_count:` 或 `results.license_tree:` 等许可证分析信息。上传包、解压目录完成后自动删除。

### 10.3 GitHub URL 检测（有公网时）

```bash
curl -sS -X POST 'http://127.0.0.1:8002/api/license/v1/metrics/generate' \
  -H 'Content-Type: application/json' \
  -d '{"repo_url":"https://github.com/pallets/flask"}'
```

按上传任务相同方式轮询 `task_id` 和获取结果。

## 11. 外部依赖和无公网限制

| 功能 | 外部依赖 | 无公网环境下的情况 |
| --- | --- | --- |
| 上传软件包检测 | 无；所需镜像和规则库可离线交付 | 可正常使用 |
| GitHub URL 检测 | GitHub、DNS、HTTPS、`git` | 不可用，任务会因 clone 失败 |
| 软件包清单检测 | 内部/公网软件源 | 当前未实现 |
| 源图等代码检索 | 不依赖 | 不影响检测 |

无公网环境需按第 7 节导入 Docker 镜像；之后上传实体软件包检测不需要联网。

## 12. 常见问题及处理方式

| 现象 | 原因/处理 |
| --- | --- |
| `license-api` 未启动或 Mongo 健康检查失败 | `docker compose logs mongo` 查看初始导入日志；核对 `.env` 密码；确认 `runtime/mongo/` 的宿主机权限和磁盘空间 |
| 上传返回 `413` | 软件包大于 `LICENSE_API_UPLOAD_MAX_BYTES`；评估磁盘和安全风险后调大该值并重启 API |
| 任务失败且提示 unsafe path/link/special file | 压缩包含路径穿越、绝对路径、软/硬链接或特殊文件；请重新打包为普通源码文件 |
| 任务失败且提示 archive expands | 解压结果超过总大小/文件数限制；检查是否为解压炸弹或按容量规划调整限制 |
| 上传后扫描失败 | `docker compose logs license-api` 查看 ScanCode 详细错误；确认包内有可扫描文本文件而非空包/纯二进制包 |
| GitHub URL 任务失败 | 无公网、代理/DNS 不可用、URL 非 GitHub 仓库或分支不存在；无公网时改用上传包检测 |
| 服务重启后任务失败 | 当前异步任务在 API 进程内执行；重新提交任务 |
| 规则库缺失 | 仅在 Mongo 数据目录为空时自动初始化；新环境删除 `runtime/mongo/` 后重新启动，或在维护窗口手工导入两个 JSON 文件 |

## 13. 服务接口及平台接入说明

完整字段和示例见：[许可证分析接口使用说明.md](许可证分析接口使用说明.md)。

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查 |
| `POST` | `/api/license/v1/packages/upload` | 上传软件包并提交检测 |
| `POST` | `/api/license/v1/metrics/generate` | 提交 GitHub 仓库 URL 检测 |
| `GET` | `/api/license/v1/task/{task_id}` | 查询任务状态 |
| `GET` | `/api/license/v1/result/{task_id}` | 获取检测结果 |
| `POST` | `/api/license/v1/metrics/query` | 查询 URL 最近结果 |
| `GET` | `/api/license/v1/metrics/repos/count` | 查询 URL 已分析仓库数量 |
| `GET` | `/api/license/v1/metrics/repos/search` | 搜索 URL 已分析仓库 |
| `GET` | `/api/license/v1/metrics/repos/analyzed` | 分页列出 URL 已分析仓库 |

平台统一流程：提交上传包或 URL → 保存 `task_id` → 轮询 `/task/{task_id}` → 成功后调用 `/result/{task_id}`。上传使用 `multipart/form-data`，字段名固定为 `package`；URL 提交使用 JSON。

## 14. 后续待补齐

软件包清单检测（名称、版本、生态、下载地址）尚未实现。后续需定义清单格式、对接内部制品库/软件源、增加批量异步 Worker 与重试机制，并在无公网环境下明确内部镜像仓库策略。
