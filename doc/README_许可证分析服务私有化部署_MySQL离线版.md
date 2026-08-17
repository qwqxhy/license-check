# 许可证分析服务私有化部署 README（MySQL 离线版）

> 适用于目标内网服务器不能访问公网、已有或允许部署 MySQL 的场景。本版本使用 Docker Compose 部署 API 和 MySQL，所有许可证规则库、任务及检测结果均存储于 MySQL；不依赖 MongoDB。

## 1. 服务信息与能力边界

| 项目 | 内容 |
| --- | --- |
| 服务名称 | 许可证分析服务（License Analysis API） |
| 接口版本 | `1.0.0` |
| 部署方式 | Docker Compose：`license-api` + `mysql` |
| 数据库 | MySQL 8.4，使用 `utf8mb4` |
| 对外端口 | `8002/tcp`，可通过 `.env` 修改 |
| 健康检查 | `GET /health` |
| 在线文档 | `http://<服务器IP>:8002/docs` |
| 已验证环境 | Docker Engine 28.2.2、Docker Compose 2.37.1、MySQL 8.4（本分支 Docker Compose 联调） |

当前已实现：

- 上传软件包检测：支持 `.zip`、`.whl`、`.tar`、`.tar.gz`、`.tar.bz2`、`.tar.xz`、`.tgz`；
- GitHub 仓库 URL 检测：服务端 `git clone` 后使用 ScanCode 检测；
- 任务状态、结果、许可证统计和冲突结果查询。

无公网内网中，上传软件包检测可正常使用；GitHub URL 检测不能使用，除非服务器可访问内部 Git 镜像且后续按镜像地址适配接口。软件包清单检测尚未实现。

## 2. 交付物与容器关系

```text
license-check/
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── scancode_toolkit-31.1.1rc0-py3-none-any.whl
├── database/data/
│   ├── license_info.json       # 许可证信息、分类规则库
│   └── license_term.json       # 许可证条款规则库
├── src/
│   ├── http_service.py         # API、上传安全校验、任务管理
│   ├── mysql_store.py          # MySQL 存储层和规则库初始化
│   ├── http_license_api.py     # ScanCode 检测
│   └── ltree.py                # 许可证树与冲突分析
└── runtime/                    # 首次启动后自动创建，不纳入交付包
    ├── mysql/                  # MySQL 数据目录
    └── api/                    # 上传、扫描缓存、临时文件
```

| Compose 服务 | 作用 | 依赖 |
| --- | --- | --- |
| `mysql` | 保存规则库、任务和检测结果 | 无 |
| `license-api` | 接收任务、调用 ScanCode、写入 MySQL | 等待 MySQL 健康检查通过 |

MySQL 不映射宿主机端口，仅供 Docker 内部网络访问。API 使用 `8002` 对外服务。

## 3. 前置环境

目标服务器需安装 Docker Engine 24+ 和 Docker Compose Plugin 2.20+。建议 x86-64、4 核 8 GB 内存、50 GB 可用磁盘；扫描大软件包时应增加磁盘容量。

离线部署前，联网构建机需要能访问 Docker Hub 和 Python 包源，以构建 API 镜像。目标内网服务器不需要 Python、ScanCode、MySQL 或公网访问。

## 4. 配置

```bash
cd /opt/license-check
cp .env.example .env
chmod 600 .env
vi .env
```

必须设置两个不同的高强度密码：

```dotenv
MYSQL_DATABASE=sca
MYSQL_USER=sca
MYSQL_PASSWORD=<应用数据库密码>
MYSQL_ROOT_PASSWORD=<MySQL root 密码>
LICENSE_API_PORT=8002
LICENSE_API_IMAGE_TAG=1.0.0
```

可选的上传限制：

```dotenv
LICENSE_API_UPLOAD_MAX_BYTES=524288000
LICENSE_API_EXTRACT_MAX_BYTES=2147483648
LICENSE_API_EXTRACT_MAX_FILES=20000
```

## 5. 联网构建机：准备离线交付包

在联网构建机的源码目录执行：

```bash
cp .env.example .env
# .env 中至少填写 MYSQL_PASSWORD、MYSQL_ROOT_PASSWORD
docker compose --env-file .env build
docker pull mysql:8.4
docker save -o license-analysis-mysql-images.tar \
  license-analysis-api-mysql:1.0.0 mysql:8.4
```

将以下内容通过受控介质带入内网服务器：源码目录（含 `database/data/`）、`.env`、`license-analysis-mysql-images.tar`。建议用 `sha256sum` 对镜像包和源码压缩包进行完整性校验。

## 6. 内网服务器：离线部署步骤

```bash
cd /opt/license-check
docker load -i license-analysis-mysql-images.tar
docker compose --env-file .env up -d --no-build
docker compose --env-file .env ps
```

首次 API 连接 MySQL 时会自动：

1. 创建 `license_info`、`license_term`、`license_api_tasks`、`license_api_repo_latest` 表和索引；
2. 从 `database/data/license_info.json`、`license_term.json` 导入规则库；
3. 后续重启以 `INSERT IGNORE` 方式检查规则库，不会覆盖已存在记录。

检查：

```bash
curl -fsS http://127.0.0.1:8002/health
docker compose --env-file .env logs -f license-api
docker compose --env-file .env exec mysql mysql -usca -p -e 'USE sca; SELECT COUNT(*) FROM license_info;'
```

首次初始化完成后，上述两张规则表的记录数应分别为 `1879` 和 `1707`。执行上传软件包验收接口也会触发初始化。

## 7. 服务运维

```bash
# 查看状态和日志
docker compose --env-file .env ps
docker compose --env-file .env logs -f license-api
docker compose --env-file .env logs -f mysql

# 停止/启动（保留数据）
docker compose --env-file .env stop
docker compose --env-file .env start

# 删除容器但保留 runtime/ 数据
docker compose --env-file .env down
```

不要删除 `runtime/mysql/`，否则会清空规则库、任务和结果。备份时先停止 API 或确保没有运行任务，然后备份整个 `runtime/mysql/`；恢复时在停止 Compose 后还原该目录。

## 8. 功能验收

在离线服务器准备一个含源码和 `LICENSE` 文件的压缩包：

```bash
curl -sS -X POST 'http://127.0.0.1:8002/api/license/v1/packages/upload' \
  -F 'package=@./example-package.tar.gz'
```

保存响应中的 `task_id`，再查询：

```bash
curl -sS 'http://127.0.0.1:8002/api/license/v1/task/<task_id>'
curl -sS 'http://127.0.0.1:8002/api/license/v1/result/<task_id>'
```

预期任务状态为 `success`，结果中出现 `results.license:`、`results.license_count:`、`results.license_conflict:` 等字段。完整接口说明见 [许可证分析接口使用说明.md](许可证分析接口使用说明.md)。

平台通过 HTTP 调用本服务即可：先调用上传接口获取 `task_id`，再轮询任务状态和结果接口；接口地址可在 `http://<服务器IP>:8002/docs` 查看。

## 9. 无公网功能限制与常见问题

| 项目 | 说明/处理 |
| --- | --- |
| 上传软件包检测 | 可用，不访问公网 |
| GitHub URL 检测 | 不可用；GitHub 无法访问时 `git clone` 会失败 |
| 软件包清单检测 | 当前未实现 |
| MySQL 未健康 | 执行 `docker compose logs mysql`；检查 `.env` 密码、`runtime/mysql/` 权限和磁盘空间 |
| API 返回 `503 mysql unavailable` | 检查 `docker compose ps`；确认 API 与 MySQL 在同一 Compose 网络，且 MySQL 健康检查通过 |
| 上传任务失败 | 查看 `docker compose logs license-api`；检查压缩包是否为空、是否包含符号链接/路径穿越，及解压大小限制 |
| 启动后规则库为空 | 确认 `database/data/*.json` 完整存在；检查 API 启动日志中的 MySQL 初始化错误 |
| 服务重启后未完成任务失败 | 当前后台任务随 API 进程运行，重新提交该任务即可 |
