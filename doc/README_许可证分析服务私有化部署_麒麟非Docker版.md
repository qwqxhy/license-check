# 许可证分析服务私有化部署 README（麒麟非 Docker 版）

> 适用于目标服务器使用麒麟 V10 SP3、yum 源可能不完整，并已提供信创版 MongoDB 的场景。本方案采用“离线 `tar.gz` 交付包 + Python 虚拟环境 + systemd + 外部 MongoDB 6.0”，不在目标服务器安装或启动 MongoDB。MongoDB 6.0 为首选版本。

## 1. 服务信息与方案结论

| 项目 | 内容 |
| --- | --- |
| 服务名称 | 许可证分析服务（License Analysis API） |
| 接口版本 | `1.0.0` |
| 部署方式 | 非 Docker；离线 tar 包安装，systemd 托管 |
| 操作系统 | 麒麟 V10 SP3，x86_64 或 aarch64；交付包必须按架构分别构建 |
| Python | 3.10～3.12，建议 3.10/3.11 |
| 数据库 | 优先使用现有信创版 MongoDB 6.0 |
| API 端口 | `8002/tcp`，可修改 |
| 健康检查 | `GET /health`；就绪检查同时调用仓库数量接口 |
| 日志 | systemd journal：`journalctl -u license-analysis` |
| 当前验证范围 | 已在 Linux x86_64 完成完整 wheelhouse 构建、离线安装、ScanCode 预检、临时原生 API 启动及 MongoDB 查询；正式包仍须在麒麟 V10 SP3 且匹配 CPU/Python 的环境构建并验收 |

当前功能范围：

| 场景 | 状态 | 无公网环境 |
| --- | --- | --- |
| 上传软件包检测 | 已实现 | 可用 |
| GitHub 仓库 URL 检测 | 已实现 | GitHub 不可达时不可用 |
| 软件包清单检测 | 未实现 | 不可用 |
| 任务、结果和仓库分页查询 | 已实现 | 可用 |

服务使用本地 ScanCode Toolkit，不使用已废弃的轻量扫描器，不依赖源图或其他代码检索服务。

### 1.1 容器与交付方式说明

平台的“Docker 不直接支持”要求需区分运行依赖和交付介质。本服务本质上是 Python 进程，ScanCode 和 MongoDB 访问都不要求 Docker 守护进程，因此不属于“必须转为 container 并由 K8s 管理”的服务。本次选择原生 tar 包交付和 systemd 运行，目标机无需 Docker/containerd。如平台后续统一要求 K8s，再单独增加离线容器镜像 tar 和 K8s 资源清单，不与本交付包混用。

## 2. 数据库选型

对方可提供 MySQL 8.0、MongoDB 4.2/5.0/6.0、PostgreSQL 14/16（16 待确认）。当前代码原生使用 MongoDB 文档结构保存许可证树、冲突列表和扫描结果，因此选择 MongoDB 可以避免修改持久化模型，风险最低。

| 数据库 | 本方案状态 | 说明 |
| --- | --- | --- |
| 信创 MongoDB 6.0 | **首选** | 按本 README 部署、验收 |
| 信创 MongoDB 5.0 | 备选 | 需单独完成驱动、认证和索引兼容测试 |
| 信创 MongoDB 4.2 | 不建议 | 版本较旧，不作为本次交付基线 |
| MySQL 8.0 | 不采用 | 需切换到另一套 MySQL 持久化实现 |
| PostgreSQL 14/16 | 不采用 | 当前没有 PostgreSQL 存储实现，16 是否可用不影响本方案 |

信创 MongoDB 应兼容标准 MongoDB 协议及以下能力：SCRAM 认证、`find/update/upsert`、`bulkWrite`、BSON 嵌套文档、唯一索引和普通索引。正式部署前使用本交付包的 `preflight.py` 验证。

## 3. 架构、端口与依赖关系

```text
平台/调用方 ──HTTP 8002──> license-analysis（systemd）
                                  ├──> 本地 ScanCode Toolkit
                                  ├──> 信创 MongoDB 6.0：27017
                                  └──> GitHub HTTPS：443（仅 URL 检测）
```

| 方向 | 端口 | 用途 |
| --- | --- | --- |
| 入站 | `8002/tcp` | 平台访问许可证 API |
| 出站 | `<MongoDB IP>:27017/tcp` | 连接对方已有 MongoDB，不占本机 27017 |
| 出站（可选） | `443/tcp` | GitHub URL 检测；纯上传模式无需公网 |

应用使用一个 MongoDB 业务库（默认 `sca`）及以下集合：

- `license_info`：许可证基础信息；
- `license_term`：许可证条款责任矩阵；
- `license_api_tasks`：任务记录；
- `license_api_repo_latest`：仓库最新检测结果。

## 4. 交付物目录

交付物由构建脚本从 `license-check` 仓库中裁剪生成，不直接压缩整个源码仓库。不会包含 `.git`、本机配置、批量扫描清单、历史结果、开发文档或与运行无关的脚本。

根据是否能获得匹配的麒麟构建机，交付物分为两类：

| 交付物 | 生成环境 | 用途 |
| --- | --- | --- |
| `license-analysis-<version>-kylin-v10sp3-build-source.tar.gz` | 开发机可生成 | 交给对方在麒麟 V10 SP3 构建机上二次构建，不能直接安装 |
| `python-3.11.14-kylin-v10sp3-<arch>-runtime.tar.gz` | 匹配的麒麟 V10 SP3/CPU | 为只有 Python 3.7 的内网 ECS 安装应用专用 Python 3.11 |
| `license-analysis-<version>-kylin-v10sp3-<arch>-py<version>.tar.gz` | 匹配的麒麟 V10 SP3/CPU/Python | 最终离线安装包，解压后执行 `install.sh` |

如开发方没有匹配的麒麟构建机，先在开发机执行：

```bash
bash deploy/kylin/build_source_handoff.sh 1.0.0
```

将生成的源包、`.sha256` 文件和本 README 交给对方。源包内已包含必要源码、规则库、ScanCode wheel、构建脚本和文档，但尚未包含与目标 CPU/ICU 匹配的完整 wheelhouse。

完整离线包解压后结构：

```text
license-analysis-1.0.0-kylin-v10sp3-<arch>-<python>/
├── BUILD-INFO
├── SHA256SUMS
├── run_http_service.py
├── requirements-kylin.txt
├── wheelhouse/                    # ScanCode 及与目标麒麟/CPU/Python 匹配的全部离线 wheel
├── os-packages/                  # 可选；完整 yum 源下准备的基础 RPM 及闭包
├── src/                           # API、ScanCode 调用和许可证分析代码
├── database/data/
│   ├── license_info.json
│   └── license_term.json
├── deploy/kylin/
│   ├── install.sh
│   ├── build_python_runtime_bundle.sh
│   ├── collect_python_runtime_rpms.sh
│   ├── init_mongodb.py
│   ├── preflight.py
│   ├── healthcheck.sh
│   ├── license-analysis.env.example
│   └── license-analysis.service
└── doc/
    ├── README_许可证分析服务私有化部署_麒麟非Docker版.md
    └── 许可证分析接口使用说明.md
```

安装后的默认目录：

```text
/opt/license-analysis/current/                 # 当前应用版本
/opt/license-analysis/venv/                    # 当前 Python 虚拟环境
/etc/license-analysis/license-analysis.env     # 密码和运行配置，0640
/var/lib/license-analysis/work/                # 上传、解压、克隆工作目录
/var/lib/license-analysis/scancode-cache/      # ScanCode 缓存
/var/lib/license-analysis/scancode-tmp/        # ScanCode 临时文件
/etc/systemd/system/license-analysis.service   # systemd 单元
```

## 5. 服务器前置条件

建议资源为 8 核 CPU、16 GB 内存、100 GB 可用磁盘；32 核、64 GB、1.5 TB 配置充足。目标服务器需要：

1. 麒麟 V10 SP3 和 systemd；
2. 应用专用 Python 3.10～3.12，且 `python -m venv` 可用；麒麟自带 Python 3.7 保留不动；
3. `libicu` 运行库、`curl`、`tar`、`gzip`；
4. URL 检测还需要 `git` 和 GitHub 网络访问；
5. 部署管理员可执行 `sudo`，平台网段可访问本机 `8002`；
6. 本机能访问信创 MongoDB 6.0 的 IP 和 27017 端口。

目标机不需要 `gcc`、`g++`、`python-devel`、`libicu-devel` 等编译工具；这些仅在制作 wheelhouse 的联网构建机使用。缺少运行包时，应由系统管理员从麒麟 V10 SP3 安装介质或完整 RPM 源收集依赖闭包，放入交付包的 `os-packages/`。不能混用其他麒麟版本或 Ubuntu/Debian 包。

检查：

```bash
cat /etc/os-release
uname -m
/opt/python3.11/bin/python3.11 --version
/opt/python3.11/bin/python3.11 -m venv /tmp/license-venv-check
curl --version
systemctl --version
```

## 6. 联网麒麟构建机：制作离线 tar 包

### 6.0 目标机只有 Python 3.7 时的交付物

麒麟 V10 SP3 可能自带 Python 3.7，不要替换 `/usr/bin/python3`。在与目标机同版本、同架构的联网麒麟构建机上，先将 Python 3.11.14 安装到 `/opt/python3.11`。为纯内网 ECS 收集运行库 RPM 及依赖闭包：

```bash
cd /data/license-analysis-build/license-analysis-1.0.0-kylin-v10sp3-build-source
chmod +x deploy/kylin/collect_python_runtime_rpms.sh

PYTHON_PREFIX=/opt/python3.11 \
OUTPUT_DIR=/data/license-analysis-build/python-runtime-rpms \
  bash deploy/kylin/collect_python_runtime_rpms.sh
```

如脚本提示缺少 `dnf download`/`yumdownloader`，仅在这台联网构建机安装麒麟提供的下载插件或 `yum-utils`，然后重试。收集完成后生成独立运行时包：

```bash
cd /data/license-analysis-build/license-analysis-1.0.0-kylin-v10sp3-build-source
chmod +x deploy/kylin/build_python_runtime_bundle.sh

PYTHON_PREFIX=/opt/python3.11 \
OS_PACKAGES_DIR=/data/license-analysis-build/python-runtime-rpms \
OUTPUT_DIR=/data/license-analysis-build/final-dist \
  bash deploy/kylin/build_python_runtime_bundle.sh
```

生成：

```text
python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz
python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz.sha256
```

该包与应用包分开交付，固定安装到 `/opt/python3.11`，不修改系统 Python 3.7。二进制运行时仍依赖麒麟的 glibc、OpenSSL、libffi、zlib、bzip2、xz、SQLite、readline 等动态库，因此必须在匹配的麒麟 V10 SP3/x86_64 上制作和验收。如目标系统缺失运行库，将对应 RPM 依赖闭包放入 `OS_PACKAGES_DIR` 后重新生成运行时包。

### 6.1 关键要求

Python 的 PyICU 等依赖包含本地编译产物。构建机必须满足：

- 麒麟 V10 SP3，并与目标机补丁级别尽量一致；
- 与目标机相同 CPU 架构（x86_64 或 aarch64）；
- 与目标机相同 Python 次版本；
- 安装 Python 开发包、C/C++ 编译器和 ICU 开发包。

不能在 Ubuntu x86_64 上制作一个包，然后同时用于麒麟 ARM64。两个架构应分别构建和验收。

### 6.2 构建命令

在联网麒麟构建机进入完整源码目录，或解压上述 `build-source.tar.gz` 后进入其目录：

```bash
cd /opt/build/license-check
chmod +x deploy/kylin/*.sh
PYTHON_BIN=/usr/bin/python3 \
  bash deploy/kylin/build_offline_bundle.sh 1.0.0
```

如使用上述独立 Python 3.11，应改为：

```bash
PYTHON_BIN=/opt/python3.11/bin/python3.11 \
OUTPUT_DIR=/data/license-analysis-build/final-dist \
  bash deploy/kylin/build_offline_bundle.sh 1.0.0
```

如目标机可能缺少 Python/venv、ICU 等基础 RPM，先由系统管理员在完整的麒麟 V10 SP3 软件源环境中收集所需 RPM 和全部依赖，再一并打包：

```bash
PYTHON_BIN=/usr/bin/python3 \
OS_PACKAGES_DIR=/opt/license-analysis-offline-rpms \
  bash deploy/kylin/build_offline_bundle.sh 1.0.0
```

`OS_PACKAGES_DIR` 只接受 RPM 目录，构建脚本会在目录为空时拒绝构建。RPM 具体包名受平台 Python 版本和内部源影响，必须由对方麒麟管理员确认，不在 Ubuntu 上下载替代 RPM。

生成：

```text
dist/license-analysis-1.0.0-kylin-v10sp3-x86_64-py311.tar.gz
dist/license-analysis-1.0.0-kylin-v10sp3-x86_64-py311.tar.gz.sha256
```

ARM64/Python 3.11 构建机会生成 `...-kylin-v10sp3-aarch64-py311.tar.gz`。构建过程访问 Python 包源仅发生在联网构建机；目标机安装使用 `--no-index`，不会联网。安装脚本会校验麒麟 V10 SP3、CPU 架构和 Python 主/次版本，不匹配时拒绝安装。

## 7. MongoDB 6.0 准备

由数据库管理员在信创 MongoDB 6.0 中创建业务库用户。示例仅供 DBA 参考，密码由对方密码系统生成：

```javascript
use sca
db.createUser({
  user: "license_analysis",
  pwd: passwordPrompt(),
  roles: [{ role: "readWrite", db: "sca" }]
})
```

部署前确认：

- MongoDB 地址和端口；
- 用户创建在哪个认证库，本例为 `sca`；
- 客户端服务器已加入访问白名单；
- 用户具备业务集合读写和建索引权限；
- 已确定数据库备份、审计和密码轮换策略。

不要将真实密码写入 README、Git、命令截图或聊天记录。URI 中的特殊字符必须进行百分号编码。

## 8. 内网麒麟服务器：安装步骤

### 8.0 首先安装应用专用 Python 3.11

如内网 ECS 只有系统 Python 3.7，先传入 Python 运行时包及其 `.sha256` 文件，在同一目录执行：

```bash
sha256sum -c python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz.sha256
tar -xzf python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz
cd python-3.11.14-kylin-v10sp3-x86_64-runtime
sha256sum -c SHA256SUMS
sudo bash install-python-runtime.sh
```

验证：

```bash
/opt/python3.11/bin/python3.11 --version
/opt/python3.11/bin/python3.11 -c 'import ssl,sqlite3,bz2,lzma,ctypes,readline,venv; print("Python modules OK")'
```

### 8.1 传输和校验

将 tar 包和 `.sha256` 文件通过受控介质传入目标服务器：

```bash
cd /opt/install-media
sha256sum -c license-analysis-1.0.0-kylin-v10sp3-x86_64-py311.tar.gz.sha256
tar -xzf license-analysis-1.0.0-kylin-v10sp3-x86_64-py311.tar.gz
cd license-analysis-1.0.0-kylin-v10sp3-x86_64-py311
sha256sum -c SHA256SUMS
```

如交付包包含 `os-packages/`，先由系统管理员审核 RPM 清单并离线安装；不建议由应用脚本自动修改系统包：

```bash
sudo yum --disablerepo='*' localinstall os-packages/*.rpm
```

### 8.2 安装应用和 systemd 单元

```bash
sudo PYTHON_BIN=/opt/python3.11/bin/python3.11 bash deploy/kylin/install.sh
```

脚本执行以下操作，但不会直接启动服务：

1. 创建低权限用户 `license-analysis`；
2. 安装程序到 `/opt/license-analysis/releases/1.0.0`；
3. 使用离线 wheelhouse 创建虚拟环境；
4. 创建数据、缓存和临时目录；
5. 预生成 ScanCode 许可证索引，避免低权限服务用户首次扫描时写入 `site-packages`；
6. 安装 systemd 单元；
7. 首次创建 `/etc/license-analysis/license-analysis.env`。

## 9. 配置参数

编辑配置：

```bash
sudo vi /etc/license-analysis/license-analysis.env
```

必须修改：

```dotenv
MONGODB_DB=sca
MONGODB_URL='mongodb://license_analysis:<编码后的密码>@<MongoDB-IP>:27017/sca?authSource=sca'
```

主要参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `LICENSE_API_HOST` | `0.0.0.0` | API 监听地址 |
| `LICENSE_API_PORT` | `8002` | API 监听端口 |
| `LICENSE_API_WORK_DIR` | `/var/lib/license-analysis/work` | 上传、解压和克隆目录 |
| `LICENSE_API_UPLOAD_MAX_BYTES` | `524288000` | 单个上传包上限 500 MiB |
| `LICENSE_API_EXTRACT_MAX_BYTES` | `2147483648` | 解压后总大小上限 2 GiB |
| `LICENSE_API_EXTRACT_MAX_FILES` | `20000` | 解压文件数上限 |
| `SCANCODE_CACHE` | `/var/lib/license-analysis/scancode-cache` | ScanCode 缓存 |
| `SCANCODE_TEMP` | `/var/lib/license-analysis/scancode-tmp` | ScanCode 临时文件 |
| `MONGODB_URL` | 必须修改 | 完整 MongoDB 连接串 |
| `MONGODB_DB` | `sca` | 业务数据库名 |

配置权限应保持为 `root:license-analysis 0640`：

```bash
sudo chown root:license-analysis /etc/license-analysis/license-analysis.env
sudo chmod 0640 /etc/license-analysis/license-analysis.env
```

## 10. 初始化许可证规则库

先加载配置，再进行幂等初始化：

```bash
sudo -u license-analysis bash -c '
  set -a
  source /etc/license-analysis/license-analysis.env
  set +a
  /opt/license-analysis/venv/bin/python \
    /opt/license-analysis/current/deploy/kylin/init_mongodb.py --yes
'
```

初始化采用基于 `key`/`license_key` 的 upsert，不删除已有任务或检测结果。重复执行会更新同键规则，而不是重复插入。

如目标数据库中已有正式规则库，先由 DBA 比较数量和来源，再决定是否执行；禁止未经确认使用清库或 `drop` 命令。

## 11. 启动前检查

```bash
sudo -u license-analysis bash -c '
  set -a
  source /etc/license-analysis/license-analysis.env
  set +a
  /opt/license-analysis/venv/bin/python \
    /opt/license-analysis/current/deploy/kylin/preflight.py
'
```

预期全部显示 `[ OK ]`，包括：Python、ScanCode 真实许可证扫描、三个可写目录、MongoDB 版本和规则库数量。信创 MongoDB 如果不兼容标准协议，会在这一步暴露，而不是等到平台联调时发现。

## 12. 服务启停、状态和日志

```bash
# 设置开机自启并立即启动
sudo systemctl enable --now license-analysis

# 状态和健康检查
systemctl status license-analysis --no-pager
curl -fsS http://127.0.0.1:8002/health

# 同时检查 API 和数据库查询
sudo -u license-analysis bash -c '
  source /etc/license-analysis/license-analysis.env
  /opt/license-analysis/current/deploy/kylin/healthcheck.sh
'

# 日志
journalctl -u license-analysis -n 200 --no-pager
journalctl -u license-analysis -f

# 停止、启动、重启
sudo systemctl stop license-analysis
sudo systemctl start license-analysis
sudo systemctl restart license-analysis
```

本方案不使用 tmux。服务退出后 systemd 会按策略自动重启，日志统一进入 journal。

## 13. 功能验收

### 13.1 健康和数据库接口

```bash
curl -fsS http://127.0.0.1:8002/health
curl -fsS http://127.0.0.1:8002/api/license/v1/metrics/repos/count
```

第一条验证 HTTP 进程，第二条会访问 MongoDB，可作为就绪检查。

### 13.2 上传软件包检测

```bash
curl -sS -X POST 'http://127.0.0.1:8002/api/license/v1/packages/upload' \
  -F 'package=@./example-package.tar.gz'
```

记录 `task_id` 后轮询：

```bash
curl -sS 'http://127.0.0.1:8002/api/license/v1/task/<task_id>'
curl -sS 'http://127.0.0.1:8002/api/license/v1/result/<task_id>'
```

预期最终为 `success`，结果中 `scan_backend` 为 `scancode`，并包含许可证分布或许可证树。

### 13.3 URL 检测（仅有公网或内部代理时）

```bash
curl -sS -X POST 'http://127.0.0.1:8002/api/license/v1/metrics/generate' \
  -H 'Content-Type: application/json' \
  -d '{"repo_url":"https://github.com/psf/requests"}'
```

无公网环境跳过本项，以软件包上传作为核心验收。

## 14. 存储、备份与升级

| 目录/数据 | 处理方式 |
| --- | --- |
| `/opt/license-analysis/releases/` | 保留当前及上一版本，便于回滚 |
| `/etc/license-analysis/` | 纳入配置备份，但严格保护密码 |
| `/var/lib/license-analysis/work/` | 任务完成自动清理，异常任务可人工检查 |
| `/var/lib/license-analysis/scancode-cache/` | 可清理并自动重建，不是业务数据 |
| MongoDB `sca` 库 | 由数据库平台统一备份，是规则、任务和结果的正式数据 |

升级时先停止服务，备份配置和数据库，再安装新版本：

```bash
sudo systemctl stop license-analysis
sudo bash deploy/kylin/install.sh
sudo systemctl start license-analysis
```

安装脚本不会覆盖已有配置文件。正式升级应重新执行预检和上传包验收。

如需迁移现有百万仓库结果，应由双方 MongoDB 管理员制定逻辑迁移方案并核对源/目标版本。不同大版本或信创实现之间不要直接复制 WiredTiger 数据目录，也不要未经厂商确认直接使用跨版本 `mongorestore`。

## 15. 常见问题

| 现象 | 处理方式 |
| --- | --- |
| 安装时提示 wheel 不兼容 | 交付包与麒麟版本、CPU 架构或 Python 次版本不一致；在匹配构建机重新制作 |
| `scancode --version` 失败或 ICU 错误 | 构建/目标 ICU 版本不一致；确认使用相同麒麟版本构建并安装对应 `libicu` 运行库 |
| MongoDB 认证失败 | 核对用户所在认证库、URI 的 `authSource`、密码编码和 IP 白名单 |
| MongoDB 可 ping 但创建索引失败 | DBA 未授予建索引权限；由 DBA 预建索引或调整业务库权限 |
| `/health` 成功但仓库数量接口 503 | API 进程正常但 MongoDB 不可用；检查网络、认证、白名单和数据库状态 |
| 上传返回 413 | 上传包超过限制；评估磁盘风险后修改配置并重启 |
| 扫描任务提示解压超限 | 软件包超过总大小/文件数限制，或疑似解压炸弹 |
| GitHub URL 任务失败 | 目标环境无公网、DNS/代理不可用；改用上传软件包检测 |
| 服务重启后任务失败 | 后台任务随 API 进程运行；重新提交任务 |
| 8002 已占用 | 修改 `LICENSE_API_PORT`，并同步调整平台访问地址和防火墙 |

## 16. 接口与平台接入

完整接口字段见 [许可证分析接口使用说明.md](许可证分析接口使用说明.md)。主要接口：

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `GET` | `/health` | 进程健康检查 |
| `POST` | `/api/license/v1/packages/upload` | 上传软件包检测 |
| `POST` | `/api/license/v1/metrics/generate` | 提交 GitHub URL 检测 |
| `GET` | `/api/license/v1/task/{task_id}` | 查询任务状态 |
| `GET` | `/api/license/v1/result/{task_id}` | 查询检测结果 |
| `POST` | `/api/license/v1/metrics/query` | 按 URL 查询最近结果 |
| `GET` | `/api/license/v1/metrics/repos/count` | 数据库和仓库结果数量检查 |

平台流程：上传软件包或提交 URL → 保存 `task_id` → 轮询任务状态 → 成功后查询结果。生产环境建议由平台网关提供 TLS、身份认证、限流和访问审计，API 的 8002 端口仅对白名单网段开放。
