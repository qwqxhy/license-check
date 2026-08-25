# 许可证分析服务麒麟离线部署（简易命令版）

> 适用：麒麟 V10 SP3 x86_64、系统自带 Python 3.7、无公网 ECS。全程使用 `root` 执行。

## 1. 准备目录

```bash
mkdir -p /opt/install-media/license-analysis
cd /opt/install-media/license-analysis
ls -lh
```

确认目录中已有：

```text
python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz
python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz.sha256
license-analysis-1.0.1-kylin-v10sp3-x86_64-py311.tar.gz
license-analysis-1.0.1-kylin-v10sp3-x86_64-py311.tar.gz.sha256
```

## 2. 安装 Python 3.11

```bash
cd /opt/install-media/license-analysis

sha256sum -c python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz.sha256
tar -xzf python-3.11.14-kylin-v10sp3-x86_64-runtime.tar.gz
cd python-3.11.14-kylin-v10sp3-x86_64-runtime
sha256sum -c SHA256SUMS
bash install-python-runtime.sh

/opt/python3.11/bin/python3.11 --version
```

## 3. 安装应用

```bash
cd /opt/install-media/license-analysis

sha256sum -c license-analysis-1.0.1-kylin-v10sp3-x86_64-py311.tar.gz.sha256
tar -xzf license-analysis-1.0.1-kylin-v10sp3-x86_64-py311.tar.gz
cd license-analysis-1.0.1-kylin-v10sp3-x86_64-py311
sha256sum -c SHA256SUMS

PYTHON_BIN=/opt/python3.11/bin/python3.11 \
bash deploy/kylin/install.sh
```

## 4. 配置 MongoDB

```bash
vi /etc/license-analysis/license-analysis.env
```

修改为实际信息：

```dotenv
MONGODB_DB=sca
MONGODB_URL='mongodb://license_analysis:<PASSWORD>@<MONGODB_IP>:27017/sca?authSource=sca'
```

```bash
chown root:license-analysis /etc/license-analysis/license-analysis.env
chmod 640 /etc/license-analysis/license-analysis.env
```

## 5. 初始化规则库

```bash
sudo -u license-analysis bash -c '
set -a
source /etc/license-analysis/license-analysis.env
set +a
/opt/license-analysis/venv/bin/python \
/opt/license-analysis/current/deploy/kylin/init_mongodb.py --yes
'
```

## 6. 启动前检查

```bash
sudo -u license-analysis bash -c '
set -a
source /etc/license-analysis/license-analysis.env
set +a
/opt/license-analysis/venv/bin/python \
/opt/license-analysis/current/deploy/kylin/preflight.py
'
```

## 7. 启动服务

```bash
systemctl enable --now license-analysis
systemctl status license-analysis --no-pager
```

## 8. 健康检查

```bash
curl -fsS http://127.0.0.1:8002/health
echo

curl -fsS http://127.0.0.1:8002/api/license/v1/metrics/repos/count
echo
```

## 9. 上传软件包验收

```bash
curl -sS -X POST \
http://127.0.0.1:8002/api/license/v1/packages/upload \
-F 'package=@/path/to/example-package.tar.gz'
echo
```

使用返回的 `task_id` 查询：

```bash
TASK_ID='<TASK_ID>'

curl -sS "http://127.0.0.1:8002/api/license/v1/task/$TASK_ID"
echo

curl -sS "http://127.0.0.1:8002/api/license/v1/result/$TASK_ID" \
| /opt/license-analysis/venv/bin/python -m json.tool
```

## 10. 常用运维命令

```bash
systemctl start license-analysis
systemctl stop license-analysis
systemctl restart license-analysis
systemctl status license-analysis --no-pager

journalctl -u license-analysis -n 200 --no-pager
journalctl -u license-analysis -f
```

## 11. 端口

```text
应用入站：8002/tcp
MongoDB 出站：<MONGODB_IP>:27017/tcp
```
