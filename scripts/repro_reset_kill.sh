#!/usr/bin/env bash
# 「重置样盘中途强停」本地复现入口：自动准备 Flask 后运行 scripts/repro_reset_kill.py。
# 默认原生进程模式（脚本自行拉起/SIGKILL/重启 python app.py，等价 docker compose kill/up）；
# 有 Docker 的环境可改用容器级复现：
#     python3 scripts/repro_reset_kill.py --mode docker
set -euo pipefail
cd "$(dirname "$0")/.."

PY="${PYTHON:-python3}"

if ! "$PY" -c "import flask" >/dev/null 2>&1; then
  echo "[repro] 系统 Python 缺少 Flask，尝试安装 requirements.txt …"
  if "$PY" -m pip --version >/dev/null 2>&1; then
    "$PY" -m pip install -r requirements.txt
  elif command -v pip3 >/dev/null 2>&1; then
    pip3 install -r requirements.txt
  else
    echo "[repro] 未找到 pip；请先创建虚拟环境并 pip install -r requirements.txt" >&2
    exit 1
  fi
fi

exec "$PY" scripts/repro_reset_kill.py --mode native "$@"
