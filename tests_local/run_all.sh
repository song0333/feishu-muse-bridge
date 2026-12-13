#!/usr/bin/env bash
# 一键复跑全部离线测试 + 覆盖率（全仓口径 + 分支覆盖）。
# 首次使用先建测试 venv：
#   python3 -m venv --system-site-packages .venv-test
#   .venv-test/bin/pip install coverage
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="tests_local:."
.venv-test/bin/coverage erase
.venv-test/bin/coverage run --branch --source=feishu_bridge \
  -m unittest discover -s tests_local -p 'test_*.py' -v
echo "===== 全仓覆盖率（feishu_bridge/ 全部生产模块，含分支） ====="
.venv-test/bin/coverage report -m
.venv-test/bin/coverage json -o tests_local/coverage.json
echo "coverage.json 已写 tests_local/coverage.json"
