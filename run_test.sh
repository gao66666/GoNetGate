#!/bin/bash
# 在 Docker 中运行官方测试（源码挂在卷上，改代码无需重建镜像）
# 用法: ./run_test.sh [wc|indexer|parallel|...]  默认跑全部

cd "$(dirname "$0")"

# 用 mit6824lab 镜像（已有依赖缓存）+ 源码挂载
ARGS=""
if [ -n "$1" ]; then
  ARGS="-e TEST_FILTER=$1"
fi

docker run --rm -v "$(pwd)/src:/lab" $ARGS \
  -w /lab/main mit6824lab \
  bash -c '
    # 重编译（利用镜像缓存的依赖）
    cd /lab/mrapps
    go build -buildmode=plugin -race wc.go
    go build -buildmode=plugin -race indexer.go
    go build -buildmode=plugin -race mtiming.go
    go build -buildmode=plugin -race rtiming.go
    go build -buildmode=plugin -race jobcount.go
    go build -buildmode=plugin -race early_exit.go
    go build -buildmode=plugin -race crash.go
    go build -buildmode=plugin -race nocrash.go

    cd /lab/main
    go build -race mrcoordinator.go
    go build -race mrworker.go
    go build -race mrsequential.go

    # 跑测试
    if [ -z "$TEST_FILTER" ]; then
      bash test-mr.sh
    else
      bash test-mr.sh 2>&1 | grep -A 50 "Starting $TEST_FILTER" || echo "Test not found: $TEST_FILTER"
    fi
  '
