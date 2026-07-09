FROM golang:latest

# 设置 Go 模块代理
ENV GOPROXY=direct
ENV GONOSUMCHECK=*
ENV GONOSUMDB=*

WORKDIR /lab

# 先复制依赖文件，利用缓存
COPY src/go.mod src/go.sum ./
RUN go mod download

# 复制全部源码
COPY src/ .

# 编译 mrapps 插件
WORKDIR /lab/mrapps
RUN go build -buildmode=plugin -race wc.go && \
    go build -buildmode=plugin -race indexer.go && \
    go build -buildmode=plugin -race mtiming.go && \
    go build -buildmode=plugin -race rtiming.go && \
    go build -buildmode=plugin -race jobcount.go && \
    go build -buildmode=plugin -race early_exit.go && \
    go build -buildmode=plugin -race crash.go && \
    go build -buildmode=plugin -race nocrash.go

# 编译主程序
WORKDIR /lab/main
RUN go build -race mrcoordinator.go && \
    go build -race mrworker.go && \
    go build -race mrsequential.go

CMD ["bash", "test-mr.sh"]
