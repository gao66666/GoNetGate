

选主不写 no-op
会卡住旧 term 日志提交。
例子：term 1 日志 x 已复制到多数，但 leader 崩溃前没更新 commitIndex。term 2 新 leader 有 x，却不能按多数直接提交旧 term 日志。若没有新客户端命令，x 永远不 apply。
no-op 属于当前 term；它提交后，之前 x 一起提交。

AppendEntries 失败后等下一轮心跳才重试
不破坏正确性。恢复慢，网络丢包时 catch-up 时间更长。每 100ms 重试，通常实验能过。
更接近论文：收到冲突回复，更新 nextIndex 后立即重发。
