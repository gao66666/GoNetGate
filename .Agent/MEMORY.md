



AppendEntries 失败后等下一轮心跳才重试
不破坏正确性。恢复慢，网络丢包时 catch-up 时间更长。每 100ms 重试，通常实验能过。
更接近论文：收到冲突回复，更新 nextIndex 后立即重发。
