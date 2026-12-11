module: src/
level: L2
parent: ../CLAUDE.md
members:
  lib.rs: crate 根公开入口与空操作观测实现。
  retry.rs: 重试公开门面，转出 retry/ 的公开 API。
  retry/: 配置、执行、延迟策略、等待与成功值。
  budget.rs: 重试令牌、可取消预算预留与 Adapter 调用。
  circuit.rs: 按拒绝次数与调用结果推进三态熔断。
  rate_limit.rs: 由调用方显式补充令牌的限流。
  bulkhead.rs: 并发准入与 RAII 许可回收。
  error.rs: 统一错误分类与错误类型。
[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
