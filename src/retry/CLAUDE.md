module: src/retry/
level: L2
parent: ../CLAUDE.md
members:
  config.rs: 重试配置、副作用安全策略与执行上下文。
  sync.rs: 同步重试，扣减预算后记录观测并等待。
  asynchronous.rs: 异步重试，等待期间预留预算并支持取消。
  jitter.rs: 共享退避、抖动与 retry_after 提示计算。
  wait.rs: 退避策略和同步、异步等待抽象。
  value.rs: 成功值装箱与类型转换。
  tests.rs: 重试门面行为契约的单元测试。
[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
