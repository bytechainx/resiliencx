project: resiliencx - 无墙钟依赖的弹性原语与可注入观测
stack: Rust 2021（MSRV 1.77） + instrumentationx + async-trait + 可选 Tokio time
directory:
  src/: 弹性原语与统一错误（重试子模块见 src/retry/）
  tests/: 公开 API、行为契约与端到端测试
  examples/: 同步、异步与复合弹性调用示例
  benches/: 热路径基准测试
  docs/: API 与领域标准
  scripts/: 验收证据生成
config:
  Cargo.toml: 依赖、特性与 lint
  .gitlab-ci.yml: CI 门禁
