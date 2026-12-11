//! 重试模块的公开门面。
// [INPUT]: 依赖配置、同步与异步执行、延迟策略、等待抽象和结果类型
// [OUTPUT]: 转出重试入口及其公开类型与辅助函数
// [POS]: 统一 resiliencx::retry 和 crate 根的重试 API
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

mod asynchronous;
mod config;
mod jitter;
mod sync;
mod value;
mod wait;

#[cfg(feature = "tokio")]
pub use self::asynchronous::retry_async_with_deadline;
pub use self::asynchronous::{retry_async, retry_async_safe, retry_async_with_budget};
pub use self::config::{RetryConfig, RetryContext, RetrySafety};
pub use self::jitter::{
    apply_deterministic_jitter, apply_seeded_jitter, retry_delay_ms, retry_delay_ms_with_seed,
};
pub use self::sync::{
    retry_fn, retry_fn_safe, retry_fn_with_budget, retry_fn_with_wait, retry_fn_with_wait_budget,
};
pub use self::value::{retry_downcast, retry_ok, RetryValue};
#[cfg(feature = "tokio")]
pub use self::wait::TokioSleepWait;
pub use self::wait::{AsyncWait, Backoff, NoWait, RecordingWait, ThreadSleepWait, Wait};

#[cfg(test)]
mod tests;
