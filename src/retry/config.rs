//! 重试配置、副作用安全策略与执行上下文。
// [INPUT]: 依赖 Backoff、RetryBudget 和 Instrumentation
// [OUTPUT]: 提供 RetryConfig、RetrySafety、RetryContext
// [POS]: 同步与异步执行共享的策略参数和安全校验
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::Backoff;
use crate::error::{ResiliencxError, ResiliencxResult};
use crate::Instrumentation;

/// 重试配置。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryConfig {
    /// 最大尝试次数（**含**首次调用）。
    pub max_attempts: u32,
    /// 退避基准延迟（毫秒）。`0` 表示不 wait。
    pub base_delay_ms: u64,
    /// 退避策略。
    pub backoff: Backoff,
    /// 全抖动幅度（basis points，0..=10000）。
    ///
    /// `0`：无抖动。`>0`：在计算出的延迟上施加**确定性**伪抖动
    /// （由 `attempt` 驱动，非加密 RNG），便于单测。
    pub jitter_bps: u32,
}

/// 调用方对操作副作用语义的显式声明。
///
/// 生产安全入口在 `max_attempts > 1` 时只允许只读或幂等操作。该声明由调用方负责，
/// resiliencx 无法从闭包内容自动证明幂等性。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RetrySafety {
    /// 操作只读取状态，不产生外部副作用。
    ReadOnly,
    /// 操作可能产生副作用，但调用方保证重复执行具有幂等语义。
    Idempotent,
    /// 操作包含无法安全重复的不幂等副作用。
    UnsafeSideEffect,
}

impl RetrySafety {
    /// 校验该安全声明能否用于给定重试配置。
    ///
    /// # Errors
    ///
    /// 当 `config.max_attempts > 1` 且当前声明为 [`RetrySafety::UnsafeSideEffect`] 时返回 [`ResiliencxError::invalid`]。
    pub fn validate(self, config: &RetryConfig) -> ResiliencxResult<()> {
        if config.max_attempts > 1 && self == Self::UnsafeSideEffect {
            return Err(ResiliencxError::invalid("不安全副作用禁止配置多次尝试"));
        }
        Ok(())
    }
}

/// 生产安全重试入口的共同执行上下文。
///
/// 通过 builder 方法注入可选 budget 与 caller seed，避免多个入口重复携带同一参数组。
#[derive(Clone, Copy)]
pub struct RetryContext<'a> {
    pub(super) config: &'a RetryConfig,
    pub(super) safety: RetrySafety,
    pub(super) instrumentation: &'a dyn Instrumentation,
    pub(super) op: &'a str,
    pub(super) budget: Option<&'a crate::RetryBudget>,
    pub(super) jitter_seed: u64,
}

impl<'a> RetryContext<'a> {
    /// 构造不带 budget、seed 为 0 的执行上下文。
    #[must_use]
    pub fn new(
        config: &'a RetryConfig,
        safety: RetrySafety,
        instrumentation: &'a dyn Instrumentation,
        op: &'a str,
    ) -> Self {
        Self {
            config,
            safety,
            instrumentation,
            op,
            budget: None,
            jitter_seed: 0,
        }
    }

    /// 注入可选重试预算。
    #[must_use]
    pub const fn with_budget(mut self, budget: &'a crate::RetryBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// 注入用于实际退避计算的 caller seed。
    #[must_use]
    pub const fn with_jitter_seed(mut self, jitter_seed: u64) -> Self {
        self.jitter_seed = jitter_seed;
        self
    }
}

impl std::fmt::Debug for RetryContext<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RetryContext")
            .field("config", self.config)
            .field("safety", &self.safety)
            .field("op", &self.op)
            .field("has_budget", &self.budget.is_some())
            .field("jitter_seed", &self.jitter_seed)
            .finish_non_exhaustive()
    }
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 0,
            backoff: Backoff::Constant,
            jitter_bps: 0,
        }
    }
}

impl RetryConfig {
    /// 仅设置 attempts + 固定 base delay（兼容旧构造习惯）。
    #[must_use]
    pub const fn fixed(max_attempts: u32, base_delay_ms: u64) -> Self {
        Self {
            max_attempts,
            base_delay_ms,
            backoff: Backoff::Constant,
            jitter_bps: 0,
        }
    }
}
