//! 同步重试执行入口。
// [INPUT]: 依赖 RetryContext、Wait、重试预算、观测契约与退避计算
// [OUTPUT]: 提供 retry_fn 系列同步重试入口
// [POS]: 在同步调用中执行安全校验、预算扣减与重试等待
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::jitter::effective_retry_delay_ms;
use super::{RetryConfig, RetryContext, RetryValue, ThreadSleepWait, Wait};
use crate::error::{ResiliencxError, ResiliencxResult};
use crate::Instrumentation;

/// 重试执行操作 `f`（默认 [`ThreadSleepWait`]；unchecked compatibility）。
///
/// 见 [`retry_fn_with_wait`]。本兼容入口不校验 [`RetrySafety`](super::RetrySafety)；新生产接线使用
/// [`retry_fn_safe`]。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub fn retry_fn(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    retry_fn_with_wait(config, instrumentation, op, &ThreadSleepWait, f)
}

/// 带可注入 [`Wait`] 的重试（unchecked compatibility）。
///
/// - 最多尝试 `max_attempts` 次（含首次）。
/// - **仅**当错误 [`ResiliencxError::is_retryable`]（`Transient`）且未达上限时退避重试。
/// - 非可重试错误立即返回；耗尽后返回最后一次原始错误。
/// - 每次真正发起 retry 前：`record_retry` 然后 `wait.wait_ms(retry_delay_ms(...))`。
/// - `max_attempts == 0` → [`ResiliencxError::invalid`]。
///
/// 本兼容入口不校验 [`RetrySafety`](super::RetrySafety)；新生产接线使用 [`retry_fn_safe`]。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub fn retry_fn_with_wait(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn Wait,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    retry_fn_with_wait_budget(config, instrumentation, op, wait, None, f)
}

/// 带可选 [`crate::RetryBudget`] 的重试（unchecked compatibility）。
///
/// 在即将发起第 N 次重试（非首次）前 `try_consume`；预算耗尽返回 budget 错误。
/// 本兼容入口不校验 [`RetrySafety`](super::RetrySafety)；generic Adapter 使用
/// [`crate::call_with_retry_budget_safe`]，装箱路径使用 [`retry_fn_safe`]。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、重试预算耗尽、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub fn retry_fn_with_budget(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    budget: &crate::RetryBudget,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    retry_fn_with_wait_budget(
        config,
        instrumentation,
        op,
        &ThreadSleepWait,
        Some(budget),
        f,
    )
}

/// 完整：Wait + 可选预算（unchecked compatibility）。
///
/// 本兼容入口不校验 [`RetrySafety`](super::RetrySafety)；新生产接线使用 [`retry_fn_safe`]。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、重试预算耗尽、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub fn retry_fn_with_wait_budget(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn Wait,
    budget: Option<&crate::RetryBudget>,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    retry_fn_with_wait_budget_inner(config, instrumentation, op, wait, budget, 0, f)
}

fn retry_fn_with_wait_budget_inner(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn Wait,
    budget: Option<&crate::RetryBudget>,
    jitter_seed: u64,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    let mut last_err = None;
    for attempt in 1..=config.max_attempts {
        match f() {
            Ok(v) => return Ok(v),
            Err(e) => {
                let retryable = e.is_retryable();
                // 在 e 被移入 last_err 之前提取 retry_after 提示
                let retry_after_hint = e.retry_after();
                last_err = Some(e);
                if retryable && attempt < config.max_attempts {
                    if let Some(b) = budget {
                        if !b.try_consume() {
                            return Err(crate::budget_exhausted_error());
                        }
                    }
                    instrumentation.record_retry(op, attempt);
                    let effective_delay =
                        effective_retry_delay_ms(config, attempt, jitter_seed, retry_after_hint);
                    wait.wait_ms(effective_delay);
                } else {
                    break;
                }
            }
        }
    }
    match last_err {
        Some(e) => Err(e),
        None => Err(ResiliencxError::invalid("max_attempts 必须大于或等于 1")),
    }
}

/// 生产安全的同步重试入口。
///
/// 调用方必须显式声明 [`RetrySafety`](super::RetrySafety)；当 `max_attempts > 1` 且操作包含不安全副作用时，
/// 本函数在首次调用前返回 [`ResiliencxError::invalid`]。低层 [`retry_fn`]、[`retry_fn_with_wait`]
/// 和 [`retry_fn_with_wait_budget`] 为兼容保留，不执行此策略校验。`jitter_seed` 由调用方
/// 为不同实例或请求注入，使 jitter 序列去相关。
///
/// # Errors
///
/// 当安全策略校验失败、`max_attempts == 0`、重试预算耗尽或操作失败时返回 [`ResiliencxError`]。
pub fn retry_fn_safe(
    context: RetryContext<'_>,
    wait: &dyn Wait,
    f: &mut dyn FnMut() -> ResiliencxResult<RetryValue>,
) -> ResiliencxResult<RetryValue> {
    context.safety.validate(context.config)?;
    retry_fn_with_wait_budget_inner(
        context.config,
        context.instrumentation,
        context.op,
        wait,
        context.budget,
        context.jitter_seed,
        f,
    )
}
