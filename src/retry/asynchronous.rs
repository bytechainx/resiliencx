//! 异步重试执行入口。
// [INPUT]: 依赖 RetryContext、AsyncWait、预算预留、观测契约与退避计算
// [OUTPUT]: 提供 retry_async 系列异步重试入口
// [POS]: 在异步调用中执行安全校验及可取消的退避等待
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::jitter::effective_retry_delay_ms;
use super::{AsyncWait, RetryConfig, RetryContext, RetryValue};
use crate::error::{ResiliencxError, ResiliencxResult};
use crate::Instrumentation;
use std::future::Future;
#[cfg(feature = "tokio")]
use std::time::Duration;

/// 异步重试（unchecked compatibility）：退避时 `await` [`AsyncWait`]，不阻塞 worker 线程。
///
/// 语义与 [`retry_fn_with_wait`](super::retry_fn_with_wait) 一致，但操作 `f` 为返回 `Future` 的闭包。
///
/// 本兼容入口不校验 [`RetrySafety`](super::RetrySafety)，不得直接描述为生产安全路径。已在更高层完成 safety
/// 验证的兼容组合可注入 [`AsyncWait`]；新生产接线使用 [`retry_async_safe`]。在 async 任务内
/// 不得调用 [`retry_fn`](super::retry_fn)，因为其默认 [`ThreadSleepWait`](super::ThreadSleepWait) 会阻塞 runtime 线程。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub async fn retry_async<F, Fut>(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn AsyncWait,
    f: F,
) -> ResiliencxResult<RetryValue>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ResiliencxResult<RetryValue>> + Send,
{
    retry_async_inner(config, instrumentation, op, wait, None, 0, f).await
}

/// 带 [`crate::RetryBudget`] 的异步重试（unchecked compatibility）。
///
/// 每次真正发起重试前消耗一个预算令牌；预算耗尽统一返回
/// [`crate::budget_exhausted_error`]，不会泄漏前一次瞬态错误。
/// 本兼容入口不校验 [`RetrySafety`](super::RetrySafety)；generic Adapter 使用
/// [`crate::call_with_retry_budget_async_safe`]，装箱路径使用 [`retry_async_safe`]。
///
/// # Errors
///
/// 当 `config.max_attempts == 0`、重试预算耗尽、遇到不可重试错误或重试次数耗尽时返回 [`ResiliencxError`]。
pub async fn retry_async_with_budget<F, Fut>(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn AsyncWait,
    budget: &crate::RetryBudget,
    f: F,
) -> ResiliencxResult<RetryValue>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ResiliencxResult<RetryValue>> + Send,
{
    retry_async_inner(config, instrumentation, op, wait, Some(budget), 0, f).await
}

/// 生产安全的异步重试入口。
///
/// 调用方必须显式声明 [`RetrySafety`](super::RetrySafety)；当 `max_attempts > 1` 且操作包含不安全副作用时，
/// 本函数在创建首次操作 future 前返回 [`ResiliencxError::invalid`]。低层 [`retry_async`] 与
/// [`retry_async_with_budget`] 为兼容保留，不执行此策略校验。`jitter_seed` 由调用方
/// 为不同实例或请求注入，使 jitter 序列去相关。
///
/// # Errors
///
/// 当安全策略校验失败、`max_attempts == 0`、重试预算耗尽或操作失败时返回 [`ResiliencxError`]。
pub async fn retry_async_safe<F, Fut>(
    context: RetryContext<'_>,
    wait: &dyn AsyncWait,
    f: F,
) -> ResiliencxResult<RetryValue>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ResiliencxResult<RetryValue>> + Send,
{
    context.safety.validate(context.config)?;
    retry_async_inner(
        context.config,
        context.instrumentation,
        context.op,
        wait,
        context.budget,
        context.jitter_seed,
        f,
    )
    .await
}

/// 在整次生产安全重试外施加 deadline（feature `tokio`）。
///
/// deadline 覆盖所有尝试与退避等待；超时统一映射为 [`ResiliencxError::deadline_exceeded`]。
/// Tokio 通过丢弃 future 实施 cooperative cancellation：尚未完成的 future 会停止被轮询，
/// 但本函数**不保证撤销**已经发生的外部副作用，操作自行派生的后台任务也可能继续运行。
///
/// # Errors
///
/// 当安全策略校验失败、整次重试超出 `deadline`、预算耗尽或操作失败时返回 [`ResiliencxError`]。
#[cfg(feature = "tokio")]
pub async fn retry_async_with_deadline<F, Fut>(
    context: RetryContext<'_>,
    wait: &dyn AsyncWait,
    deadline: Duration,
    f: F,
) -> ResiliencxResult<RetryValue>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ResiliencxResult<RetryValue>> + Send,
{
    context.safety.validate(context.config)?;
    match tokio::time::timeout(
        deadline,
        retry_async_inner(
            context.config,
            context.instrumentation,
            context.op,
            wait,
            context.budget,
            context.jitter_seed,
            f,
        ),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(ResiliencxError::deadline_exceeded(
            "resiliencx 整次重试已超过截止时间",
        )),
    }
}

async fn retry_async_inner<F, Fut>(
    config: &RetryConfig,
    instrumentation: &dyn Instrumentation,
    op: &str,
    wait: &dyn AsyncWait,
    budget: Option<&crate::RetryBudget>,
    jitter_seed: u64,
    mut f: F,
) -> ResiliencxResult<RetryValue>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ResiliencxResult<RetryValue>> + Send,
{
    let mut last_err = None;
    for attempt in 1..=config.max_attempts {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                let retryable = e.is_retryable();
                // 在 e 被移入 last_err 之前提取 retry_after 提示
                let retry_after_hint = e.retry_after();
                last_err = Some(e);
                if retryable && attempt < config.max_attempts {
                    let reservation = match budget {
                        Some(budget) => {
                            Some(budget.reserve().ok_or_else(crate::budget_exhausted_error)?)
                        }
                        None => None,
                    };
                    let effective_delay =
                        effective_retry_delay_ms(config, attempt, jitter_seed, retry_after_hint);
                    wait.wait_ms(effective_delay).await;
                    if let Some(reservation) = reservation {
                        reservation.commit();
                    }
                    instrumentation.record_retry(op, attempt);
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
