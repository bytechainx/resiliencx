//! 重试成功值的装箱与类型转换。
// [INPUT]: 依赖 Any、Send 和统一错误类型
// [OUTPUT]: 提供 RetryValue、retry_ok、retry_downcast
// [POS]: 同步与异步重试共用的结果类型边界
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::error::{ResiliencxError, ResiliencxResult};
use std::any::Any;

/// 装箱成功值（无泛型 monomorph，保证行覆盖可测）。
pub type RetryValue = Box<dyn Any + Send>;

/// 将具体成功值装箱为 [`RetryValue`]。
#[must_use]
pub fn retry_ok<T: Any + Send>(value: T) -> RetryValue {
    Box::new(value)
}

/// 将 [`RetryValue`] downcast 为 `T`；类型不匹配时返回 `Invalid`。
///
/// # Errors
///
/// 当 `value` 的实际动态类型不是 `T` 时返回 [`ResiliencxError::invalid`]。
pub fn retry_downcast<T: Any>(value: RetryValue) -> ResiliencxResult<T> {
    match value.downcast::<T>() {
        Ok(b) => Ok(*b),
        Err(_) => Err(ResiliencxError::invalid("重试返回值类型不匹配")),
    }
}
