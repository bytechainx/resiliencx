//! 重试门面的单元测试。
// [INPUT]: 依赖重试门面的公开项、错误与观测契约
// [OUTPUT]: 验证退避、安全策略、预算、重试提示与截止时间
// [POS]: 重试模块的行为契约测试
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#[cfg(feature = "tokio")]
use super::retry_async_with_deadline;
use super::{
    apply_deterministic_jitter, apply_seeded_jitter, retry_async, retry_async_safe,
    retry_async_with_budget, retry_delay_ms, retry_delay_ms_with_seed, retry_downcast,
    retry_fn_safe, retry_fn_with_budget, retry_fn_with_wait, retry_fn_with_wait_budget, retry_ok,
    Backoff, NoWait, RecordingWait, RetryConfig, RetryContext, RetrySafety, RetryValue,
    ThreadSleepWait, Wait,
};
use crate::error::{ResiliencxError, ResiliencxResult};
use std::time::Duration;

async fn async_retry_success() -> ResiliencxResult<RetryValue> {
    Ok(retry_ok(()))
}

#[test]
fn delay_zero_base_or_attempt() {
    let cfg = RetryConfig::fixed(3, 0);
    assert_eq!(retry_delay_ms(&cfg, 1), 0);
    let cfg = RetryConfig::fixed(3, 10);
    assert_eq!(retry_delay_ms(&cfg, 0), 0);
}

#[test]
fn constant_backoff() {
    let cfg = RetryConfig {
        max_attempts: 5,
        base_delay_ms: 10,
        backoff: Backoff::Constant,
        jitter_bps: 0,
    };
    assert_eq!(retry_delay_ms(&cfg, 1), 10);
    assert_eq!(retry_delay_ms(&cfg, 3), 10);
}

#[test]
fn exponential_backoff_caps() {
    let cfg = RetryConfig {
        max_attempts: 10,
        base_delay_ms: 10,
        backoff: Backoff::Exponential {
            factor: 2,
            max_delay_ms: 40,
        },
        jitter_bps: 0,
    };
    assert_eq!(retry_delay_ms(&cfg, 1), 10);
    assert_eq!(retry_delay_ms(&cfg, 2), 20);
    assert_eq!(retry_delay_ms(&cfg, 3), 40);
    assert_eq!(retry_delay_ms(&cfg, 4), 40);
}

#[test]
fn exponential_factor_one_equals_constant_until_cap() {
    let cfg = RetryConfig {
        max_attempts: 5,
        base_delay_ms: 7,
        backoff: Backoff::Exponential {
            factor: 0,
            max_delay_ms: 100,
        }, // 0 → max(1)
        jitter_bps: 0,
    };
    assert_eq!(retry_delay_ms(&cfg, 1), 7);
    assert_eq!(retry_delay_ms(&cfg, 3), 7);
}

#[test]
fn jitter_zero_unchanged() {
    assert_eq!(apply_deterministic_jitter(100, 0, 1), 100);
    assert_eq!(apply_deterministic_jitter(0, 5000, 1), 0);
}

#[test]
fn jitter_reduces_or_keeps() {
    let j = apply_deterministic_jitter(1000, 5000, 1);
    assert!(j <= 1000);
    // 同一 attempt 确定性
    assert_eq!(j, apply_deterministic_jitter(1000, 5000, 1));
    assert_ne!(j, apply_deterministic_jitter(1000, 5000, 2));
}

#[test]
fn recording_wait_captures_exponential_delays() {
    let cfg = RetryConfig {
        max_attempts: 4,
        base_delay_ms: 5,
        backoff: Backoff::Exponential {
            factor: 2,
            max_delay_ms: 100,
        },
        jitter_bps: 0,
    };
    let wait = RecordingWait::new();
    let hits = std::sync::Mutex::new(0u32);
    let mut op = || {
        let mut g = hits.lock().expect("h");
        *g += 1;
        if *g < 4 {
            Err(ResiliencxError::transient("t"))
        } else {
            Ok(retry_ok(()))
        }
    };
    let instr = crate::NoopInstrumentation;
    retry_fn_with_wait(&cfg, &instr, "op", &wait, &mut op).expect("ok");
    assert_eq!(wait.delays(), vec![5, 10, 20]);
}

#[test]
fn no_wait_and_thread_sleep_zero() {
    Wait::wait_ms(&NoWait, 0);
    Wait::wait_ms(&NoWait, 1);
    Wait::wait_ms(&ThreadSleepWait, 0);
    let _ = format!("{ThreadSleepWait:?}");
    let _ = format!("{NoWait:?}");
    let _ = format!("{:?}", Backoff::default());
    let _ = RetryConfig::fixed(2, 0);
}

#[test]
fn config_default_has_constant_backoff() {
    let d = RetryConfig::default();
    assert_eq!(d.backoff, Backoff::Constant);
    assert_eq!(d.jitter_bps, 0);
}

#[test]
fn budget_stops_further_retries() {
    let cfg = RetryConfig::fixed(10, 0);
    let budget = crate::RetryBudget::new(1); // only one retry token
    let hits = std::sync::Mutex::new(0u32);
    let mut op = || {
        let mut g = hits.lock().unwrap();
        *g += 1;
        Err(ResiliencxError::transient("t"))
    };
    let instr = crate::NoopInstrumentation;
    let err =
        retry_fn_with_wait_budget(&cfg, &instr, "op", &NoWait, Some(&budget), &mut op).unwrap_err();
    // 第 1 次失败 → consume → 第 2 次失败 → consume 失败 → Unavailable
    assert_eq!(err.kind(), crate::error::ErrorKind::Unavailable);
    assert_eq!(*hits.lock().unwrap(), 2);
    assert!(budget.is_exhausted());
    budget.reset();
    assert_eq!(budget.remaining(), 1);
}

#[test]
fn retry_fn_with_budget_wrapper() {
    let cfg = RetryConfig::fixed(3, 0);
    let budget = crate::RetryBudget::new(5);
    let hits = std::sync::Mutex::new(0u32);
    let mut op = || {
        let mut g = hits.lock().unwrap();
        *g += 1;
        if *g < 2 {
            Err(ResiliencxError::transient("t"))
        } else {
            Ok(retry_ok(7))
        }
    };
    let v = retry_fn_with_budget(&cfg, &crate::NoopInstrumentation, "wrap", &budget, &mut op)
        .expect("ok");
    assert_eq!(retry_downcast::<i32>(v).unwrap(), 7);
    assert_eq!(*hits.lock().unwrap(), 2);
}

#[test]
fn retry_safety_validate_contract() {
    assert!(RetrySafety::ReadOnly
        .validate(&RetryConfig::fixed(2, 0))
        .is_ok());
    assert!(RetrySafety::Idempotent
        .validate(&RetryConfig::fixed(2, 0))
        .is_ok());
    let err = RetrySafety::UnsafeSideEffect
        .validate(&RetryConfig::fixed(2, 0))
        .expect_err("多次不安全副作用应拒绝");
    assert_eq!(err.kind(), crate::error::ErrorKind::Invalid);
}

#[test]
fn seeded_jitter_public_helpers_are_deterministic_and_decorrelated() {
    let config = RetryConfig {
        max_attempts: 2,
        base_delay_ms: 1_000,
        backoff: Backoff::Constant,
        jitter_bps: 5_000,
    };
    assert_eq!(
        retry_delay_ms_with_seed(&config, 1, 7),
        apply_seeded_jitter(1_000, 5_000, 1, 7)
    );
    assert_ne!(
        retry_delay_ms_with_seed(&config, 1, 7),
        retry_delay_ms_with_seed(&config, 1, 8)
    );
}

#[test]
fn retry_fn_safe_uses_caller_jitter_seed() {
    let config = RetryConfig {
        max_attempts: 2,
        base_delay_ms: 1_000,
        backoff: Backoff::Constant,
        jitter_bps: 5_000,
    };
    let wait = RecordingWait::new();
    let mut calls = 0u32;
    let mut operation = || {
        calls += 1;
        if calls == 1 {
            Err(ResiliencxError::transient("重试"))
        } else {
            Ok(retry_ok(()))
        }
    };
    retry_fn_safe(
        RetryContext::new(
            &config,
            RetrySafety::ReadOnly,
            &crate::NoopInstrumentation,
            "seeded",
        )
        .with_jitter_seed(7),
        &wait,
        &mut operation,
    )
    .expect("安全重试");
    assert_eq!(wait.delays(), vec![retry_delay_ms_with_seed(&config, 1, 7)]);
}

#[tokio::test]
async fn retry_async_with_budget_public_contract() {
    let budget = crate::RetryBudget::new(0);
    let err = retry_async_with_budget(
        &RetryConfig::fixed(2, 0),
        &crate::NoopInstrumentation,
        "budget",
        &NoWait,
        &budget,
        || async { Err(ResiliencxError::transient("重试")) },
    )
    .await
    .expect_err("预算耗尽");
    assert_eq!(err.to_string(), crate::budget_exhausted_error().to_string());
}

#[tokio::test]
async fn retry_async_safe_public_contract() {
    let err = retry_async_safe(
        RetryContext::new(
            &RetryConfig::fixed(2, 0),
            RetrySafety::UnsafeSideEffect,
            &crate::NoopInstrumentation,
            "unsafe",
        ),
        &NoWait,
        async_retry_success,
    )
    .await
    .expect_err("多次不安全副作用应拒绝");
    assert_eq!(err.kind(), crate::error::ErrorKind::Invalid);

    let value = retry_async_safe(
        RetryContext::new(
            &RetryConfig::fixed(2, 0),
            RetrySafety::ReadOnly,
            &crate::NoopInstrumentation,
            "safe",
        ),
        &NoWait,
        async_retry_success,
    )
    .await
    .expect("只读异步操作应进入实际执行路径");
    retry_downcast::<()>(value).expect("成功值类型");
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn retry_async_with_deadline_public_contract() {
    let err = retry_async_with_deadline(
        RetryContext::new(
            &RetryConfig::fixed(2, 0),
            RetrySafety::ReadOnly,
            &crate::NoopInstrumentation,
            "deadline",
        ),
        &NoWait,
        Duration::from_millis(1),
        std::future::pending,
    )
    .await
    .expect_err("deadline");
    assert_eq!(err.kind(), crate::error::ErrorKind::DeadlineExceeded);
}

#[test]
fn retry_context_builders_preserve_common_policy() {
    let config = RetryConfig::fixed(2, 0);
    let budget = crate::RetryBudget::new(1);
    let context = RetryContext::new(
        &config,
        RetrySafety::ReadOnly,
        &crate::NoopInstrumentation,
        "context",
    )
    .with_budget(&budget)
    .with_jitter_seed(9);

    let debug = format!("{context:?}");
    assert!(debug.contains("context"));
    assert!(debug.contains("has_budget: true"));
    assert!(debug.contains("jitter_seed: 9"));
}

// ── 回归：retry_after 提示被读取并用于覆盖退避延迟 ─────────────────

#[test]
fn retry_after_hint_overrides_delay_with_constant_backoff() {
    // 携带 retry_after 的错误应该用提示值覆盖计算出的 delay。
    let config = RetryConfig {
        max_attempts: 3,
        base_delay_ms: 100,
        backoff: Backoff::Constant,
        jitter_bps: 0,
    };
    let wait = RecordingWait::new();
    let mut calls = 0u32;
    let hint_delay = Duration::from_millis(37);
    let mut op = || {
        calls += 1;
        if calls < 3 {
            Err(ResiliencxError::transient_after("限流", hint_delay))
        } else {
            Ok(retry_ok(()))
        }
    };
    retry_fn_with_wait(&config, &crate::NoopInstrumentation, "op", &wait, &mut op).expect("应成功");
    // 两次重试都应使用 retry_after 提示值 37ms，而非 base_delay 100ms
    let delays = wait.delays();
    assert_eq!(delays.len(), 2);
    assert_eq!(delays[0], 37);
    assert_eq!(delays[1], 37);
}

#[test]
fn retry_after_hint_capped_by_exponential_max_delay() {
    // Exponential 退避下 retry_after 提示值受 max_delay_ms 上限约束。
    let config = RetryConfig {
        max_attempts: 3,
        base_delay_ms: 10,
        backoff: Backoff::Exponential {
            factor: 2,
            max_delay_ms: 30,
        },
        jitter_bps: 0,
    };
    let wait = RecordingWait::new();
    let mut calls = 0u32;
    // 提示值 500ms 远超 max_delay_ms=30，应被截断
    let hint_delay = Duration::from_millis(500);
    let mut op = || {
        calls += 1;
        if calls < 3 {
            Err(ResiliencxError::transient_after("限流", hint_delay))
        } else {
            Ok(retry_ok(()))
        }
    };
    retry_fn_with_wait(&config, &crate::NoopInstrumentation, "op", &wait, &mut op).expect("应成功");
    let delays = wait.delays();
    assert_eq!(delays.len(), 2);
    // 两次重试都应用 capped 值 30ms
    assert!(delays[0] <= 30, "应被 max_delay_ms=30 截断: {}", delays[0]);
    assert!(delays[1] <= 30, "应被 max_delay_ms=30 截断: {}", delays[1]);
}

#[test]
fn retry_without_retry_after_uses_normal_delay() {
    // 未携带 retry_after 的 transient 错误仍使用正常退避计算。
    let config = RetryConfig {
        max_attempts: 3,
        base_delay_ms: 5,
        backoff: Backoff::Constant,
        jitter_bps: 0,
    };
    let wait = RecordingWait::new();
    let mut calls = 0u32;
    let mut op = || {
        calls += 1;
        if calls < 3 {
            Err(ResiliencxError::transient("无提示"))
        } else {
            Ok(retry_ok(()))
        }
    };
    retry_fn_with_wait(&config, &crate::NoopInstrumentation, "op", &wait, &mut op).expect("应成功");
    let delays = wait.delays();
    assert_eq!(delays.len(), 2);
    assert_eq!(delays[0], 5);
    assert_eq!(delays[1], 5);
}

#[tokio::test]
async fn retry_async_retry_after_hint_overrides_delay() {
    // 异步路径同样应读取 retry_after 提示。
    let config = RetryConfig {
        max_attempts: 3,
        base_delay_ms: 100,
        backoff: Backoff::Constant,
        jitter_bps: 0,
    };
    let wait = RecordingWait::new();
    let mut calls = 0u32;
    let hint_delay = Duration::from_millis(42);
    let result = retry_async(&config, &crate::NoopInstrumentation, "op", &wait, || {
        calls += 1;
        async move {
            if calls < 3 {
                Err(ResiliencxError::transient_after("限流", hint_delay))
            } else {
                Ok(retry_ok(()))
            }
        }
    })
    .await
    .expect("应成功");
    retry_downcast::<()>(result).expect("类型");
    let delays = wait.delays();
    assert_eq!(delays.len(), 2);
    assert_eq!(delays[0], 42);
    assert_eq!(delays[1], 42);
}
