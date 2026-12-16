//! 自動点呼・遠隔点呼のアルコールの段 (Refs ippoan/rust-alc-api#680)。
//!
//! **測定の保存で進める** ([`lock_for_measurement`]・[`advance`]): キオスクは測定の完了の `PUT /measurements/{id}` に
//! `tenko_session_id` を付ける。同じ transaction で、本人確認済み (`identity_verified`) のセッションを **測定の行の**
//! `result`・`alcohol_level`・`face_photo_url`・`measured_at` から進める (クライアントの本文のアルコールの結果を信じない)。
//! 検知 (`fail` / `over`、または `pass` / `normal` でも値が 0 より上。[`status_for_result`]) なら業務前・業務後とも中止で
//! 閉じて記録を書き、webhook `alcohol_detected` を渡す。進めるのは内側の区切りの中で、
//! 失敗しても測定の保存は残す。
//!
//! アルコールの結果を本文で受ける段の口 (`PUT /tenko/sessions/{id}/alcohol`) は消した (alc-app のキオスクが測定の保存に移った)。

use alc_worker_db::TenantTx;
use chrono::{DateTime, Utc};
use const_format::concatcp;
use serde_json::json;
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use super::events::{cancelled, Mail};
use super::fire::Event;
use super::flow::{fetch, one};
use super::record::{
    employee_name, in_savepoint, record_or_log, status_for_result, Savepoint, TenkoSession,
    RETURNING_SESSION,
};
use crate::models::Measurement;
use crate::LogSink;

/// アルコールの段を進められる status
pub const ALCOHOL_STATUS: &str = "identity_verified";

/// 測定の保存で段を進める区切り (失敗しても測定の保存は残す)
pub const SP_ALCOHOL: Savepoint = Savepoint {
    begin: "SAVEPOINT tenko_alcohol",
    release: "RELEASE SAVEPOINT tenko_alcohol",
    rollback: "ROLLBACK TO SAVEPOINT tenko_alcohol",
};

pub mod sql {
    use super::*;

    /// アルコールの値はセッションに写さない (値の置き場は測定。セッションは measurement_id で指す)。
    /// $1 status / $2 measurement_id / $3 cancel_reason / $4 completed_at / $5 id / $6 tenant_id
    pub const UPDATE_ALCOHOL: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = $1, measurement_id = $2, cancel_reason = $3, \
             completed_at = $4, updated_at = NOW() \
         WHERE id = $5 AND tenant_id = $6",
        RETURNING_SESSION
    );

    /// アルコールの保存がセッションの測定とは別の測定で来たとき (測り直し・古いキオスク)、前の測定の体温・血圧を新しい測定へ
    /// 写す (段で判定に使った値で上書き)。前の測定で体温・血圧の段を通っていなければ何もしない。
    /// $1 新しい測定 / $2 前の測定 / $3 tenant_id
    pub const CARRY_MEDICAL: &str = "UPDATE alc_api.measurements n SET temperature = o.temperature, \
             systolic = o.systolic, diastolic = o.diastolic, pulse = o.pulse, \
             medical_measured_at = o.medical_measured_at, medical_manual_input = o.medical_manual_input, \
             bp_measured_at = o.bp_measured_at, updated_at = NOW() \
         FROM alc_api.measurements o \
         WHERE n.id = $1 AND n.tenant_id = $3 AND o.id = $2 AND o.tenant_id = $3 \
           AND o.medical_measured_at IS NOT NULL";
}

/// アルコールの段の次 (検知なら中止。業務前は指示の確認、業務後は運行報告)。種別が業務前・業務後でなければ `None`
fn next_status(cancelled: bool, tenko_type: &str) -> Option<&'static str> {
    if cancelled {
        return Some("cancelled");
    }
    match tenko_type {
        "pre_operation" => Some("instruction_pending"),
        "post_operation" => Some("report_pending"),
        _ => None,
    }
}

/// 段を進めて、検知なら記録と webhook (`alcohol_detected`・`mail: false` の取消・記録が書けなければ機器故障) を作る。`cancel_reason` は [`advance`] が [`status_for_result`] で 1 回だけ決めたもの
#[allow(clippy::too_many_arguments)]
async fn apply(
    tx: &TenantTx<'_>,
    cur: &TenkoSession,
    next: &str,
    cancel_reason: Option<&str>,
    measurement_id: Uuid,
    result: &str,
    value: Option<f64>,
    at: DateTime<Utc>,
    log: &LogSink,
) -> Result<(TenkoSession, Vec<Event>), Error> {
    let is_fail = next == "cancelled";
    let completed_at = is_fail.then_some(at);
    // 値の置き場はセッションが指す測定 1 つ。付け替える前に、前の測定の体温・血圧を新しい測定へ揃える
    if let Some(prev) = cur.measurement_id.filter(|p| *p != measurement_id) {
        tx.execute_typed(
            sql::CARRY_MEDICAL,
            &[
                (&measurement_id, Type::UUID),
                (&prev, Type::UUID),
                (&cur.tenant_id, Type::UUID),
            ],
        )
        .await?;
    }
    let s = one(
        tx,
        sql::UPDATE_ALCOHOL,
        &[
            (&next, Type::TEXT),
            (&measurement_id, Type::UUID),
            (&cancel_reason, Type::TEXT),
            (&completed_at, Type::TIMESTAMPTZ),
            (&cur.id, Type::UUID),
            (&cur.tenant_id, Type::UUID),
        ],
    )
    .await?;
    if !is_fail {
        return Ok((s, Vec::new()));
    }
    let failure = record_or_log(tx, &s, log).await?;
    let name = employee_name(tx, s.tenant_id, s.employee_id).await?;
    // 中止の取消は同じ出来事 (検知) のメールを alcohol_detected が出すので mail: false
    let cancel = cancelled(&s, name.clone(), at, Mail::Off);
    let payload = json!({
        "event": "alcohol_detected",
        "timestamp": at,
        "tenant_id": s.tenant_id,
        "data": {
            "session_id": s.id,
            "employee_id": s.employee_id,
            "employee_name": name.unwrap_or_default(),
            "alcohol_value": value,
            "alcohol_result": result,
            "responsible_manager_name": s.responsible_manager_name,
            "tenko_type": s.tenko_type,
        }
    });
    let events = std::iter::once(Event::new("alcohol_detected", payload))
        .chain(Some(cancel))
        .chain(failure)
        .collect();
    Ok((s, events))
}

/// 測定の保存に付いた点呼セッションを押さえる (測定の UPDATE の前に呼ぶ)。
///
/// * 無い (別のテナント・dev の軸が違うものを含む)・乗務員が測定と違う → `None` (保存ごと 409 にする)
/// * 本人確認済み、または **この測定で既に進めた** (再送) → `Some`
/// * それ以外の status → `None`
pub async fn lock_for_measurement(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    session_id: Uuid,
    measurement_id: Uuid,
    employee_id: Uuid,
) -> Result<Option<TenkoSession>, Error> {
    let Some(cur) = fetch(tx, tenant_id, session_id).await? else {
        return Ok(None);
    };
    let ready = cur.status == ALCOHOL_STATUS || cur.measurement_id == Some(measurement_id);
    Ok((cur.employee_id == employee_id && ready).then_some(cur))
}

/// 保存した測定の行で段を進める ([`lock_for_measurement`] が押さえたセッション)。進めたセッション (進めなかったら元のまま) と、
/// 検知なら webhook (`alcohol_detected` と `mail: false` の取消) を返す。
///
/// 進めないのは: 測定が未完了・この測定で既に進めた (再送)・結果が点呼にならない (`error` / 無し。本人確認済みのまま残り、
/// 測り直せる)・種別が業務前・業務後でない・区切りの中で失敗した (ログ 1 行。測定の保存は残す)
pub async fn advance(
    tx: &TenantTx<'_>,
    cur: TenkoSession,
    m: &Measurement,
    at: DateTime<Utc>,
    log: &LogSink,
) -> (TenkoSession, Vec<Event>) {
    if m.status != "completed" || cur.status != ALCOHOL_STATUS {
        return (cur, Vec::new());
    }
    let result = m.result.as_deref();
    let (Some(result), Some((closed, cancel_reason))) =
        (result, status_for_result(result, m.alcohol_level))
    else {
        return (cur, Vec::new());
    };
    let Some(next) = next_status(closed == "cancelled", &cur.tenko_type) else {
        return (cur, Vec::new());
    };
    let body = apply(
        tx,
        &cur,
        next,
        cancel_reason,
        m.id,
        result,
        m.alcohol_level,
        at,
        log,
    );
    match in_savepoint(tx, &SP_ALCOHOL, body).await {
        Ok(done) => done,
        Err(stage) => {
            log(&format!("measurements: tenko alcohol failed: {stage}"));
            (cur, Vec::new())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_status_by_type() {
        assert_eq!(next_status(true, "pre_operation"), Some("cancelled"));
        assert_eq!(next_status(true, "normal"), Some("cancelled"));
        assert_eq!(
            next_status(false, "pre_operation"),
            Some("instruction_pending")
        );
        assert_eq!(next_status(false, "post_operation"), Some("report_pending"));
        assert_eq!(next_status(false, "normal"), None);
    }
}
