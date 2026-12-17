//! 点呼の出来事の 4 種のイベント (完了・取消・安全判定の不合格・機器故障) の本文を組む 1 か所 (Refs ippoan/alc-app#1088)。
//! 渡し方は既存の [`super::fire`] (`PendingFire` → alc-tenko-worker の `/internal/webhooks/fire`) のまま。
//!
//! 本文は既存の `tenko_interrupted` と同じ形 (`event`・`timestamp`・`tenant_id`・`data`)。`data` の共通の鍵は
//! `session_id`・`employee_id`・`employee_name`・`tenko_type`・`responsible_manager_name` で、種類ごとに次を足す:
//!
//! - [`TENKO_COMPLETED`] は `tenko_method`・`completed_at`
//! - [`TENKO_CANCELLED`] は `cancel_reason`
//! - [`SAFETY_JUDGMENT_FAIL`] は `failed_items`
//! - [`EQUIPMENT_FAILURE`] は `failure_id`・`failure_type`・`description`・`device_name`・`detected_at`
//!   (点呼に結び付かない故障は `session_id` などが null)
//!
//! **同じ出来事でメールは 1 通**: 1 つの出来事から複数のイベントが出るとき、メールを出さない方の本文の直下に
//! `"mail": false` を入れる ([`Mail::Off`])。alc-tenko-worker はそのイベントのメールだけ送らない (Webhook は送る)。
//! メールを出す方には `mail` の鍵を置かない。
//!
//! - アルコール検知で中止: `alcohol_detected` (メール) + 取消 (`mail: false`)
//! - 日常点検 NG で中止: `inspection_ng` (メール) + 取消 (`mail: false`)
//! - 安全判定の不合格で中断 (企業設定 ① 中断・③ 中止): 不合格 (メール) + `tenko_interrupted` (`mail: false`)
//! - 安全判定の不合格で遠隔点呼へ直行 (企業設定 ② 自動で遠隔): `tenko_escalated` (メール) + 不合格 (`mail: false`)

use alc_worker_db::TenantTx;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use tokio_postgres::Error;
use uuid::Uuid;

use super::fire::Event;
use super::record::{employee_name, TenkoSession};

/// 点呼が完了した (自動・遠隔・IT・通常の全区分)
pub const TENKO_COMPLETED: &str = "tenko_completed";
/// 点呼が取り消された (乗務員・運行管理者の取消、アルコール検知・日常点検 NG による中止)
pub const TENKO_CANCELLED: &str = "tenko_cancelled";
/// 安全運転判定が不合格になった (体温・血圧・自己申告)
pub const SAFETY_JUDGMENT_FAIL: &str = "safety_judgment_fail";
/// 機器故障を記録した
pub const EQUIPMENT_FAILURE: &str = "equipment_failure";
/// 中断 (既存の種類。安全判定の不合格と一緒に出すときは [`Mail::Off`])
pub const TENKO_INTERRUPTED: &str = "tenko_interrupted";

/// その出来事のメールを、このイベントで出すか
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mail {
    /// 出す (本文に `mail` の鍵を置かない)
    On,
    /// 出さない (同じ出来事のメールは別のイベントが出す。本文の直下に `"mail": false`)
    Off,
}

/// 本文 (`event`・`timestamp`・`tenant_id`・`data`、[`Mail::Off`] なら `mail: false`)
pub fn envelope(
    kind: &'static str,
    tenant_id: Uuid,
    at: DateTime<Utc>,
    data: Value,
    mail: Mail,
) -> Event {
    let mut payload = json!({
        "event": kind,
        "timestamp": at,
        "tenant_id": tenant_id,
        "data": data,
    });
    if mail == Mail::Off {
        payload["mail"] = json!(false);
    }
    Event::new(kind, payload)
}

/// 点呼に結び付く `data` の共通の鍵 (後ろに種類ごとの鍵を足す)
fn session_data(s: &TenkoSession, employee_name: Option<String>) -> Map<String, Value> {
    let mut d = Map::new();
    d.insert("session_id".into(), json!(s.id));
    d.insert("employee_id".into(), json!(s.employee_id));
    d.insert(
        "employee_name".into(),
        json!(employee_name.unwrap_or_default()),
    );
    d.insert("tenko_type".into(), json!(s.tenko_type));
    d.insert(
        "responsible_manager_name".into(),
        json!(s.responsible_manager_name),
    );
    d
}

fn with(mut d: Map<String, Value>, extra: Vec<(&str, Value)>) -> Value {
    for (k, v) in extra {
        d.insert(k.to_owned(), v);
    }
    Value::Object(d)
}

/// 完了 ([`TENKO_COMPLETED`])。`s` は閉じた後のセッション
pub fn completed(s: &TenkoSession, employee_name: Option<String>, at: DateTime<Utc>) -> Event {
    let data = with(
        session_data(s, employee_name),
        vec![
            ("tenko_method", json!(s.tenko_method)),
            ("completed_at", json!(s.completed_at)),
        ],
    );
    envelope(TENKO_COMPLETED, s.tenant_id, at, data, Mail::On)
}

/// 取消 ([`TENKO_CANCELLED`])。`s` は閉じた後のセッション
pub fn cancelled(
    s: &TenkoSession,
    employee_name: Option<String>,
    at: DateTime<Utc>,
    mail: Mail,
) -> Event {
    let data = with(
        session_data(s, employee_name),
        vec![("cancel_reason", json!(s.cancel_reason))],
    );
    envelope(TENKO_CANCELLED, s.tenant_id, at, data, mail)
}

/// 安全判定の不合格 ([`SAFETY_JUDGMENT_FAIL`])。`failed_items` は安全判定の `failed_items` と同じ値
pub fn safety_judgment_fail(
    s: &TenkoSession,
    employee_name: Option<String>,
    failed_items: &[String],
    at: DateTime<Utc>,
    mail: Mail,
) -> Event {
    let data = with(
        session_data(s, employee_name),
        vec![("failed_items", json!(failed_items))],
    );
    envelope(SAFETY_JUDGMENT_FAIL, s.tenant_id, at, data, mail)
}

/// 記録した機器故障の 1 行
#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub id: Uuid,
    pub failure_type: String,
    pub description: String,
    /// 故障の端末 (列 `affected_device`。無ければ null)
    pub device_name: Option<String>,
    pub detected_at: DateTime<Utc>,
}

/// 機器故障 ([`EQUIPMENT_FAILURE`])。点呼に結び付かない故障は `session` を `None` (共通の鍵を null にする)
pub fn equipment_failure(
    tenant_id: Uuid,
    session: Option<(&TenkoSession, Option<String>)>,
    f: &Failure,
    at: DateTime<Utc>,
) -> Event {
    let common = match session {
        Some((s, name)) => session_data(s, name),
        None => [
            "session_id",
            "employee_id",
            "employee_name",
            "tenko_type",
            "responsible_manager_name",
        ]
        .into_iter()
        .map(|k| (k.to_owned(), Value::Null))
        .collect(),
    };
    let data = with(
        common,
        vec![
            ("failure_id", json!(f.id)),
            ("failure_type", json!(f.failure_type)),
            ("description", json!(f.description)),
            ("device_name", json!(f.device_name)),
            ("detected_at", json!(f.detected_at)),
        ],
    );
    envelope(EQUIPMENT_FAILURE, tenant_id, at, data, Mail::On)
}

/// 閉じた点呼のイベント (完了なら [`completed`]、取消なら [`cancelled`]。ほかの status なら無し)。
/// 段を閉じた各口はこれを呼ぶだけにする (乗務員の名前を引く)。`mail` は取消にだけ効く
pub async fn on_close(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    at: DateTime<Utc>,
    mail: Mail,
) -> Result<Option<Event>, Error> {
    let kind = close_kind(&s.status);
    if kind.is_none() {
        return Ok(None);
    }
    let name = employee_name(tx, s.tenant_id, s.employee_id).await?;
    Ok(close_event(s, name, at, mail))
}

/// status から閉じたイベントの種類 (完了・取消のほかは無し)
pub fn close_kind(status: &str) -> Option<&'static str> {
    match status {
        "completed" => Some(TENKO_COMPLETED),
        "cancelled" => Some(TENKO_CANCELLED),
        _ => None,
    }
}

/// [`on_close`] の名前を引いた後 (DB を使わない)
pub fn close_event(
    s: &TenkoSession,
    employee_name: Option<String>,
    at: DateTime<Utc>,
    mail: Mail,
) -> Option<Event> {
    match close_kind(&s.status)? {
        TENKO_COMPLETED => Some(completed(s, employee_name, at)),
        _ => Some(cancelled(s, employee_name, at, mail)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenko::record::tests::sample_session;

    fn at() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-16T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    const COMMON: [&str; 5] = [
        "session_id",
        "employee_id",
        "employee_name",
        "tenko_type",
        "responsible_manager_name",
    ];

    fn keys(e: &Event) -> Vec<String> {
        let mut k: Vec<String> = e.payload["data"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        k.sort();
        k
    }

    fn expect(extra: &[&str]) -> Vec<String> {
        let mut k: Vec<String> = COMMON.iter().chain(extra).map(|s| s.to_string()).collect();
        k.sort();
        k
    }

    #[test]
    fn completed_payload_keys() {
        let mut s = sample_session();
        s.status = "completed".into();
        s.completed_at = Some(at());
        let e = completed(&s, Some("乗務員".into()), at());
        assert_eq!(e.event_type, TENKO_COMPLETED);
        assert_eq!(e.payload["event"], TENKO_COMPLETED);
        assert_eq!(e.payload["timestamp"], json!(at()));
        assert_eq!(e.payload["tenant_id"], json!(s.tenant_id));
        assert_eq!(e.payload.get("mail"), None);
        assert_eq!(keys(&e), expect(&["tenko_method", "completed_at"]));
        assert_eq!(e.payload["data"]["session_id"], json!(s.id));
        assert_eq!(e.payload["data"]["employee_name"], "乗務員");
        assert_eq!(e.payload["data"]["tenko_method"], json!(s.tenko_method));
        assert_eq!(e.payload["data"]["completed_at"], json!(at()));
    }

    #[test]
    fn cancelled_payload_keys_and_mail() {
        let mut s = sample_session();
        s.status = "cancelled".into();
        s.cancel_reason = Some("アルコール検知".into());
        let on = cancelled(&s, None, at(), Mail::On);
        assert_eq!(on.event_type, TENKO_CANCELLED);
        assert_eq!(on.payload.get("mail"), None);
        assert_eq!(keys(&on), expect(&["cancel_reason"]));
        assert_eq!(on.payload["data"]["cancel_reason"], "アルコール検知");
        assert_eq!(on.payload["data"]["employee_name"], "");
        let off = cancelled(&s, None, at(), Mail::Off);
        assert_eq!(off.payload["mail"], json!(false));
        assert_eq!(off.payload["data"], on.payload["data"]);
    }

    #[test]
    fn safety_judgment_fail_payload_keys() {
        let s = sample_session();
        let items = vec!["temperature".to_owned(), "illness".to_owned()];
        let e = safety_judgment_fail(&s, None, &items, at(), Mail::On);
        assert_eq!(e.event_type, SAFETY_JUDGMENT_FAIL);
        assert_eq!(e.payload.get("mail"), None);
        assert_eq!(keys(&e), expect(&["failed_items"]));
        assert_eq!(e.payload["data"]["failed_items"], json!(items));
        let off = safety_judgment_fail(&s, None, &items, at(), Mail::Off);
        assert_eq!(off.payload["mail"], json!(false));
    }

    #[test]
    fn equipment_failure_payload_keys() {
        let s = sample_session();
        let f = Failure {
            id: Uuid::nil(),
            failure_type: "measurement_recording_failed".into(),
            description: "点呼の記録を保存できませんでした".into(),
            device_name: None,
            detected_at: at(),
        };
        let extra = [
            "failure_id",
            "failure_type",
            "description",
            "device_name",
            "detected_at",
        ];
        let e = equipment_failure(s.tenant_id, Some((&s, None)), &f, at());
        assert_eq!(e.event_type, EQUIPMENT_FAILURE);
        assert_eq!(e.payload.get("mail"), None);
        assert_eq!(keys(&e), expect(&extra));
        assert_eq!(e.payload["data"]["session_id"], json!(s.id));
        assert_eq!(
            e.payload["data"]["failure_type"],
            "measurement_recording_failed"
        );
        assert_eq!(e.payload["data"]["device_name"], Value::Null);
        // 点呼に結び付かない故障は共通の鍵が null
        let free = equipment_failure(s.tenant_id, None, &f, at());
        assert_eq!(keys(&free), expect(&extra));
        for k in COMMON {
            assert_eq!(free.payload["data"][k], Value::Null, "{k}");
        }
    }

    #[test]
    fn close_event_by_status() {
        let mut s = sample_session();
        for st in ["identity_verified", "interrupted", "judgment_pending"] {
            s.status = st.into();
            assert_eq!(close_event(&s, None, at(), Mail::On), None, "{st}");
        }
        s.status = "completed".into();
        let e = close_event(&s, None, at(), Mail::Off).unwrap();
        // 完了は 1 種だけなので mail は付けない
        assert_eq!(e.event_type, TENKO_COMPLETED);
        assert_eq!(e.payload.get("mail"), None);
        s.status = "cancelled".into();
        let e = close_event(&s, None, at(), Mail::Off).unwrap();
        assert_eq!(e.event_type, TENKO_CANCELLED);
        assert_eq!(e.payload["mail"], json!(false));
    }
}
