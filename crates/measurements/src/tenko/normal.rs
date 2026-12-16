//! 通常点呼・IT点呼 (運行者端末の測定) を点呼セッション・点呼記録に載せる (Refs ippoan/alc-app#238, ippoan/alc-app-s3#135)。
//! rust-alc-api の次の写し:
//!
//! - `alc-misc` の repo/measurements.rs の `record_as_tenko_if_marked`・`record_or_existing_session_id`
//! - `alc-tenko` の normal_tenko.rs (`record`・`existing_session_id`・`carins_expiry`)
//!
//! 運行者端末は管理者ログイン無しで動くため、点呼の段 ([`super::flow`]) を踏まない。
//! 代わりに **測定の保存と同じ transaction** の中でセッションと記録を 1 組作る。記録の作成は内側の区切り
//! (SAVEPOINT) で行い、失敗したら内側だけ戻す — **測定の保存は必ず残す**。
//! 行の型・記録の書き方・hash は [`super::record`] (段の口・判定と同じもの)。
//!
//! IT点呼 を判定待ちで**新しく**作ったときは、着信の知らせ ([`IT_TENKO_PENDING`]) を返す。口は commit の後に
//! [`super::fire::PendingFire`] で ippoan/alc-tenko-worker へ渡し、あちらが notify のグループ「点呼の異常」へメールする
//! (1 件 1 回: 作られなかった再送・既にある session では返さない。検知で中止した IT点呼 は判定待ちでないので返さない。
//! Refs ippoan/alc-app-s3#352)。

use alc_worker_db::TenantTx;
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use super::events::{close_event, Mail};
use super::fire::Event;
use super::record::{
    employee_name, in_savepoint, status_for_result, write_record, Savepoint, TenkoSession,
};
use crate::carins::lookup_expiry;
use crate::models::Measurement;
use crate::LogSink;

/// 通常点呼の種別の既定値。運行者端末で始業 / 終業を選ぶと `pre_operation` / `post_operation` が渡ってくる
pub const TENKO_TYPE_NORMAL: &str = "normal";

/// 点呼セッション・点呼記録の点呼方法の既定値。運行管理者の一覧・CSV にこの文字列が出る。
/// 測定の保存 (PUT) が `IT点呼` を指定してきたときだけ、そちらで記録する (Refs ippoan/alc-app#387)
pub const TENKO_METHOD_NORMAL: &str = "通常点呼";

/// 運行管理者の判定で閉じる点呼方法。完了する結果でも判定待ち (`judgment_pending`) で作り、記録は判定で書く
/// ([`super::judgment`]。判定が記録の hash に入る。Refs ippoan/rust-alc-api#680)。検知 (中止) は判定を待たずに閉じる
pub const TENKO_METHOD_IT: &str = "IT点呼";

/// IT点呼 の着信 (判定待ちの IT点呼 を新しく作った) の種類。alc-tenko-worker はメールだけで知らせる
pub const IT_TENKO_PENDING: &str = "it_tenko_pending";

/// 遠隔点呼の着信 (乗務員の側が終わって判定待ちになった。[`super::flow`] の指示の確認・運行報告の口) の種類。
/// 本文は [`IT_TENKO_PENDING`] と同じ形 ([`pending_event`])。alc-tenko-worker はメールだけで知らせる
pub const REMOTE_TENKO_PENDING: &str = "remote_tenko_pending";

/// 結果で決まった status を、点呼方法で読み替える (IT点呼の完了は判定待ち)
pub fn session_status<'a>(closed: &'a str, tenko_method: &str) -> &'a str {
    if closed == "completed" && tenko_method == TENKO_METHOD_IT {
        super::flow::JUDGMENT_PENDING
    } else {
        closed
    }
}

/// 測定の保存に付いてくる、通常点呼の記録だけに使う値 (値の検査は handler で済ませてある)。
/// rust の `NormalTenkoInput` (tenant_tx の閉包に持ち込むので owned)。
///
/// 確定を後回しにする保存 (`defer_tenko`) は、点呼方法を除いたこの値を JSON で測定の列 `tenko_pending` に入れ、
/// 確定のとき ([`crate::deferred`]) に読み戻して点呼方法を足す (Refs ippoan/alc-app#436)
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct NormalTenkoInput {
    /// `None` → `normal`
    pub tenko_type: Option<String>,
    /// `None` → `通常点呼`。session と record の両方に同じ値を書く。`tenko_pending` には入れない (確定のときに決まる)
    #[serde(skip)]
    pub tenko_method: Option<String>,
    /// 運転者の本人確認の方法 (migration 159)。`None` → NULL (記録なし)。
    /// session の列にだけ書く (record には `record_data` 経由で入る)
    pub identity_method: Option<String>,
    /// 運行者端末が電子車検証から読んだ管理番号 (Refs ippoan/alc-app-s3#110)
    pub carins_cert_no: Option<String>,
    /// 同じく車両 ID
    pub carins_vehicle_id: Option<String>,
}

pub mod sql {
    /// 通常点呼のセッション (rust の normal_tenko.rs の `record` の INSERT。値 (アルコール・体温・血圧) は写さず、
    /// 測定を measurement_id で指す)。記録済み (migration 141 の部分 unique。同じ測定、または同じ乗務員・同じ測定時刻) は
    /// `ON CONFLICT DO NOTHING` で 0 行 (先勝ち)。
    /// 点呼を受けた場所 (location) は、測定の端末 ($14 device_id) が所属する営業所から引く (自動点呼の開始と同じ部分式。
    /// 端末の ID が無いか所属が無ければ NULL。Refs ippoan/alc-app#676)
    pub fn insert_session() -> String {
        format!(
            "WITH s AS (INSERT INTO tenko_sessions ( \
                 tenant_id, employee_id, schedule_id, tenko_type, status, \
                 measurement_id, responsible_manager_name, cancel_reason, \
                 started_at, completed_at, tenko_method, \
                 carins_cert_no, carins_vehicle_id, carins_expires_on, carins_matched_by, \
                 identity_method, location \
             ) VALUES ( \
                 $1, $2, NULL, $3, $4, \
                 $5, NULL, $6, \
                 $7, CASE WHEN $4 = 'judgment_pending' THEN NULL ELSE NOW() END, $8, \
                 $9, $10, $11, $12, \
                 $13, {} \
             ) \
             ON CONFLICT DO NOTHING{}",
            super::super::record::sql::device_office_location!("$1", "$14"),
            super::super::record::RETURNING_SESSION
        )
    }

    /// 同じ測定に既にある、通常の流れ (通常点呼 / IT点呼) のセッションの id と点呼方法。述語は冪等用の部分 unique と同じで、
    /// 自動点呼・遠隔点呼が同じ測定を指している session は拾わない
    pub const EXISTING_SESSION: &str = "SELECT id, tenko_method FROM tenko_sessions \
         WHERE measurement_id = $1 AND tenant_id = $2 \
           AND (tenko_type = 'normal' OR tenko_method IN ('通常点呼', 'IT点呼')) \
         LIMIT 1";
}

/// 点呼の記録 (セッション + 記録) の区切り
pub const SP_TENKO: Savepoint = Savepoint {
    begin: "SAVEPOINT normal_tenko_record",
    release: "RELEASE SAVEPOINT normal_tenko_record",
    rollback: "ROLLBACK TO SAVEPOINT normal_tenko_record",
};

/// 車検証の照合の区切り (点呼の記録の区切りの内側)
pub const SP_CARINS: Savepoint = Savepoint {
    begin: "SAVEPOINT carins_lookup",
    release: "RELEASE SAVEPOINT carins_lookup",
    rollback: "ROLLBACK TO SAVEPOINT carins_lookup",
};

/// 電子車検証の番号で carins を照合し、(期限, matched_by) を返す (rust の `carins_expiry`)。
///
/// * 番号が両方無い → `(None, None)` (照合しない)
/// * 照合は内側の区切り ([`SP_CARINS`]) で行う。SQL が失敗しても区切りだけ戻し、`(None, None)` で記録を続ける
///   — 失敗した文で外側の transaction を壊さないため。ログには番号を出さず段だけ残す
async fn carins_expiry(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    cert_no: Option<&str>,
    vehicle_id: Option<&str>,
    log: &LogSink,
) -> (Option<NaiveDate>, Option<&'static str>) {
    if cert_no.is_none() && vehicle_id.is_none() {
        return (None, None);
    }
    match in_savepoint(
        tx,
        &SP_CARINS,
        lookup_expiry(tx, tenant_id, cert_no, vehicle_id),
    )
    .await
    {
        Ok(found) => (found.expires_on, Some(found.matched_by)),
        Err(stage) => {
            log(&format!("measurements: carins lookup failed: {stage}"));
            (None, None)
        }
    }
}

/// 完了した通常点呼の測定から、点呼セッションと点呼記録を 1 組作る (rust の `normal_tenko::record`)。
///
/// * 結果が `error` / 無し → `Ok(None)` (測定だけ残す。エラーにしない)
/// * 検知 (`fail` / `over`、または `pass` / `normal` でも値が 0 より上。[`status_for_result`]) → 中止 + 中止理由「アルコール検知」
/// * IT点呼の完了は判定待ち (`judgment_pending`。`completed_at` は NULL) で作り、記録は書かない (判定で書く)
/// * `tenko_type` が `None` → `normal`
/// * 既に記録済み (同じ測定、または同じ乗務員・同じ測定時刻) → `Ok(None)`
///   — migration 141 の部分 unique に `ON CONFLICT DO NOTHING` で任せる (先勝ち。2 回目の `identity_method` も書かない)
/// * 電子車検証の番号があれば、同じ transaction で carins を照合して期限を写す ([`carins_expiry`])。照合に失敗しても記録は作る
pub async fn record(
    tx: &TenantTx<'_>,
    m: &Measurement,
    input: &NormalTenkoInput,
    log: &LogSink,
) -> Result<Option<TenkoSession>, Error> {
    let Some((status, cancel_reason)) = status_for_result(m.result.as_deref(), m.alcohol_level)
    else {
        return Ok(None);
    };
    let tenko_type = input.tenko_type.as_deref().unwrap_or(TENKO_TYPE_NORMAL);
    let tenko_method = input.tenko_method.as_deref().unwrap_or(TENKO_METHOD_NORMAL);
    let status = session_status(status, tenko_method);
    let cert_no = input.carins_cert_no.as_deref();
    let vehicle_id = input.carins_vehicle_id.as_deref();
    let (carins_expires_on, carins_matched_by) =
        carins_expiry(tx, m.tenant_id, cert_no, vehicle_id, log).await;

    let session = tx
        .query_typed_opt(
            &sql::insert_session(),
            &[
                (&m.tenant_id, Type::UUID),
                (&m.employee_id, Type::UUID),
                (&tenko_type, Type::TEXT),
                (&status, Type::TEXT),
                (&m.id, Type::UUID),
                (&cancel_reason, Type::TEXT),
                (&m.measured_at, Type::TIMESTAMPTZ),
                (&tenko_method, Type::TEXT),
                (&cert_no, Type::TEXT),
                (&vehicle_id, Type::TEXT),
                (&carins_expires_on, Type::DATE),
                (&carins_matched_by, Type::TEXT),
                (&input.identity_method, Type::TEXT),
                (&m.device_id, Type::TEXT),
            ],
        )
        .await?;
    // 既に記録済み — 部分 unique が弾いた (同じ測定への再送、またはオフライン保存で測定がもう 1 件できた経路)。
    // 二重に記録しない。
    let Some(session) = session.as_ref().map(TenkoSession::from_row) else {
        return Ok(None);
    };

    if session.status != super::flow::JUDGMENT_PENDING {
        write_record(tx, &session).await?;
    }
    Ok(Some(session))
}

/// 同じ測定に既にある、通常の流れ (通常点呼 / IT点呼) の点呼セッションの (id, 点呼方法) を引く。
/// 確定の口 ([`crate::deferred`]) は、既にある方法と頼まれた方法を比べるのに使う
pub async fn existing_session(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    measurement_id: Uuid,
) -> Result<Option<(Uuid, String)>, Error> {
    Ok(tx
        .query_typed_opt(
            sql::EXISTING_SESSION,
            &[(&measurement_id, Type::UUID), (&tenant_id, Type::UUID)],
        )
        .await?
        .map(|r| (r.get(0), r.get(1))))
}

/// 同じ測定に既にある、通常の流れ (通常点呼 / IT点呼) の点呼セッションの id を引く (rust の `existing_session_id`)。
/// [`record`] が `Ok(None)` (記録済み) を返したときに、測定の保存の応答へ載せる id を引き直すために使う
pub async fn existing_session_id(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    measurement_id: Uuid,
) -> Result<Option<Uuid>, Error> {
    Ok(existing_session(tx, tenant_id, measurement_id)
        .await?
        .map(|(id, _)| id))
}

/// 判定待ちの着信の本文 (webhook と同じ形: `event`・`timestamp`・`tenant_id`・`data`)。`kind` は
/// [`IT_TENKO_PENDING`] か [`REMOTE_TENKO_PENDING`]。時刻は点呼の開始 (無ければ `null`)
pub fn pending_event(kind: &'static str, s: &TenkoSession, employee_name: Option<String>) -> Event {
    Event::new(
        kind,
        json!({
            "event": kind,
            "timestamp": s.started_at,
            "tenant_id": s.tenant_id,
            "data": {
                "session_id": s.id,
                "employee_id": s.employee_id,
                "employee_name": employee_name.unwrap_or_default(),
                "tenko_type": s.tenko_type,
                "started_at": s.started_at,
                "location": s.location,
            }
        }),
    )
}

/// 点呼セッションを作ってその id を返す。作られなかったとき (記録済みの再送、または結果が点呼にならない測定) は、
/// 同じ測定に既にある session の id を引き直す (rust の `record_or_existing_session_id`)。
/// 今回作ったときだけイベントも返す: 判定待ちの IT点呼 は着信の知らせ ([`pending_event`] の [`IT_TENKO_PENDING`])、
/// 完了は `tenko_completed`、検知の中止は `tenko_cancelled` (`mail: false`。検知のメールはアルコール検知メールが出す)
pub(crate) async fn record_or_existing_session_id(
    tx: &TenantTx<'_>,
    m: &Measurement,
    input: &NormalTenkoInput,
    log: &LogSink,
) -> Result<(Option<Uuid>, Vec<Event>), Error> {
    match record(tx, m, input, log).await? {
        Some(session) => {
            let name = employee_name(tx, session.tenant_id, session.employee_id).await?;
            Ok((Some(session.id), created_events(&session, name)))
        }
        None => Ok((
            existing_session_id(tx, m.tenant_id, m.id).await?,
            Vec::new(),
        )),
    }
}

/// 今回作った通常点呼・IT点呼のイベント ([`record_or_existing_session_id`])。時刻は閉じた時刻 (判定待ちは開始)
pub fn created_events(session: &TenkoSession, name: Option<String>) -> Vec<Event> {
    if session.tenko_method == TENKO_METHOD_IT && session.status == super::flow::JUDGMENT_PENDING {
        return vec![pending_event(IT_TENKO_PENDING, session, name)];
    }
    let Some(at) = session.completed_at.or(session.started_at) else {
        return Vec::new();
    };
    close_event(session, name, at, Mail::Off)
        .into_iter()
        .collect()
}

/// 通常点呼の印が付いた「完了した測定」から、点呼セッションと点呼記録を作る (rust の `record_as_tenko_if_marked`)。
///
/// **測定の保存は必ず残す** のがこの関数の契約。記録の作成は内側の区切り ([`SP_TENKO`]) で行い、失敗したら
/// 内側だけ戻してログを残す — 外側の測定の保存はそのまま commit される (Refs ippoan/alc-app#238, ippoan/alc-app-s3#135)。
///
/// 戻り値は点呼セッションの id (Refs ippoan/alc-app#387): 今回作ったもの、または同じ測定に既にあるもの (再送)。
/// 印が無い・結果が点呼にならない・記録に失敗したときは `None`。
/// 2 つ目はイベント (今回作ったときだけ。[`record_or_existing_session_id`]。記録に失敗したら空)
pub async fn record_as_tenko_if_marked(
    tx: &TenantTx<'_>,
    m: &Measurement,
    record_as_tenko: bool,
    input: &NormalTenkoInput,
    log: &LogSink,
) -> (Option<Uuid>, Vec<Event>) {
    if !record_as_tenko || m.status != "completed" {
        return (None, Vec::new());
    }
    let body = record_or_existing_session_id(tx, m, input, log);
    in_savepoint(tx, &SP_TENKO, body)
        .await
        .unwrap_or_else(|stage| {
            log(&format!(
                "measurements: normal tenko record failed: {stage}"
            ));
            (None, Vec::new())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_tenko_waits_for_the_judgment() {
        assert_eq!(session_status("completed", "IT点呼"), "judgment_pending");
        assert_eq!(session_status("cancelled", "IT点呼"), "cancelled");
        assert_eq!(session_status("completed", "通常点呼"), "completed");
    }

    #[test]
    fn pending_events_share_the_body() {
        // 受け手 (alc-tenko-worker) が読む欄: IT点呼 と遠隔点呼の着信は種類だけが違う
        let mut s = super::super::record::tests::sample_session();
        s.location = Some("本社".into());
        let it = pending_event(IT_TENKO_PENDING, &s, Some("点呼 太郎".into()));
        let remote = pending_event(REMOTE_TENKO_PENDING, &s, None);
        assert_eq!(
            (it.event_type, remote.event_type),
            ("it_tenko_pending", "remote_tenko_pending")
        );
        assert_eq!(remote.payload["event"], "remote_tenko_pending");
        assert_eq!(
            it.payload,
            json!({
                "event": "it_tenko_pending",
                "timestamp": "2026-09-12T01:00:00Z",
                "tenant_id": Uuid::nil(),
                "data": {
                    "session_id": Uuid::nil(),
                    "employee_id": Uuid::nil(),
                    "employee_name": "点呼 太郎",
                    "tenko_type": "normal",
                    "started_at": "2026-09-12T01:00:00Z",
                    "location": "本社",
                }
            })
        );
        // 名前が引けなければ空文字。ほかの欄は同じ
        assert_eq!(remote.payload["data"]["employee_name"], "");
        assert_eq!(remote.payload["timestamp"], it.payload["timestamp"]);
        assert_eq!(remote.payload["data"]["location"], "本社");
    }

    #[test]
    fn created_events_by_status() {
        let mut s = super::super::record::tests::sample_session();
        // 通常点呼の完了は tenko_completed (メールあり)
        let e = created_events(&s, None);
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].event_type, "tenko_completed");
        assert_eq!(e[0].payload.get("mail"), None);
        assert_eq!(e[0].payload["data"]["tenko_method"], "通常点呼");
        // 検知の中止は tenko_cancelled (mail: false。検知のメールはアルコール検知メール)
        s.status = "cancelled".into();
        s.cancel_reason = Some("アルコール検知".into());
        let e = created_events(&s, None);
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].event_type, "tenko_cancelled");
        assert_eq!(e[0].payload["mail"], json!(false));
        assert_eq!(e[0].payload["data"]["cancel_reason"], "アルコール検知");
        // 判定待ちの IT点呼 は着信だけ (完了は判定で出す)
        s.status = "judgment_pending".into();
        s.tenko_method = TENKO_METHOD_IT.into();
        s.completed_at = None;
        let e = created_events(&s, None);
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].event_type, IT_TENKO_PENDING);
        // 時刻が無い行 (作った点呼には無い) は出さない
        s.tenko_method = TENKO_METHOD_NORMAL.into();
        s.status = "completed".into();
        s.started_at = None;
        assert!(created_events(&s, None).is_empty());
    }
}
