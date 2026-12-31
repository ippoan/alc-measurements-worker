//! 点呼の記録の規則の唯一の置き場 (Refs ippoan/rust-alc-api#680)。点呼セッションの行 ([`TenkoSession`])・列の順
//! ([`SESSION_COLUMNS`])・アルコールの結果と値の閉じ方 ([`status_for_result`])・記録の hash ([`record_payload`])・記録の INSERT
//! ([`write_record`])・内側の区切り ([`in_savepoint`])。
//!
//! 通常点呼・IT点呼 ([`super::normal`])、自動点呼・遠隔点呼の段 ([`super::flow`])、測定の保存で進めるアルコールの段
//! ([`super::alcohol`])、運行管理者の判定 ([`super::judgment`]) が全部ここを使う。rust-alc-api と ippoan/alc-tenko-worker に
//! 在った写しは、点呼の記録の入口をこの worker に一本化したので持たない (点呼の記録を書く worker はここだけ)。
//!
//! **record_data・record_hash の作り方を変えない** (既に書かれた記録の hash と比べられなくなる)。

use std::future::Future;

use alc_core_wasm::api_error::ApiError;
use alc_worker_db::{kind, TenantTx, TxOutput};
use axum::http::StatusCode;
use axum::Json;
use chrono::{DateTime, NaiveDate, Utc};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio_postgres::types::Type;
use tokio_postgres::{Error, Row};
use uuid::Uuid;

use super::events::{equipment_failure, Failure};
use super::fire::Event;

/// 点呼セッションの行 (rust の `alc_tenko::models::TenkoSession`)。**欄の名前と型は rust と同じにする** —
/// 点呼記録の `record_data` はこの値の JSON、`record_hash` はその SHA-256。
/// 表の `is_dev` は rust の行型に無いので読まない (record_data にも入らない)。列の読み順は [`SESSION_COLUMNS`]
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TenkoSession {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub employee_id: Uuid,
    pub schedule_id: Option<Uuid>,
    pub tenko_type: String,
    pub tenko_method: String,
    pub status: String,
    pub identity_verified_at: Option<DateTime<Utc>>,
    pub identity_face_photo_url: Option<String>,
    pub measurement_id: Option<Uuid>,
    pub alcohol_result: Option<String>,
    pub alcohol_value: Option<f64>,
    pub alcohol_tested_at: Option<DateTime<Utc>>,
    pub alcohol_face_photo_url: Option<String>,
    pub temperature: Option<f64>,
    pub systolic: Option<i32>,
    pub diastolic: Option<i32>,
    pub pulse: Option<i32>,
    pub medical_measured_at: Option<DateTime<Utc>>,
    pub medical_manual_input: Option<bool>,
    pub instruction_confirmed_at: Option<DateTime<Utc>>,
    pub report_vehicle_road_status: Option<String>,
    pub report_driver_alternation: Option<String>,
    pub report_no_report: Option<bool>,
    pub report_vehicle_road_audio_url: Option<String>,
    pub report_driver_alternation_audio_url: Option<String>,
    pub report_submitted_at: Option<DateTime<Utc>>,
    pub location: Option<String>,
    pub responsible_manager_name: Option<String>,
    pub cancel_reason: Option<String>,
    pub interrupted_at: Option<DateTime<Utc>>,
    pub resumed_at: Option<DateTime<Utc>>,
    pub resume_reason: Option<String>,
    pub resumed_by_user_id: Option<Uuid>,
    pub self_declaration: Option<serde_json::Value>,
    pub safety_judgment: Option<serde_json::Value>,
    pub daily_inspection: Option<serde_json::Value>,
    pub carrying_items_checked: Option<serde_json::Value>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub carins_cert_no: Option<String>,
    pub carins_vehicle_id: Option<String>,
    pub carins_expires_on: Option<NaiveDate>,
    pub carins_matched_by: Option<String>,
    pub escalated_to_remote_at: Option<DateTime<Utc>>,
    pub remote_escalation_reason: Option<String>,
    pub manager_judgment: Option<String>,
    pub manager_judgment_reason: Option<String>,
    pub manager_judgment_by: Option<Uuid>,
    pub manager_judgment_method: Option<String>,
    pub identity_method: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// 自動車登録番号又は車両番号 (自己点検表 業務前 二十 ハ。migration 204)
    pub vehicle_number: Option<String>,
    /// 車両番号の取得元: `carins` (車検証の読取) / `schedule` (予定の値) / `manual` (キオスクで入力)
    pub vehicle_number_source: Option<String>,
    /// 再開の判断を行った運行管理者の氏名 (業務前 二十 ヨ)
    pub resumed_by_name: Option<String>,
    /// 運行に従事できないと判断した場合の代替措置 (業務前 二十 タ)
    pub alternative_measure: Option<String>,
    /// キオスクで自己再開したときの本人確認の方法: `vein` / `face` (業務前 十三。migration 209)
    pub resume_identity_method: Option<String>,
    /// 測定で体温・血圧の段をスキップした (通常点呼の「スキップ」。alc-migrations 229)。NULL はスキップしていない
    pub medical_skipped: Option<bool>,
    /// 中断した点呼を「中断で終了」した時刻 (alc-migrations 262)。NULL = 終了していない (status は `interrupted` のまま)。
    /// 企業設定 `vitals_out_of_range_action` が `cancel` の中断は中断と同時に入る
    pub interrupt_closed_at: Option<DateTime<Utc>>,
    /// 中断で終了した管理者の user_id (管理者ログインのとき。運行管理者の鍵・自動の終了は NULL)
    pub interrupt_closed_by_user_id: Option<Uuid>,
    /// 中断で終了した運行管理者の氏名 (業務前 二十 タ。`close-interrupted` は必須。企業設定 `cancel` の自動の終了は
    /// その点呼の責任者 `responsible_manager_name` (自動点呼にも責任者が居る。予定が無く NULL なら NULL))
    pub interrupt_closed_by_name: Option<String>,
    /// 中断で終了した = 従事できないと判断した理由 (業務前 二十 タ。`close-interrupted` は必須。自動の終了は企業設定の文か
    /// 既定文。代替措置は [`Self::alternative_measure`])
    pub interrupt_close_reason: Option<String>,
    /// 車両番号の段で乗務員が入力欄に打った値 (trim。alc-migrations 267)。登録した [`Self::vehicle_number`] は候補の車番の
    /// ことがあるので、打った値を別に残す。`PUT …/vehicle` のたびに上書きする (打っていない登録では NULL)
    pub vehicle_number_typed: Option<String>,
    /// 予定と結び付かない点呼 (遠隔点呼で始めた業務前) の指示事項 (alc-migrations 300。Refs ippoan/alc-app#1317)。開始のときに
    /// 点呼受付で登録した文 (共通と乗務員ごとの両方) か既定文を写す (後から登録を変えても、運転者が見た文と記録の文は同じ)。予定のある点呼は NULL
    /// (予定の指示事項を使う)
    pub instruction: Option<String>,
}

impl TxOutput for TenkoSession {}

/// rust の `RETURNING *` / `SELECT *` の代わり。[`TenkoSession`] の欄の順 (Worker は位置で読む)。
/// セッションは別名 `s`、値 (アルコール・体温・血圧) は [`MEASUREMENT_JOIN`] の測定 `m` から読む (値の置き場は測定。
/// tenko-unify 段階 3)。アルコールの 4 欄は測定の `result` が入るまで NULL — 測定は点呼の開始で `started` (measured_at は
/// 作った時刻) で在るので、素の値を出すとアルコールの段より前に測定時刻が入ってしまう
pub const SESSION_COLUMNS: &str = "s.id, s.tenant_id, s.employee_id, s.schedule_id, s.tenko_type, s.tenko_method, \
     s.status, s.identity_verified_at, s.identity_face_photo_url, s.measurement_id, m.result, \
     CASE WHEN m.result IS NOT NULL THEN m.alcohol_level END, \
     CASE WHEN m.result IS NOT NULL THEN m.measured_at END, \
     CASE WHEN m.result IS NOT NULL THEN m.face_photo_url END, m.temperature, m.systolic, m.diastolic, m.pulse, \
     m.medical_measured_at, m.medical_manual_input, s.instruction_confirmed_at, s.report_vehicle_road_status, \
     s.report_driver_alternation, s.report_no_report, s.report_vehicle_road_audio_url, \
     s.report_driver_alternation_audio_url, s.report_submitted_at, s.location, s.responsible_manager_name, \
     s.cancel_reason, s.interrupted_at, s.resumed_at, s.resume_reason, s.resumed_by_user_id, s.self_declaration, \
     s.safety_judgment, s.daily_inspection, s.carrying_items_checked, s.started_at, s.completed_at, \
     s.carins_cert_no, s.carins_vehicle_id, s.carins_expires_on, s.carins_matched_by, s.escalated_to_remote_at, \
     s.remote_escalation_reason, s.manager_judgment, s.manager_judgment_reason, s.manager_judgment_by, \
     s.manager_judgment_method, s.identity_method, s.created_at, s.updated_at, s.vehicle_number, \
     s.vehicle_number_source, s.resumed_by_name, s.alternative_measure, s.resume_identity_method, \
     m.medical_skipped, s.interrupt_closed_at, s.interrupt_closed_by_user_id, s.interrupt_closed_by_name, \
     s.interrupt_close_reason, s.vehicle_number_typed, s.instruction";

/// セッション `s` が指す測定 `m` (無ければ値の欄は全部 NULL)
pub const MEASUREMENT_JOIN: &str =
    " LEFT JOIN alc_api.measurements m ON m.tenant_id = s.tenant_id AND m.id = s.measurement_id";

/// 書き換えた行を [`SESSION_COLUMNS`] で返す。文を `WITH s AS (` で始め、`RETURNING` の代わりにこれで閉じる
/// (`RETURNING` は測定を結合できないため)。測定は同じ transaction の前の文までの値で読む
pub const RETURNING_SESSION: &str = const_format::concatcp!(
    " RETURNING *) SELECT ",
    SESSION_COLUMNS,
    " FROM s",
    MEASUREMENT_JOIN
);

impl TenkoSession {
    pub fn from_row(r: &Row) -> Self {
        Self {
            id: r.get(0),
            tenant_id: r.get(1),
            employee_id: r.get(2),
            schedule_id: r.get(3),
            tenko_type: r.get(4),
            tenko_method: r.get(5),
            status: r.get(6),
            identity_verified_at: r.get(7),
            identity_face_photo_url: r.get(8),
            measurement_id: r.get(9),
            alcohol_result: r.get(10),
            alcohol_value: r.get(11),
            alcohol_tested_at: r.get(12),
            alcohol_face_photo_url: r.get(13),
            temperature: r.get(14),
            systolic: r.get(15),
            diastolic: r.get(16),
            pulse: r.get(17),
            medical_measured_at: r.get(18),
            medical_manual_input: r.get(19),
            instruction_confirmed_at: r.get(20),
            report_vehicle_road_status: r.get(21),
            report_driver_alternation: r.get(22),
            report_no_report: r.get(23),
            report_vehicle_road_audio_url: r.get(24),
            report_driver_alternation_audio_url: r.get(25),
            report_submitted_at: r.get(26),
            location: r.get(27),
            responsible_manager_name: r.get(28),
            cancel_reason: r.get(29),
            interrupted_at: r.get(30),
            resumed_at: r.get(31),
            resume_reason: r.get(32),
            resumed_by_user_id: r.get(33),
            self_declaration: r.get(34),
            safety_judgment: r.get(35),
            daily_inspection: r.get(36),
            carrying_items_checked: r.get(37),
            started_at: r.get(38),
            completed_at: r.get(39),
            carins_cert_no: r.get(40),
            carins_vehicle_id: r.get(41),
            carins_expires_on: r.get(42),
            carins_matched_by: r.get(43),
            escalated_to_remote_at: r.get(44),
            remote_escalation_reason: r.get(45),
            manager_judgment: r.get(46),
            manager_judgment_reason: r.get(47),
            manager_judgment_by: r.get(48),
            manager_judgment_method: r.get(49),
            identity_method: r.get(50),
            created_at: r.get(51),
            updated_at: r.get(52),
            vehicle_number: r.get(53),
            vehicle_number_source: r.get(54),
            resumed_by_name: r.get(55),
            alternative_measure: r.get(56),
            resume_identity_method: r.get(57),
            medical_skipped: r.get(58),
            interrupt_closed_at: r.get(59),
            interrupt_closed_by_user_id: r.get(60),
            interrupt_closed_by_name: r.get(61),
            interrupt_close_reason: r.get(62),
            vehicle_number_typed: r.get(63),
            instruction: r.get(64),
        }
    }
}

pub mod sql {
    /// 点呼を受けた場所 (location) の既定: 端末が所属する営業所 (`tenko_office_devices` → `tenko_offices`) の
    /// 「名称 (所在地)」(所在地が無ければ名称) を名称順 (C 照合) に「、」でつないだ値を引く部分式 (括弧付き)。
    /// 引数はテナントと端末の ID の placeholder (`"$1"` など)。端末が NULL か所属が無ければ NULL。
    /// 自動点呼の開始 ([`super::super::flow`]) と通常点呼・IT点呼 ([`super::super::normal`]) の 1 か所 (Refs ippoan/alc-app#676)
    macro_rules! device_office_location {
        ($tenant:literal, $device:literal) => {
            concat!(
                "( \
                 SELECT string_agg(CASE WHEN btrim(o.address) <> '' THEN o.name || ' (' || btrim(o.address) || ')' \
                     ELSE o.name END, '、' ORDER BY o.name COLLATE \"C\", o.id) \
                 FROM alc_api.tenko_office_devices d \
                 JOIN alc_api.tenko_offices o ON o.tenant_id = d.tenant_id AND o.id = d.office_id \
                 WHERE d.tenant_id = ",
                $tenant,
                " AND d.device_id = ",
                $device,
                ")"
            )
        };
    }
    pub(crate) use device_office_location;

    /// 乗務員の名前 (記録・webhook。同じ transaction の中で引く)。$1 employee_id / $2 tenant_id。rust と同じく退職は見ない
    pub const EMPLOYEE_NAME: &str = "SELECT name FROM employees WHERE id = $1 AND tenant_id = $2";

    /// 予定の指示事項 (記録の `instruction`)。$1 schedule_id / $2 tenant_id
    pub const INSTRUCTION: &str =
        "SELECT instruction FROM tenko_schedules WHERE id = $1 AND tenant_id = $2";

    /// 点呼に写した「1 回だけ」の指示事項の登録を使い終わりにする (alc-migrations 300)。完了の記録を書いたときだけ流す
    /// (中断・取り消しで終わった点呼では使い終わりにせず、次の点呼にもう一度出す)。開発用の端末の点呼では使い終わりにしない。
    /// $1 session_id / $2 tenant_id
    pub const USE_ONCE_INSTRUCTIONS: &str = "UPDATE alc_api.tenko_employee_instructions i \
             SET used_at = NOW(), used_session_id = s.id, updated_at = NOW() \
         FROM alc_api.tenko_sessions s \
         WHERE s.id = $1 AND s.tenant_id = $2 AND NOT s.is_dev \
           AND i.tenant_id = s.tenant_id AND i.id = ANY(s.instruction_once_ids) AND i.used_at IS NULL";

    /// 点呼記録 (`tenko_records`) の INSERT (rust の repo/tenko_sessions.rs の `insert_record` と同じ 33 の値。
    /// rust の doc の「32 列」は tenko_method を足す前の数)
    pub const INSERT_RECORD: &str = "INSERT INTO tenko_records ( \
             tenant_id, session_id, employee_id, tenko_type, status, \
             record_data, employee_name, responsible_manager_name, \
             location, alcohol_result, alcohol_value, alcohol_has_face_photo, \
             temperature, systolic, diastolic, pulse, \
             instruction, instruction_confirmed_at, \
             report_vehicle_road_status, report_driver_alternation, report_no_report, \
             report_vehicle_road_audio_url, report_driver_alternation_audio_url, \
             started_at, completed_at, record_hash, \
             self_declaration, safety_judgment, daily_inspection, \
             interrupted_at, resumed_at, resume_reason, \
             tenko_method \
         ) VALUES ( \
             $1, $2, $3, $4, $5, \
             $6, $7, $8, \
             $9, $10, $11, $12, \
             $13, $14, $15, $16, \
             $17, $18, \
             $19, $20, $21, \
             $22, $23, \
             $24, $25, $26, \
             $27, $28, $29, \
             $30, $31, $32, \
             $33 \
         )";
}

/// 内側の区切りの名前 (固定。入力から作らない)。`begin`・`release`・`rollback` は型付きの 1 文として流す
/// (kit に入れ子の transaction の口が無いため。名前付き prepared statement にはならない)
pub struct Savepoint {
    pub begin: &'static str,
    pub release: &'static str,
    pub rollback: &'static str,
}

/// 段が閉じたときの点呼の記録の区切り (失敗しても段の更新は残す)
pub const SP_RECORD: Savepoint = Savepoint {
    begin: "SAVEPOINT tenko_record",
    release: "RELEASE SAVEPOINT tenko_record",
    rollback: "ROLLBACK TO SAVEPOINT tenko_record",
};

/// `body` を区切り `sp` の中で流す (rust の sqlx の入れ子 transaction と同じ働き)。
/// 成功なら区切りを解き、失敗なら区切りまで戻して外側の transaction を使える状態に戻す。
/// `Err` はログに出す固定の語 (段と SQLSTATE だけ)
pub async fn in_savepoint<T>(
    tx: &TenantTx<'_>,
    sp: &Savepoint,
    body: impl Future<Output = Result<T, Error>>,
) -> Result<T, String> {
    let fail = |stage: &str, e: &Error| format!("{stage} ({})", kind(e));
    tx.execute_typed(sp.begin, &[])
        .await
        .map_err(|e| fail("begin", &e))?;
    match body.await {
        Ok(v) => tx
            .execute_typed(sp.release, &[])
            .await
            .map(|_| v)
            .map_err(|e| fail("release", &e)),
        Err(e) => {
            let rollback = tx.execute_typed(sp.rollback, &[]).await;
            Err(fail("body", &e) + if rollback.is_ok() { "" } else { " +rollback" })
        }
    }
}

/// アルコールの値が「検知」か: 0 より上なら true (無し・0 以下・NaN は false)。
/// 検知メール ([`crate::alert::should_alert`]) もこれを使う (判定は 1 か所)
pub fn alcohol_detected(value: Option<f64>) -> bool {
    value.is_some_and(|v| v > 0.0)
}

/// 値が検知 ([`alcohol_detected`]) なのに機器の判定が `normal` / `pass` なら、記録に残す判定 (`normal` → `over`、`pass` → `fail`。
/// どちらも既存の検知の値)。書き換えが要らなければ `None` (値が 0 以下・無し・NaN、判定が `over` / `fail` / `error` / 無し)。
/// 測定の保存がこれで行の `result` を書き換えてから、点呼の記録・段・webhook へ渡す (値が 0 より上を `normal` / `pass` で残さない。
/// 2026-12-14 ユーザー決定。ハブの生の受信は機器の記録なので触らない)
pub fn detected_result(result: Option<&str>, value: Option<f64>) -> Option<&'static str> {
    match result {
        Some("normal") if alcohol_detected(value) => Some("over"),
        Some("pass") if alcohol_detected(value) => Some("fail"),
        _ => None,
    }
}

/// 中止の理由: アルコール検知
pub const ALCOHOL_ABORT_REASON: &str = "アルコール検知";
/// 中止の理由: 日常点検の NG
pub const INSPECTION_ABORT_REASON: &str = "日常点検異常";

/// セッションの別名 `s` が**取消**か (SQL)。`cancelled` のうち理由が中止の 2 語 (alc-app の `isTenkoAborted` と同じ) でないもの。
/// 理由は NULL・空文字のことがあり、それも取消。[`is_withdrawn`] と同じ規則
pub const WITHDRAWN: &str = const_format::concatcp!(
    "(s.status = 'cancelled' AND COALESCE(s.cancel_reason, '') NOT IN ('",
    ALCOHOL_ABORT_REASON,
    "', '",
    INSPECTION_ABORT_REASON,
    "'))"
);

/// 取消した点呼か。中止 (検知・日常点検の NG) は同じ `cancelled` でも取消ではない (後から運行管理者が判定する)
pub fn is_withdrawn(s: &TenkoSession) -> bool {
    s.status == "cancelled"
        && !matches!(
            s.cancel_reason.as_deref(),
            Some(ALCOHOL_ABORT_REASON | INSPECTION_ABORT_REASON)
        )
}

/// アルコール測定の結果と値から「点呼をどう閉じるか」を決める (rust の `status_for_result` に値の判定を足した。全部の点呼で 1 本)。
///
/// * `fail` / `over` → 中止 (`cancelled`) + 中止理由「アルコール検知」
/// * `pass` / `normal` でも値が 0 より上 ([`alcohol_detected`]。検知メールと同じ判定) → 中止 + 中止理由「アルコール検知」
///   (機器が微量を `normal` と返しても、画面の表示・検知メールと同じく検知として扱う。rust より厳しい)
/// * `pass` / `normal` で値が 0 以下か無し → 完了 (`completed`)
/// * `error` / 未知の値 / 無し → `None` (点呼として閉じない = 記録を作らない)
///
/// 測定の保存は、値が検知の `pass` / `normal` を先に [`detected_result`] で `fail` / `over` に書き換えるので、
/// 保存からは 1 本目の腕に来る (2 本目の腕は書き換え前の値を見る呼び手のための守り)
pub fn status_for_result(
    result: Option<&str>,
    value: Option<f64>,
) -> Option<(&'static str, Option<&'static str>)> {
    const DETECTED: (&str, Option<&str>) = ("cancelled", Some(ALCOHOL_ABORT_REASON));
    match result {
        Some("fail") | Some("over") => Some(DETECTED),
        Some("pass") | Some("normal") if alcohol_detected(value) => Some(DETECTED),
        Some("pass") | Some("normal") => Some(("completed", None)),
        _ => None,
    }
}

/// 点呼記録の `record_data` と `record_hash` を作る (rust の `record_payload`)。
/// hash はセッションの JSON をそのまま SHA-256 にかけたもの (作り方は変えない。serde_json の Map は key の昇順)
pub fn record_payload(session: &TenkoSession) -> (serde_json::Value, String) {
    // 欄は全部 JSON にできる型 (文字列の key の構造体) なので失敗しない
    let record_data = serde_json::to_value(session).expect("TenkoSession は JSON にできる");
    let canonical = record_data.to_string();
    let hash = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    (record_data, hash)
}

/// 乗務員の名前 (無ければ `None`)
pub async fn employee_name(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Option<String>, Error> {
    Ok(tx
        .query_typed_opt(
            sql::EMPLOYEE_NAME,
            &[(&employee_id, Type::UUID), (&tenant_id, Type::UUID)],
        )
        .await?
        .map(|r| r.get(0)))
}

/// 記録に書くセッション。子の点呼は親の運行管理者の再開の欄を写して始まる (`super::flow::sql::CREATE_CHILD`。
/// [`super::flow::manager_resumed`] が使うのでセッションの列はそのまま) が、記録にそのまま出すと子自身の判定と親の再開者が
/// 同じ行に並び「この判定で中断 → この人が再開」と誤って読める (業務前 二十 ヨ)。写したままの再開 (本人確認の方法があり、
/// 運行管理者の再開ではない) なら再開の 4 欄 (時刻・理由・user_id・氏名) を空にした写しを返す。本人確認の方法 (業務前 十三) は残す。
/// 写しでなければ None (記録はセッションのまま)。親の再開は再開の口が親の記録に 1 行足して残す。record_payload は変えない
pub fn record_view(s: &TenkoSession) -> Option<TenkoSession> {
    if s.resume_identity_method.is_none() || super::flow::manager_resumed(s) {
        return None;
    }
    let mut v = s.clone();
    v.resumed_at = None;
    v.resume_reason = None;
    v.resumed_by_user_id = None;
    v.resumed_by_name = None;
    Some(v)
}

/// 閉じたセッションの点呼記録を 1 件書く (rust の `create_tenko_record` / `insert_record`)。
/// 社員の名前は同じ transaction で引き (無ければ空)、指示事項は予定から引く (予定が無ければ点呼に写した文。
/// 遠隔点呼で始めた業務前だけが持つ)。
/// 点呼方法はセッションの列のまま (遠隔点呼へ切り替えたセッションを自動点呼として記録しない)
pub async fn write_record(tx: &TenantTx<'_>, s: &TenkoSession) -> Result<(), Error> {
    let view = record_view(s);
    let s = view.as_ref().unwrap_or(s);
    let name = employee_name(tx, s.tenant_id, s.employee_id)
        .await?
        .unwrap_or_default();
    let instruction: Option<String> = match s.schedule_id {
        Some(sid) => tx
            .query_typed_opt(
                sql::INSTRUCTION,
                &[(&sid, Type::UUID), (&s.tenant_id, Type::UUID)],
            )
            .await?
            .and_then(|r| r.get(0)),
        None => s.instruction.clone(),
    };
    let (record_data, record_hash) = record_payload(s);
    let has_face_photo = s.alcohol_face_photo_url.is_some();
    tx.execute_typed(
        sql::INSERT_RECORD,
        &[
            (&s.tenant_id, Type::UUID),
            (&s.id, Type::UUID),
            (&s.employee_id, Type::UUID),
            (&s.tenko_type, Type::TEXT),
            (&s.status, Type::TEXT),
            (&record_data, Type::JSONB),
            (&name, Type::TEXT),
            (&s.responsible_manager_name, Type::TEXT),
            (&s.location, Type::TEXT),
            (&s.alcohol_result, Type::TEXT),
            (&s.alcohol_value, Type::FLOAT8),
            (&has_face_photo, Type::BOOL),
            (&s.temperature, Type::FLOAT8),
            (&s.systolic, Type::INT4),
            (&s.diastolic, Type::INT4),
            (&s.pulse, Type::INT4),
            (&instruction, Type::TEXT),
            (&s.instruction_confirmed_at, Type::TIMESTAMPTZ),
            (&s.report_vehicle_road_status, Type::TEXT),
            (&s.report_driver_alternation, Type::TEXT),
            (&s.report_no_report, Type::BOOL),
            (&s.report_vehicle_road_audio_url, Type::TEXT),
            (&s.report_driver_alternation_audio_url, Type::TEXT),
            (&s.started_at, Type::TIMESTAMPTZ),
            (&s.completed_at, Type::TIMESTAMPTZ),
            (&record_hash, Type::TEXT),
            (&s.self_declaration, Type::JSONB),
            (&s.safety_judgment, Type::JSONB),
            (&s.daily_inspection, Type::JSONB),
            (&s.interrupted_at, Type::TIMESTAMPTZ),
            (&s.resumed_at, Type::TIMESTAMPTZ),
            (&s.resume_reason, Type::TEXT),
            (&s.tenko_method, Type::TEXT),
        ],
    )
    .await?;
    if s.status == "completed" && s.instruction.is_some() {
        tx.execute_typed(
            sql::USE_ONCE_INSTRUCTIONS,
            &[(&s.id, Type::UUID), (&s.tenant_id, Type::UUID)],
        )
        .await?;
    }
    Ok(())
}

/// 段を閉じる更新ごと戻す区切り ([`close_with_record`] が使う。中に [`SP_RECORD`] を入れ子にする)
pub const SP_CLOSE: Savepoint = Savepoint {
    begin: "SAVEPOINT tenko_close",
    release: "RELEASE SAVEPOINT tenko_close",
    rollback: "ROLLBACK TO SAVEPOINT tenko_close",
};

/// 記録が書けなかったことを機器故障 (`measurement_recording_failed`) として残す (業務前 二十一・二十二)。
/// 記録した行を返す (イベント [`super::events::EQUIPMENT_FAILURE`] に載せる)。$1 tenant_id / $2 session_id
pub const INSERT_RECORD_FAILURE: &str = "INSERT INTO alc_api.equipment_failures \
         (tenant_id, failure_type, description, detected_by, session_id) \
     VALUES ($1, 'measurement_recording_failed', '点呼の記録を保存できませんでした', 'alc-measurements', $2) \
     RETURNING id, failure_type, description, affected_device, detected_at";

/// 記録が書けなかったときの応答 (500。キオスクは故障を重ねて記録しない)
pub fn record_failed() -> ApiError {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "error": "record_failed",
            "message": "点呼の記録を保存できませんでした。もう一度お試しください",
        })),
    )
}

/// 記録が書けず閉じなかった段の応答 ([`record_failed`]) と、記録した機器故障のイベント
/// ([`super::events::equipment_failure`])。口は応答を返し、イベントは応答の後に渡す
#[derive(Debug)]
pub struct RecordFailed {
    pub error: ApiError,
    pub event: Event,
}

/// 記録の失敗をログと機器故障に残す (区切りを戻した後に呼ぶ)。故障のイベントを返す
async fn record_failure(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    stage: &str,
    log: &crate::LogSink,
) -> Result<Event, Error> {
    log(&format!("measurements: tenko record failed: {stage}"));
    let row = tx
        .query_typed_one(
            INSERT_RECORD_FAILURE,
            &[(&s.tenant_id, Type::UUID), (&s.id, Type::UUID)],
        )
        .await?;
    let failure = Failure {
        id: row.get(0),
        failure_type: row.get(1),
        description: row.get(2),
        device_name: row.get(3),
        detected_at: row.get(4),
    };
    let name = employee_name(tx, s.tenant_id, s.employee_id).await?;
    Ok(equipment_failure(
        s.tenant_id,
        Some((s, name)),
        &failure,
        failure.detected_at,
    ))
}

/// 段を閉じる更新 (`update` が閉じた行を返す) と点呼の記録を 1 組で行う。**記録が書けなければ閉じない**:
/// 更新ごと区切り [`SP_CLOSE`] まで戻し、機器故障を残して [`record_failed`] と故障のイベントを返す (段は閉じる前のまま。押し直せる)
pub async fn close_with_record<F>(
    tx: &TenantTx<'_>,
    update: F,
    log: &crate::LogSink,
) -> Result<Result<TenkoSession, Box<RecordFailed>>, Error>
where
    F: Future<Output = Result<TenkoSession, Error>>,
{
    tx.execute_typed(SP_CLOSE.begin, &[]).await?;
    let s = update.await?;
    match in_savepoint(tx, &SP_RECORD, write_record(tx, &s)).await {
        Ok(()) => {
            tx.execute_typed(SP_CLOSE.release, &[]).await?;
            Ok(Ok(s))
        }
        Err(stage) => {
            tx.execute_typed(SP_CLOSE.rollback, &[]).await?;
            let event = record_failure(tx, &s, &stage, log).await?;
            Ok(Err(Box::new(RecordFailed {
                error: record_failed(),
                event,
            })))
        }
    }
}

/// アルコール検知で閉じたときの記録 (測定の保存と段の更新は残す)。失敗は区切りだけ戻し、ログと機器故障に残す
/// (故障のイベントを返す)
pub async fn record_or_log(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    log: &crate::LogSink,
) -> Result<Option<Event>, Error> {
    match in_savepoint(tx, &SP_RECORD, write_record(tx, s)).await {
        Ok(()) => Ok(None),
        Err(stage) => Ok(Some(record_failure(tx, s, &stage, log).await?)),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn status_for_result_closes_by_result_and_value() {
        type Closed = Option<(&'static str, Option<&'static str>)>;
        const DETECTED: Closed = Some(("cancelled", Some("アルコール検知")));
        const DONE: Closed = Some(("completed", None));
        let table: [(Option<&str>, Option<f64>, Closed); 15] = [
            // 機器が検知と返せば値に関わらず中止
            (Some("fail"), None, DETECTED),
            (Some("over"), Some(0.0), DETECTED),
            (Some("over"), Some(0.25), DETECTED),
            // normal / pass でも値が 0 より上なら中止 (2026-12-14: FC-1200 が 0.19 を normal と返した)
            (Some("normal"), Some(0.01), DETECTED),
            (Some("normal"), Some(0.19), DETECTED),
            (Some("pass"), Some(0.19), DETECTED),
            // 0・無し・負・NaN は検知にしない (検知メールと同じ判定)
            (Some("normal"), Some(0.0), DONE),
            (Some("normal"), None, DONE),
            (Some("pass"), None, DONE),
            (Some("pass"), Some(-0.1), DONE),
            (Some("normal"), Some(f64::NAN), DONE),
            // 点呼にならない結果は値があっても閉じない
            (Some("error"), None, None),
            (Some("error"), Some(0.3), None),
            (Some("unknown"), Some(0.3), None),
            (None, Some(0.3), None),
        ];
        let got: Vec<_> = table
            .iter()
            .map(|(r, v, _)| status_for_result(*r, *v))
            .collect();
        let want: Vec<_> = table.iter().map(|(_, _, w)| *w).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn detected_result_rewrites_only_normal_and_pass_with_a_value() {
        let table: [(Option<&str>, Option<f64>, Option<&str>); 12] = [
            // 値が 0 より上の normal / pass だけを検知の値へ
            (Some("normal"), Some(0.19), Some("over")),
            (Some("pass"), Some(0.01), Some("fail")),
            // 0・無し・負・NaN は書き換えない
            (Some("normal"), Some(0.0), None),
            (Some("pass"), None, None),
            (Some("pass"), Some(-0.1), None),
            (Some("normal"), Some(f64::NAN), None),
            // 既に検知・error・無しはそのまま
            (Some("over"), Some(0.19), None),
            (Some("fail"), Some(0.19), None),
            (Some("error"), Some(0.19), None),
            (Some("unknown"), Some(0.19), None),
            (None, Some(0.19), None),
            (None, None, None),
        ];
        let got: Vec<_> = table
            .iter()
            .map(|(r, v, _)| detected_result(*r, *v))
            .collect();
        let want: Vec<_> = table.iter().map(|(_, _, w)| *w).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn session_columns_match_the_struct() {
        // 位置で読むので、列の数と欄の数が合っていること (from_row の最後の位置 64 + 1)
        assert_eq!(SESSION_COLUMNS.split(',').count(), 65);
        let json = serde_json::to_value(sample_session()).unwrap();
        assert_eq!(json.as_object().unwrap().len(), 65);
        assert!(json.as_object().unwrap().contains_key("instruction"));
    }

    pub(crate) fn sample_session() -> TenkoSession {
        let at = DateTime::parse_from_rfc3339("2026-09-12T01:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        TenkoSession {
            id: Uuid::nil(),
            tenant_id: Uuid::nil(),
            employee_id: Uuid::nil(),
            schedule_id: None,
            tenko_type: "normal".into(),
            tenko_method: "通常点呼".into(),
            status: "completed".into(),
            identity_verified_at: None,
            identity_face_photo_url: None,
            measurement_id: Some(Uuid::nil()),
            alcohol_result: Some("normal".into()),
            alcohol_value: Some(0.0),
            alcohol_tested_at: Some(at),
            alcohol_face_photo_url: None,
            temperature: Some(36.5),
            systolic: Some(120),
            diastolic: Some(80),
            pulse: Some(64),
            medical_measured_at: None,
            medical_manual_input: None,
            instruction_confirmed_at: None,
            report_vehicle_road_status: None,
            report_driver_alternation: None,
            report_no_report: None,
            report_vehicle_road_audio_url: None,
            report_driver_alternation_audio_url: None,
            report_submitted_at: None,
            location: None,
            responsible_manager_name: None,
            cancel_reason: None,
            interrupted_at: None,
            resumed_at: None,
            resume_reason: None,
            resumed_by_user_id: None,
            self_declaration: None,
            safety_judgment: None,
            daily_inspection: None,
            carrying_items_checked: None,
            started_at: Some(at),
            completed_at: Some(at),
            carins_cert_no: None,
            carins_vehicle_id: None,
            carins_expires_on: NaiveDate::from_ymd_opt(2030, 12, 31),
            carins_matched_by: Some("cert_no".into()),
            escalated_to_remote_at: None,
            remote_escalation_reason: None,
            manager_judgment: None,
            manager_judgment_reason: None,
            manager_judgment_by: None,
            manager_judgment_method: None,
            identity_method: None,
            created_at: at,
            updated_at: at,
            vehicle_number: None,
            vehicle_number_source: None,
            resumed_by_name: None,
            alternative_measure: None,
            resume_identity_method: None,
            medical_skipped: None,
            interrupt_closed_at: None,
            interrupt_closed_by_user_id: None,
            interrupt_closed_by_name: None,
            interrupt_close_reason: None,
            vehicle_number_typed: None,
            instruction: None,
        }
    }

    #[test]
    fn record_view_drops_only_a_copied_manager_resume() {
        let at = sample_session().started_at;
        let mut s = sample_session();
        // 再開の無い点呼・運行管理者が再開した点呼 (本人確認の方法なし) はそのまま
        assert_eq!(record_view(&s), None);
        s.resumed_at = at;
        s.resume_reason = Some("理由".into());
        s.resumed_by_user_id = Some(Uuid::nil());
        s.resumed_by_name = Some("運行 太郎".into());
        assert_eq!(record_view(&s), None);
        // 子の点呼 (親の再開を写し、本人確認の方法がある) は再開の 4 欄だけ空に
        s.resume_identity_method = Some("vein".into());
        let v = record_view(&s).unwrap();
        assert_eq!(
            (
                v.resumed_at,
                v.resume_reason.clone(),
                v.resumed_by_user_id,
                v.resumed_by_name.clone()
            ),
            (None, None, None, None)
        );
        assert_eq!(v.resume_identity_method.as_deref(), Some("vein"));
        let mut back = v;
        back.resumed_at = s.resumed_at;
        back.resume_reason = s.resume_reason.clone();
        back.resumed_by_user_id = s.resumed_by_user_id;
        back.resumed_by_name = s.resumed_by_name.clone();
        assert_eq!(back, s);
    }

    #[test]
    fn record_payload_hashes_the_sorted_json() {
        let (data, hash) = record_payload(&sample_session());
        let text = data.to_string();
        // key の昇順 (serde_json の Map = BTreeMap。preserve_order を付けていない)
        assert!(text.starts_with(r#"{"alcohol_face_photo_url":null,"alcohol_result":"normal","#));
        assert!(text.contains(r#""carins_expires_on":"2030-12-31""#));
        assert!(text.contains(r#""started_at":"2026-09-12T01:00:00Z""#));
        assert_eq!(hash, format!("{:x}", Sha256::digest(text.as_bytes())));
        assert_eq!(hash.len(), 64);
    }
}
