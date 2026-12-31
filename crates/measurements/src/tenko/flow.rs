//! 自動点呼・遠隔点呼の段 (Refs ippoan/rust-alc-api#680。ippoan/alc-tenko-worker の `sessions.rs` から移した。元は rust の
//! `alc_tenko::tenko_sessions`・repo/tenko_sessions.rs の写し)。path・method・JSON の形・status は今までと同じ
//! (alc-app のキオスク・管理画面・運行管理者席がそのまま使う)。
//!
//! - `GET /tenko/sessions` (`?employee_id=&status=&tenko_type=&tenko_method=&judgment_pending=&date_from=&date_to=&page=&per_page=`)・
//!   `GET /tenko/sessions/{id}` — 一覧 (作成の新しい順) と 1 件
//! - `POST /tenko/sessions/start` (201) — 開始。**点呼の方法は本文の `tenko_method` で明示する。予定の有無から推し量らない
//!   (ユーザー決定 2026-12-16。Refs yhonda-ohishi-alc/alc-app#676)**: `自動点呼` は予定を消費して始め (予定なしは 409
//!   `schedule_required`)、`遠隔点呼` は予定を結ばない (予定が来たら 400 `schedule_not_allowed_for_remote`)。方法なし (古い画面) は
//!   予定ありなら自動点呼、予定なしは 409 `schedule_required` (遠隔点呼にしない)。判定は [`start_method`]
//! - 段: `PUT …/medical`・`…/self-declaration` (安全判定を続けて行う)・`…/daily-inspection`・`…/carrying-items`・
//!   `…/instruction-confirm`・`…/report`・`…/escalate-remote`、`POST …/cancel`・`…/interrupt`・`…/resume`・`…/self-resume`
//! - `POST …/close-interrupted` — 中断した点呼を「中断」のまま確定して運行管理者の確認待ちから外す (alc-migrations 262。
//!   status は `interrupted` のまま、時刻・終えた人・理由を書く。再開済み・子の点呼あり・終了済みは 400 `session_not_closable`。
//!   終了後は `resume`・`self-resume` を受けない。認可と氏名の決め方は `resume` と同じ ([`manager_name`]) だが、氏名は必須に
//!   しない (席の鍵で無ければ NULL。ユーザー決定 2026-12-15))
//! - アルコールの段は [`super::alcohol`]、運行管理者の判定は [`super::judgment`]
//! - 自己点検表の不足を埋める口と規則 (alc-migrations 204): `PUT …/vehicle` (車両番号。車検証の登録番号 / 予定 / 手入力)、
//!   測定の有効時間 (社員の基準値。`PUT …/medical` は過ぎた測定を 400 `measurement_expired`、再開・自己再開・アルコールの段の
//!   直前へ進める段は未測定のアルコールで有効時間を過ぎていれば `medical_pending` へ戻す)、`resume` は再開した運行管理者の氏名 (`resumed_by_name`)、`cancel` は代替措置
//! - 中断の再開は**中断した点呼 (親) に結ぶ新しい点呼 (子)** (alc-migrations 259 `parent_session_id`。ユーザー決定 2026-12-15。
//!   Refs alc-app#676): `resume` (運行管理者) は親を `interrupted` のまま再開の欄だけ書く。`self-resume` (キオスク、本人確認つき) は
//!   運行管理者が再開した親 1 件に子を 1 件作り ([`ChildSession`])、子は中断した段 ([`child_start`]) から始めて前の段の結果を写す
//!   (運転者が自分で止めた点呼は 400 `manager_resume_required`)。親の点呼と測定は変えない。手動の中断も点呼の記録を書いて閉じる。
//!   一覧と 1 件取得は `parent_session_id`・`child_session_id` を足す (`TenkoSession` には足さない)
//! - 乗務員のやり直し (理由が `乗務員が最初からやり直した`) の取消は、予定を未消費に戻す (同じ予定でやり直せるように。
//!   それ以外の理由の取消は予定を消費したまま)
//! - 再開 (`resume`・`self-resume`) のたびに `tenko_resume_events` (alc-migrations 255) へ 1 行 (同じ transaction。書けなければ
//!   再開ごと失敗。`resume_to` は有効時間切れで戻した後の、応答で返す status)
//! - 血圧は測定台で測る: `PUT …/medical` は本文に血圧が無ければ、血圧の有効時間内の最新の血圧を点呼の測定に写す。無ければ
//!   自動点呼は遠隔点呼として続ける (dev 端末は切り替えない)。結んだ血圧か体温が平時の値 (基準値) の許容幅を超えた自動点呼は
//!   **中断する** (安全判定の中断と同じ書き方・`tenko_interrupted`。dev 端末でも)。中断の後はキオスクが 2 択を出す:
//!   「遠隔点呼へ移行」= `PUT …/escalate-remote` で同じ transaction のうちに自己申告の段へ戻して遠隔点呼へ切り替え、
//!   `tenko_escalated` を渡す (再開の記録も 1 行) / 「中断」= 運行管理者の再開 (`resume`) を待ち、**自動点呼のまま**の子の点呼で
//!   体温・血圧の測り直しから (また許容外なら中断)。遠隔点呼へ移行した後の安全判定は体温・血圧では中断しない。企業設定
//!   `tenko_settings.vitals_out_of_range_action` (alc-migrations 260。[`VitalsOutOfRangeAction`]。行が無ければ `interrupt`) が
//!   `auto_remote` のテナントは中断せず、医療の段でそのまま遠隔点呼へ切り替えて `tenko_escalated` を渡す (ユーザー決定 2026-12-14)。
//!   `interrupt` と `cancel` はサーバーでは同じ中断で、`cancel` は中断と同時に「中断で終了」(`interrupt_closed_at`) も入れる
//!   (運行管理者の確認待ちの枠に出さない。ユーザー決定 2026-12-15。Refs alc-app#676)。そのとき業務前 二十 タの理由・代替措置
//!   (企業設定 `vitals_cancel_reason`・`vitals_cancel_alternative_measure`。空なら既定文 [`vitals_cancel_texts`]) と終了者
//!   (点呼の責任者) も同じ UPDATE で書く。運行管理者の「中断で終了」(`close-interrupted`) は理由・代替措置・氏名が必須で、
//!   点呼の記録を 1 行追記する
//!   `GET /tenko/sessions/{id}` は業務前の `medical_pending` のときだけ、結ぶ予定の血圧 `stand_bp` ([`StandBpPreview`] か null) と
//!   体温の基準値 `temperature_baseline` ([`TemperatureBaseline`] か null) を足して返す
//! - 有効時間は体温と血圧で別 (alc-migrations 222): 体温は `measurement_validity_minutes` (分、既定 30)、血圧は
//!   `bp_validity_minutes` (NULL = 当日中 = 日本時間の同じ日付。[`BpValidity`])。時刻も別々に持つ: 体温は測定の
//!   `medical_measured_at`、写した血圧は `bp_measured_at` (古い行は NULL で `medical_measured_at` に落とす)
//! - 取り消し・中断・再開は運行管理者の鍵でも送れる (運行管理者の点呼の一覧から)。本番の席の鍵もどの点呼方法
//!   (遠隔・自動・通常・IT点呼) でも送れる (2026-12-14 ユーザー決定。範囲を絞るのは判定だけ: [`prod_manager_key`])。
//!   再開は管理者ログインか運行管理者の鍵だけ (キオスクの鍵は 401)
//!
//! 点呼が閉じた段 (完了・中止・中断) では、点呼の記録 (`tenko_records`、不変) を書く ([`close_with_record`]。書けなければ
//! 段の更新ごと戻して閉じず、機器故障を残して 500)。**遠隔点呼は乗務員の側が終わっても閉じない**: 指示の確認・運行報告の
//! 最後の段で判定待ち (`judgment_pending`) にし、記録は運行管理者の判定 ([`super::judgment`]) で書く (判定が記録の hash に入る)。
//!
//! webhook (アルコール検知・運行報告・安全判定の中断・日常点検 NG・手動の中断) は、口の中では送らずに
//! [`PendingFire`] を応答の extension に入れる。worker が応答を返した後に ippoan/alc-tenko-worker へ渡す。
//! **dev端末の要求では渡さない**。
//!
//! rust との違い (alc-tenko-worker の時から):
//! - 口ごとの読み書きを 1 つの transaction にした (rust は文ごとに接続を取り、途中で失敗すると半端な状態が残った)
//! - SQL に tenant_id を明示した (社員の名前・予定の指示・携行品の名前は rust では RLS 任せだった)
//! - 一覧の絞り込みは文を組み立てず、`($n IS NULL OR ...)` の 1 文にした
//! - ログは固定の語だけ (段の名前と kind)。時刻は要求の時計 (`AppState::now`) から取る

use alc_core_wasm::api_error::{bad_request, not_found, ApiError};
use alc_core_wasm::{AuthUser, DeviceDevSlot, TenantId};
use alc_worker_db::{PgClient, TenantTx, TxOutput};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use const_format::concatcp;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Error, Row};
use uuid::Uuid;

use super::events::{cancelled, on_close, safety_judgment_fail, Mail, TENKO_INTERRUPTED};
use super::fire::{Event, PendingFire};
use super::normal::{pending_event, REMOTE_TENKO_PENDING, TENKO_METHOD_IT, TENKO_METHOD_NORMAL};
use super::phase::{phase, TenkoPhase};
use super::record::{
    close_with_record, employee_name, write_record, RecordFailed, TenkoSession,
    INSPECTION_ABORT_REASON, MEASUREMENT_JOIN, RETURNING_SESSION, SESSION_COLUMNS, WITHDRAWN,
};
use crate::bp::jst;
use crate::carins::{lookup_expiry, CarinsLookup};
use crate::measurements::{device_id_from, DEFAULT_PAGE, DEFAULT_PER_PAGE, MAX_PER_PAGE};
use crate::{set_device_dev, AppState};

/// 型付きの文の値と型
pub type Arg<'a> = (&'a (dyn ToSql + Sync), Type);

/// escalate-remote の理由の上限 (rust と同じ。超えたら切り詰めずに 400)
pub const MAX_ESCALATE_REASON_LEN: usize = 200;

/// 判定待ち (遠隔点呼・IT点呼の乗務員の側が終わった状態。alc-migrations 195)
pub const JUDGMENT_PENDING: &str = "judgment_pending";

/// 点呼の方法。開始の本文 `tenko_method` で明示する (予定の有無から推し量らない。ユーザー決定 2026-12-16。[`start_method`])
pub const AUTO: &str = "自動点呼";
pub const REMOTE: &str = "遠隔点呼";

/// 遠隔点呼で始める業務前の点呼の指示事項の既定の文 (点呼受付に共通の文も乗務員ごとの文も無いとき。Refs ippoan/alc-app#1317)。
/// alc-app の `web/app/utils/remote-instruction.ts` と同じ文にする (点呼受付が「未登録のときの文」として見せる)
pub const REMOTE_INSTRUCTION_DEFAULT: &str =
    "安全運転でお願いします。体調や車両に異常を感じたら、すぐに運行管理者へ連絡してください。";

/// 有効な測定台の血圧が無い自動点呼を遠隔点呼へ切り替えた理由 (`remote_escalation_reason`)
pub const STAND_BP_MISSING_REASON: &str = "測定台の血圧が無い (または有効時間を過ぎた)";

/// 結んだ血圧が平時の値 (基準値) の許容幅を超えて中断した自動点呼を、乗務員の「遠隔点呼へ移行」(または企業オプションの直行) で遠隔点呼へ切り替えた理由
/// (`remote_escalation_reason`。中断の webhook `tenko_interrupted` の `data.reason` にも入れる)
pub const BP_OVER_TOLERANCE_REASON: &str = "血圧が平時の値の許容幅を超えている";

/// 体温が平時の値 (基準値) の許容幅を超えて中断した自動点呼を、遠隔点呼へ切り替えた理由 (同上)。
/// 血圧も外れていれば [`BP_OVER_TOLERANCE_REASON`] を使う
pub const TEMPERATURE_OVER_TOLERANCE_REASON: &str = "体温が平時の値の許容幅を超えている";

/// 体温・血圧の許容外で遠隔点呼へ切り替えたとき (企業オプションの直行・中断からの「遠隔点呼へ移行」) に渡す webhook の種類
/// (受け手は ippoan/alc-tenko-worker)
pub const ESCALATED_EVENT: &str = "tenko_escalated";

/// 体温・血圧の許容外の中断から乗務員が「遠隔点呼へ移行」を選んだときの再開の記録 (`tenko_resume_events`) の理由と、
/// 再開した人の欄に入れる語 (運行管理者の再開と見分ける。kind は `self`・本人確認の方法は無し)
pub const DRIVER_ESCALATE_REASON: &str = "乗務員が遠隔点呼へ移行を選択";
pub const DRIVER_ESCALATE_BY_NAME: &str = "乗務員 (遠隔点呼へ移行を選択)";

/// 安全判定の項目のうち、体温・血圧のもの (許容外の中断の印。再開で遠隔点呼へ切り替えた点呼では中断の理由にしない)
pub const VITAL_ITEMS: [&str; 3] = ["systolic", "diastolic", "temperature"];

/// 乗務員がキオスクの「最初からやり直す」で取り消した点呼の取消理由。この理由の取消だけ予定を未消費に戻す
/// ([`sql::RELEASE_SCHEDULE`])。
///
/// 根拠: 国土交通省「業務前自動点呼機器及び業務後自動点呼機器の要件 よくある質問とその回答（FAQ）」
/// <https://www.mlit.go.jp/jidosha/content/001914318.pdf> p.11 の Q「自動点呼機器の判断以外（例：運転者自身の意思）に
/// 基づいて点呼を『中断』した場合、その時点から『再開』できますか。（2025/10/6 更新）」。回答の要点:
/// - その時点から再開はできず、点呼を初めからやり直す (だから同じ予定でやり直せるよう、予定を未消費に戻す)
/// - やり直した点呼の記録は、やり直す前の点呼の記録に上書きして問題ない
/// - ただし、やり直す前の点呼が自動点呼機器の判断 (体温・血圧の異常値、疾病・疲労・睡眠不足などの報告) や
///   機器の故障・不具合で中断されていた場合は別途記録する (だから中断した親の点呼は消さずに残す)
///
/// alc-app の `web/app/components/TenkoKiosk.vue:461` の `RESTART_CANCEL_REASON` と
/// それを固定するテスト `web/tests/components/TenkoKiosk.test.ts:918` と同じ文字列 (変えるなら 3 か所とも)
pub const RESTART_CANCEL_REASON: &str = "乗務員が最初からやり直した";

/// 業務前の自動点呼に必要な血圧の記録の日数 (東京の日付の異なり数)。満たないと遠隔点呼へ切り替える
pub const BP_HISTORY_DAYS_REQUIRED: i64 = 10;

// --- 行と本文 (rust の alc_tenko::models の写し。JSON の形は同じ) ---

/// rust の `StartTenkoSession`
#[derive(Debug, Clone, Deserialize)]
pub struct StartSession {
    pub schedule_id: Option<Uuid>,
    pub tenko_type: Option<String>,
    pub employee_id: Uuid,
    pub identity_face_photo_url: Option<String>,
    pub location: Option<String>,
    /// 開始の前に行った本人確認の方法 (`vein` / `face`。それ以外・無しは NULL で記録する)
    #[serde(default)]
    pub identity_method: Option<String>,
    /// 点呼の方法 (`自動点呼` / `遠隔点呼`。無しは古い画面)。予定の有無から推し量らず、これで決める ([`start_method`])。
    /// 開発用の端末だけは予定なしの `自動点呼` を受け、その場で開発用の予定を作る ([`dev_auto_schedule`])
    #[serde(default)]
    pub tenko_method: Option<String>,
}

/// rust の `SubmitMedicalData` (`device_id` は rust でも読むだけで使わない)
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitMedical {
    pub temperature: Option<f64>,
    pub systolic: Option<i32>,
    pub diastolic: Option<i32>,
    pub pulse: Option<i32>,
    pub medical_measured_at: Option<DateTime<Utc>>,
    pub medical_manual_input: Option<bool>,
    #[serde(default)]
    pub device_id: Option<Uuid>,
}

/// rust の `SubmitOperationReport` (音声は alc-measurements-worker が置いた URL の文字列だけを受ける)
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitReport {
    pub vehicle_road_status: String,
    pub driver_alternation: String,
    pub vehicle_road_audio_url: Option<String>,
    pub driver_alternation_audio_url: Option<String>,
}

/// rust の `InterruptSession`
#[derive(Debug, Clone, Deserialize)]
pub struct Reason {
    #[serde(default)]
    pub reason: Option<String>,
}

/// rust の `CancelTenkoSession` + 代替措置 (自己点検表 業務前 二十 タ。運行に従事できない場合の措置)
#[derive(Debug, Clone, Deserialize)]
pub struct Cancel {
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub alternative_measure: Option<String>,
}

/// rust の `ResumeSession` + 再開を判断した運行管理者の氏名 (業務前 二十 ヨ。`self-resume` は読むだけで使わない)
/// + 自己再開の本人確認 (業務前 十三。`self-resume` だけが読む)
#[derive(Debug, Clone, Deserialize)]
pub struct Resume {
    pub reason: String,
    #[serde(default)]
    pub resumed_by_name: Option<String>,
    #[serde(default)]
    pub identity: Option<ResumeIdentity>,
    /// 自己再開の本人確認のとき端末のカメラで撮った顔写真 (撮れなければ無し。本人確認の記録に残す)
    #[serde(default)]
    pub identity_face_photo_url: Option<String>,
}

/// `POST …/close-interrupted` の本文 (alc-migrations 262)。従事できないと判断した理由・代替措置の内容・終えた運行管理者の
/// 氏名は 3 つとも必須 (業務前 二十 タ。空・空白だけは無いものとして 400。画面は入力欄で受けて送る)
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CloseInterrupted {
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub alternative_measure: Option<String>,
    #[serde(default)]
    pub closed_by_name: Option<String>,
}

/// キオスクが自己再開の前に行った本人確認: 照合で決まった社員と方法 (`vein` / `face`)
#[derive(Debug, Clone, Deserialize)]
pub struct ResumeIdentity {
    pub employee_id: Uuid,
    pub method: String,
}

/// 自己再開の本人確認として受ける方法 (`tenko_sessions.resume_identity_method` の CHECK と同じ。migration 209)
pub const RESUME_IDENTITY_METHODS: [&str; 2] = ["vein", "face"];

/// `PUT …/vehicle` の本文 (業務前 二十 ハ)。`carins_cert_no` と `vehicle_number` のどちらも無ければ 400
#[derive(Debug, Clone, Deserialize)]
pub struct SetVehicle {
    #[serde(default)]
    pub carins_cert_no: Option<String>,
    #[serde(default)]
    pub vehicle_number: Option<String>,
    /// 乗務員が入力欄に打った値 (任意。trim、空白だけは無し)。キオスクは候補の車番で登録するときも打った値を送る。
    /// 登録の判定には使わない (これだけでは 400)。列 `vehicle_number_typed` に毎回上書きで残す (alc-migrations 267)
    #[serde(default)]
    pub vehicle_number_typed: Option<String>,
}

/// rust の `EscalateToRemote`
#[derive(Debug, Clone, Deserialize)]
pub struct Escalate {
    pub reason: String,
}

/// rust の `SubmitSelfDeclaration`
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitSelfDeclaration {
    pub illness: bool,
    pub fatigue: bool,
    pub sleep_deprivation: bool,
}

/// rust の `SelfDeclaration` (セッションの `self_declaration` の JSON)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelfDeclaration {
    pub illness: bool,
    pub fatigue: bool,
    pub sleep_deprivation: bool,
    pub declared_at: DateTime<Utc>,
}

/// rust の `SafetyJudgment`
#[derive(Debug, Clone, Serialize)]
pub struct SafetyJudgment {
    pub status: String,
    pub failed_items: Vec<String>,
    pub judged_at: DateTime<Utc>,
    pub medical_diffs: Option<MedicalDiffs>,
}

impl SafetyJudgment {
    /// 体温・血圧の項目 ([`VITAL_ITEMS`]) を除いて status を決め直す (差 `medical_diffs` は残す)。
    /// 許容外で中断し再開で遠隔点呼へ切り替えた点呼は、運行管理者が確かめ済みで通話でも確かめるので体温・血圧では中断しない
    pub fn excuse_vitals(&mut self) {
        self.failed_items
            .retain(|i| !VITAL_ITEMS.contains(&i.as_str()));
        self.status = judgment_status(&self.failed_items).to_owned();
    }
}

/// 引っかかった項目が無ければ pass
fn judgment_status(failed_items: &[String]) -> &'static str {
    if failed_items.is_empty() {
        "pass"
    } else {
        "fail"
    }
}

/// rust の `MedicalDiffs`
#[derive(Debug, Clone, Default, Serialize)]
pub struct MedicalDiffs {
    pub systolic_diff: Option<i32>,
    pub diastolic_diff: Option<i32>,
    pub temperature_diff: Option<f64>,
}

/// rust の `SubmitDailyInspection`
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitDailyInspection {
    pub brakes: String,
    pub tires: String,
    pub lights: String,
    pub steering: String,
    pub wipers: String,
    pub mirrors: String,
    pub horn: String,
    pub seatbelts: String,
}

/// rust の `CarryingItemCheck`
#[derive(Debug, Clone, Deserialize)]
pub struct CarryingItemCheck {
    pub item_id: Uuid,
    pub checked: bool,
}

/// rust の `SubmitCarryingItemChecks`
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitCarryingItems {
    pub checks: Vec<CarryingItemCheck>,
}

/// rust の `TenkoSessionFilter`
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SessionFilter {
    pub employee_id: Option<Uuid>,
    pub status: Option<String>,
    pub tenko_type: Option<String>,
    pub tenko_method: Option<String>,
    pub judgment_pending: Option<bool>,
    pub date_from: Option<DateTime<Utc>>,
    pub date_to: Option<DateTime<Utc>>,
    /// 測定の端末 (`measurements.device_id`) で絞る
    pub device_id: Option<String>,
    /// 営業所に所属する端末 (`tenko_office_devices`) の測定で絞る (1 台が複数の営業所に所属できる)
    pub office_id: Option<Uuid>,
    /// 段階で絞る (カンマ区切りで複数。[`super::phase::parse_filter`]。知らない名前は 400)
    pub phase: Option<String>,
    pub page: Option<i64>,
    pub per_page: Option<i64>,
}

/// 一覧の 1 件: セッションと、その測定の端末 (`measurements.device_id`。測定が無い・端末が無ければ null) と
/// 点呼に写した測定台の血圧の時刻 (`measurements.bp_measured_at`。点呼の場で測った・測定が無い・古い行は null)
#[derive(Debug, Serialize)]
pub struct ListedSession {
    #[serde(flatten)]
    pub session: TenkoSession,
    pub device_id: Option<String>,
    pub bp_measured_at: Option<DateTime<Utc>>,
    /// この点呼が続きとして結ぶ中断した点呼 (親。alc-migrations 259。無ければ null)
    pub parent_session_id: Option<Uuid>,
    /// この点呼の続きの点呼 (子。無ければ null)
    pub child_session_id: Option<Uuid>,
    /// 中断した点呼の中断した段 (= 続きを始める段。[`interrupted_stage`])。`interrupted` でない・決まらなければ null
    pub interrupted_stage: Option<String>,
    /// 点呼の段階 ([`phase`]。Refs alc-app#676)
    pub phase: TenkoPhase,
}

impl TxOutput for ListedSession {}

/// 中断した点呼から作った子の点呼 (`self-resume` の応答)。`parent_session_id` は中断した点呼 (親)
#[derive(Debug, Serialize)]
pub struct ChildSession {
    #[serde(flatten)]
    pub session: TenkoSession,
    pub parent_session_id: Uuid,
}

/// rust の `TenkoSessionsResponse`
#[derive(Debug, Serialize)]
pub struct SessionsResponse {
    pub sessions: Vec<ListedSession>,
    pub total: i64,
    pub page: i64,
    pub per_page: i64,
}

pub mod sql {
    use super::*;

    /// $1 id / $2 tenant_id
    pub const GET: &str = concatcp!(
        "SELECT ",
        SESSION_COLUMNS,
        " FROM alc_api.tenko_sessions s",
        MEASUREMENT_JOIN,
        " WHERE s.id = $1 AND s.tenant_id = $2"
    );

    /// 段を進める前の 1 件 (同じ transaction の中で行を押さえる。押さえるのはセッションだけ — 外部結合の測定の側は
    /// `FOR UPDATE` を掛けられない)
    pub const GET_FOR_UPDATE: &str = concatcp!(GET, " FOR UPDATE OF s");

    /// 一覧の絞り込み。$1 tenant_id / $2 employee_id / $3 status / $4 tenko_type / $5 tenko_method /
    /// $6 judgment_pending (true のときだけ未判定に絞る。取消 ([`WITHDRAWN`]) は判定が付かないので外し、中止は残す) / $7 date_from / $8 date_to / $9 device_id /
    /// $10 office_id (その営業所に所属する端末の測定。1 台が複数の営業所に所属できるので IN で見る) /
    /// $11 段階の名前の配列 (NULL なら絞らない。[`super::super::phase::sql::PHASE`])。
    /// セッションの別名は `s`、測定は [`MEASUREMENT_JOIN`] の `m`
    pub const WHERE: &str = concatcp!(
        "s.tenant_id = $1 \
         AND ($2::uuid IS NULL OR s.employee_id = $2) \
         AND ($3::text IS NULL OR s.status = $3) \
         AND ($4::text IS NULL OR s.tenko_type = $4) \
         AND ($5::text IS NULL OR s.tenko_method = $5) \
         AND ($6::bool IS NOT TRUE OR (s.manager_judgment IS NULL AND NOT ",
        WITHDRAWN,
        ")) \
         AND ($7::timestamptz IS NULL OR s.started_at >= $7) \
         AND ($8::timestamptz IS NULL OR s.started_at <= $8) \
         AND ($9::text IS NULL OR m.device_id = $9) \
         AND ($10::uuid IS NULL OR m.device_id IN (SELECT d.device_id FROM alc_api.tenko_office_devices d \
             WHERE d.tenant_id = s.tenant_id AND d.office_id = $10)) \
         AND ($11::text[] IS NULL OR ",
        super::super::phase::sql::PHASE,
        " = ANY($11::text[]))"
    );

    pub const COUNT: &str = concatcp!(
        "SELECT COUNT(*) FROM alc_api.tenko_sessions s",
        MEASUREMENT_JOIN,
        " WHERE ",
        WHERE
    );

    /// $12 件数 / $13 飛ばす件数。最後の 2 列は測定の端末 ([`LIST_DEVICE_COL`]) と写した血圧の時刻 ([`LIST_BP_MEASURED_AT_COL`])
    pub const LIST: &str = concatcp!(
        "SELECT ",
        SESSION_COLUMNS,
        ", m.device_id, m.bp_measured_at, s.parent_session_id, ",
        CHILD_ID,
        " FROM alc_api.tenko_sessions s",
        MEASUREMENT_JOIN,
        " WHERE ",
        WHERE,
        " ORDER BY s.created_at DESC LIMIT $12 OFFSET $13"
    );

    /// [`LIST`] の端末の列の位置 ([`SESSION_COLUMNS`] の直後)
    pub const LIST_DEVICE_COL: usize = 65;

    /// [`LIST`] の写した血圧の時刻の列の位置 (端末の直後)
    pub const LIST_BP_MEASURED_AT_COL: usize = LIST_DEVICE_COL + 1;

    /// [`LIST`] の親の点呼の列の位置 (写した血圧の時刻の直後。続けて子の点呼)
    pub const LIST_PARENT_COL: usize = LIST_BP_MEASURED_AT_COL + 1;

    /// セッション `s` を親に持つ子の点呼の id (alc-migrations 259。親 1 件に子は 1 件まで。無ければ NULL)
    pub const CHILD_ID: &str = "(SELECT c.id FROM alc_api.tenko_sessions c \
         WHERE c.tenant_id = s.tenant_id AND c.parent_session_id = s.id)";

    /// 1 件取得の親と子の点呼 (alc-migrations 259)。$1 id / $2 tenant_id → (parent_session_id, child_session_id)
    pub const FAMILY: &str = concatcp!(
        "SELECT s.parent_session_id, ",
        CHILD_ID,
        " FROM alc_api.tenko_sessions s WHERE s.id = $1 AND s.tenant_id = $2"
    );

    /// 中断した点呼 (親) に結ぶ子の点呼を作る (alc-migrations 259)。乗務員・予定・種別・方法・場所・責任者・車両 (打った番号を含む)・車検証・
    /// 遠隔点呼への切り替えと、運行管理者の再開の欄は親から写す。本人確認は今回のもの。段より前の結果は印のときだけ写す。
    /// $1 status / $2 identity_face_photo_url / $3 本人確認の方法 (`resume_identity_method`) / $4 measurement_id /
    /// $5 自己申告と安全判定を写す / $6 日常点検を写す / $7 携行品を写す / $8 親の id / $9 tenant_id
    pub const CREATE_CHILD: &str = concatcp!(
        "WITH s AS (INSERT INTO alc_api.tenko_sessions (tenant_id, employee_id, schedule_id, tenko_type, tenko_method, \
             status, identity_verified_at, identity_face_photo_url, location, responsible_manager_name, started_at, \
             measurement_id, vehicle_number, vehicle_number_source, vehicle_number_typed, carins_cert_no, carins_vehicle_id, \
             carins_expires_on, carins_matched_by, escalated_to_remote_at, remote_escalation_reason, \
             self_declaration, safety_judgment, daily_inspection, carrying_items_checked, \
             resumed_at, resume_reason, resumed_by_user_id, resumed_by_name, resume_identity_method, parent_session_id, \
             instruction, instruction_once_ids) \
         SELECT p.tenant_id, p.employee_id, p.schedule_id, p.tenko_type, p.tenko_method, \
             $1, NOW(), $2, p.location, p.responsible_manager_name, NOW(), \
             $4, p.vehicle_number, p.vehicle_number_source, p.vehicle_number_typed, p.carins_cert_no, p.carins_vehicle_id, \
             p.carins_expires_on, p.carins_matched_by, p.escalated_to_remote_at, p.remote_escalation_reason, \
             CASE WHEN $5 THEN p.self_declaration END, CASE WHEN $5 THEN p.safety_judgment END, \
             CASE WHEN $6 THEN p.daily_inspection END, CASE WHEN $7 THEN p.carrying_items_checked END, \
             p.resumed_at, p.resume_reason, p.resumed_by_user_id, p.resumed_by_name, $3, p.id, p.instruction, p.instruction_once_ids \
         FROM alc_api.tenko_sessions p WHERE p.id = $8 AND p.tenant_id = $9",
        RETURNING_SESSION
    );

    /// 子の新しい測定へ、親の測定の体温・血圧・脈拍と時刻を写す (時刻も同じなので測定台の「2 回まで」の数は増えない)。
    /// $1 子の measurement_id / $2 親の measurement_id / $3 tenant_id
    pub const COPY_VITALS: &str = "UPDATE alc_api.measurements c SET temperature = p.temperature, \
             systolic = p.systolic, diastolic = p.diastolic, pulse = p.pulse, \
             medical_measured_at = p.medical_measured_at, medical_manual_input = p.medical_manual_input, \
             bp_measured_at = p.bp_measured_at, updated_at = NOW() \
         FROM alc_api.measurements p \
         WHERE c.id = $1 AND c.tenant_id = $3 AND p.id = $2 AND p.tenant_id = $3";

    /// 子へ親の携行品の確認を写す。$1 子の id / $2 親の id
    pub const COPY_CARRYING_CHECKS: &str = "INSERT INTO alc_api.tenko_carrying_item_checks \
             (session_id, item_id, item_name, checked, checked_at) \
         SELECT $1, item_id, item_name, checked, checked_at FROM alc_api.tenko_carrying_item_checks \
         WHERE session_id = $2";

    /// 未消費の予定。$1 id / $2 tenant_id → employee_id, tenko_type, responsible_manager_name, vehicle_number
    pub const SCHEDULE_UNCONSUMED: &str =
        "SELECT employee_id, tenko_type, responsible_manager_name, vehicle_number \
         FROM alc_api.tenko_schedules WHERE id = $1 AND tenant_id = $2 AND consumed = FALSE";

    /// 開発用の端末が予定なしで自動点呼を始めるときの予定 ([`super::dev_auto_schedule`])。
    /// `is_dev` は接続の `app.device_dev` から既定値で付く (本番の画面には出ない)。
    /// $1 tenant_id / $2 employee_id / $3 tenko_type → id
    pub const CREATE_DEV_SCHEDULE: &str = "INSERT INTO alc_api.tenko_schedules \
         (tenant_id, employee_id, tenko_type, responsible_manager_name, scheduled_at, instruction) \
         VALUES ($1, $2, $3, '開発用', NOW(), \
         CASE WHEN $3 = 'pre_operation' THEN '開発用の点呼 (予定なしで開始)' END) RETURNING id";

    /// 予定の消費。$1 id / $2 tenant_id。未消費の予定だけを消費する (0 行 = 開始が重なり、ほかの点呼が先に消費した。
    /// 呼び手は 409 にする。[`SCHEDULE_UNCONSUMED`] の読みと間が空くため)
    pub const CONSUME_SCHEDULE: &str =
        "UPDATE alc_api.tenko_schedules SET consumed = TRUE, updated_at = NOW() \
         WHERE id = $1 AND tenant_id = $2 AND consumed = FALSE";

    /// 乗務員のやり直しで取り消した点呼の予定を未消費に戻す。$1 session_id / $2 tenant_id
    /// (`tenko_sessions.schedule_id` は残るので、取り消した点呼と予定の結び付きは点呼の側に残る)。
    /// 予定の消費は今生きている点呼を指す (子の点呼を作ると [`MOVE_CONSUMED_BY`] で子へ付け替える) ので、
    /// 子のやり直しでも戻り、中断のまま残った親を取り消しても予定は動かない。戻す根拠 (国土交通省の自動点呼の FAQ。
    /// やり直しは初めから・前の記録は上書きしてよい) は [`super::RESTART_CANCEL_REASON`]
    pub const RELEASE_SCHEDULE: &str =
        "UPDATE alc_api.tenko_schedules SET consumed = FALSE, consumed_by_session_id = NULL, updated_at = NOW() \
         WHERE consumed_by_session_id = $1 AND tenant_id = $2";

    /// 中断した点呼 (親) の続きの子を作ったら、予定の消費を親から子へ付け替える ([`CREATE_CHILD`] と同じ transaction)。
    /// 予定を使っている点呼 = 今生きている点呼にそろえる。$1 子の id / $2 親の id / $3 tenant_id。
    /// 親の点呼は付け替えた後も中断のまま記録として残す (機器の判断で中断した前の点呼は別途記録が要る。
    /// 国土交通省の自動点呼の FAQ。[`super::RESTART_CANCEL_REASON`])
    pub const MOVE_CONSUMED_BY: &str =
        "UPDATE alc_api.tenko_schedules SET consumed_by_session_id = $1, updated_at = NOW() \
         WHERE tenant_id = $3 AND consumed_by_session_id = $2";

    /// $1 session_id / $2 schedule_id / $3 tenant_id
    /// 点呼の本人確認の記録 (alc-migrations 221。自己点検表 ト①)。監視カメラの切り出しの元にもなる。
    /// $1 tenant_id / $2 session_id / $3 employee_id / $4 phase (`start` / `resume`) / $5 方法 / $6 端末 / $7 顔写真
    pub const INSERT_IDENTITY_EVENT: &str = "INSERT INTO alc_api.tenko_identity_events \
         (tenant_id, session_id, employee_id, phase, method, device_id, face_photo_url) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)";

    /// 再開 1 回 = 1 行の記録 (alc-migrations 255。認定要件 12。追記だけの表)。`is_dev`・`created_at` は既定値に任せる。
    /// $1 tenant_id / $2 session_id / $3 kind (`manager` / `self`) / $4 reason / $5 再開した利用者 /
    /// $6 再開した運行管理者の氏名 / $7 本人確認の方法 / $8 再開後の status
    pub const INSERT_RESUME_EVENT: &str = "INSERT INTO alc_api.tenko_resume_events \
         (tenant_id, session_id, kind, reason, resumed_by_user_id, resumed_by_name, identity_method, resume_to) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";

    pub const SET_CONSUMED_BY: &str =
        "UPDATE alc_api.tenko_schedules SET consumed_by_session_id = $1 \
         WHERE id = $2 AND tenant_id = $3";

    /// 点呼の値の置き場の測定 (`POST /measurements/start` と同じ started の行)。$1 tenant_id / $2 employee_id /
    /// $3 device_id → id
    pub const START_MEASUREMENT: &str =
        "INSERT INTO alc_api.measurements (tenant_id, employee_id, status, device_id) \
         VALUES ($1, $2, 'started', $3) RETURNING id";

    /// 遠隔点呼で始める業務前の指示事項 (点呼受付の登録。alc-migrations 300) と、そのうち「1 回だけ」の登録の id。
    /// 全員に共通の文 → 乗務員ごとの文 (登録の順) を改行でつなぐ。どちらも無ければ NULL。「期間」は日本時間の今日で見る
    /// (両端を含む)。$1 tenant_id / $2 employee_id
    pub const REMOTE_INSTRUCTION: &str = "SELECT NULLIF(concat_ws(E'\n', \
             (SELECT NULLIF(btrim(t.remote_instruction), '') FROM alc_api.tenko_settings t WHERE t.tenant_id = $1), \
             string_agg(i.instruction, E'\n' ORDER BY i.created_at, i.id)), ''), \
             array_agg(i.id) FILTER (WHERE i.mode = 'once') \
         FROM alc_api.tenko_employee_instructions i \
         WHERE i.tenant_id = $1 AND i.employee_id = $2 AND i.used_at IS NULL \
           AND (i.mode <> 'period' OR (NOW() AT TIME ZONE 'Asia/Tokyo')::date BETWEEN i.starts_on AND i.ends_on)";

    /// $1 tenant_id / $2 employee_id / $3 schedule_id / $4 tenko_type / $5 tenko_method / $6 status /
    /// $7 identity_face_photo_url / $8 location / $9 responsible_manager_name / $10 measurement_id /
    /// $11 vehicle_number (予定の値) / $12 vehicle_number_source / $13 device_id (`X-Device-Id`) /
    /// $14 指示事項 (遠隔点呼の業務前だけ。[`REMOTE_INSTRUCTION`])・$15 そこに写した「1 回だけ」の登録の id。
    /// 点呼を受けた場所 (location): 端末が送ってきた値 (GPS など。空白だけは無いとみなす) を優先し、無ければ端末が
    /// 所属する営業所の「名称 (所在地)」([`super::super::record::sql::device_office_location`])。所属が無ければ NULL
    pub const CREATE: &str = concatcp!(
        "WITH s AS (INSERT INTO alc_api.tenko_sessions (tenant_id, employee_id, schedule_id, tenko_type, tenko_method, status, \
             identity_verified_at, identity_face_photo_url, location, responsible_manager_name, started_at, \
             measurement_id, vehicle_number, vehicle_number_source, instruction, instruction_once_ids) \
         VALUES ($1, $2, $3, $4, $5, $6, NOW(), $7, \
             CASE WHEN btrim($8) <> '' THEN $8 ELSE ",
        super::super::record::sql::device_office_location!("$1", "$13"),
        " END, \
             $9, NOW(), $10, $11, $12, \
             $14, $15)",
        RETURNING_SESSION
    );

    /// 以下の更新は $(最後の 2 つ) = id / tenant_id。行が無ければ 0 行 (rust は `fetch_one` で 500 だった。下の口は
    /// 直前に同じ transaction で読んでいるので起きない)。体温・血圧の段はセッションの段だけ進める (値は測定)
    pub const UPDATE_MEDICAL: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = 'self_declaration_pending', updated_at = NOW() \
         WHERE id = $1 AND tenant_id = $2",
        RETURNING_SESSION
    );

    /// 体温・血圧の段の値を値の置き場の測定に書く (来た値だけ変え、時刻は無ければ NOW())。セッションを更新する前に流し、
    /// セッションの応答は測定から読む)。`medical_measured_at` は体温の時刻、`bp_measured_at` は写した測定台の血圧の時刻
    /// (血圧をこの回に書くときだけ変える。本文の血圧なら NULL = 体温と同じ時刻)。$1 temperature / $2 systolic / $3 diastolic /
    /// $4 pulse / $5 medical_measured_at / $6 medical_manual_input / $7 measurement_id / $8 tenant_id / $9 bp_measured_at
    pub const MEDICAL_TO_MEASUREMENT: &str =
        "UPDATE alc_api.measurements SET temperature = COALESCE($1, temperature), systolic = COALESCE($2, systolic), \
             diastolic = COALESCE($3, diastolic), pulse = COALESCE($4, pulse), \
             medical_measured_at = COALESCE($5, NOW()), medical_manual_input = $6, \
             bp_measured_at = CASE WHEN $2::int IS NULL THEN bp_measured_at ELSE $9 END, updated_at = NOW() \
         WHERE id = $7 AND tenant_id = $8";

    /// 測定を持たないセッション (段階 2 より前に始まったもの) を測定に結ぶ。$1 measurement_id / $2 id / $3 tenant_id
    pub const SET_MEASUREMENT: &str = "UPDATE alc_api.tenko_sessions SET measurement_id = $1 \
         WHERE id = $2 AND tenant_id = $3 AND measurement_id IS NULL";

    /// $1 status (完了か判定待ち)。completed_at は完了のときだけ (判定待ちは判定で入る)
    pub const CONFIRM_INSTRUCTION: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = $1, instruction_confirmed_at = NOW(), \
             completed_at = CASE WHEN $1 = 'completed' THEN NOW() END, updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    pub const UPDATE_REPORT: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = $1, report_vehicle_road_status = $2, \
             report_driver_alternation = $3, report_vehicle_road_audio_url = $4, \
             report_driver_alternation_audio_url = $5, report_submitted_at = NOW(), completed_at = $6, updated_at = NOW() \
         WHERE id = $7 AND tenant_id = $8",
        RETURNING_SESSION
    );

    /// $1 reason / $2 alternative_measure (無ければ既存の値を保つ) / $3 id / $4 tenant_id。
    /// 終わった点呼と中断 (段階の A〜D は status が `interrupted`) は上書きしない (口の判定 [`super::cancel_handler`] と二重の守り。
    /// 当たらなければ 0 行)
    pub const CANCEL: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = 'cancelled', cancel_reason = $1, completed_at = NOW(), \
             alternative_measure = COALESCE($2, alternative_measure), updated_at = NOW() \
         WHERE id = $3 AND tenant_id = $4 AND status NOT IN ('completed', 'cancelled', 'interrupted')",
        RETURNING_SESSION
    );

    pub const UPDATE_SELF_DECLARATION: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET self_declaration = $1, updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    /// $1 status / $2 判定 / $3 中断の時刻 (中断しないなら NULL) / $4 id / $5 tenant_id /
    /// $6 中断と同時に「中断で終了」にする (企業設定 `cancel` の許容幅外。alc-migrations 262) / $7 その理由 / $8 その代替措置
    /// ($7・$8 は企業設定の文か既定文 ([`super::vitals_cancel_texts`])。$6 が false なら NULL を渡し、列は変えない)。
    /// 業務前 二十 タの記録は、点呼の記録がこの UPDATE の戻り値から作られるので同じ文で書く (別の UPDATE にすると記録に入らない)。
    /// ③ 中止で自動で終えた点呼の終了者は、その点呼の責任者 (`responsible_manager_name`)。自動点呼にも責任者が居る
    /// (ユーザー決定 2026-12-16。予定の無い点呼で責任者が NULL なら NULL のまま。固定文は使わない)
    pub const UPDATE_SAFETY_JUDGMENT: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = $1, safety_judgment = $2, \
             interrupted_at = COALESCE($3, interrupted_at), \
             interrupt_closed_at = CASE WHEN $6 THEN NOW() ELSE interrupt_closed_at END, \
             interrupt_close_reason = CASE WHEN $6 THEN $7 ELSE interrupt_close_reason END, \
             alternative_measure = CASE WHEN $6 THEN $8 ELSE alternative_measure END, \
             interrupt_closed_by_name = CASE WHEN $6 THEN responsible_manager_name ELSE interrupt_closed_by_name END, \
             updated_at = NOW() \
         WHERE id = $4 AND tenant_id = $5",
        RETURNING_SESSION
    );

    pub const UPDATE_DAILY_INSPECTION: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = $1, daily_inspection = $2, \
             cancel_reason = COALESCE($3, cancel_reason), completed_at = COALESCE($4, completed_at), updated_at = NOW() \
         WHERE id = $5 AND tenant_id = $6",
        RETURNING_SESSION
    );

    pub const UPDATE_CARRYING_ITEMS: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = 'identity_verified', carrying_items_checked = $1, \
             updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    pub const INTERRUPT: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = 'interrupted', interrupted_at = NOW(), \
             cancel_reason = COALESCE($1, cancel_reason), updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    /// 運行管理者の再開。中断した点呼 (親) は `interrupted` のまま、再開の欄だけ書く (続きは子の点呼。alc-migrations 259)。
    /// $1 reason / $2 再開した管理者の user_id / $3 再開した運行管理者の氏名 / $4 id / $5 tenant_id
    pub const RESUME: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET resumed_at = NOW(), resume_reason = $1, \
             resumed_by_user_id = $2, resumed_by_name = $3, resume_identity_method = NULL, updated_at = NOW() \
         WHERE id = $4 AND tenant_id = $5",
        RETURNING_SESSION
    );

    /// 中断した点呼を「中断で終了」にする (alc-migrations 262)。status は変えない (`interrupted` のまま)。
    /// $1 理由 / $2 終えた管理者の user_id / $3 終えた運行管理者の氏名 / $4 id / $5 tenant_id /
    /// $6 代替措置の内容 (業務前 二十 タ。無ければ既存の値を保つ。[`CANCEL`] と同じ)
    pub const CLOSE_INTERRUPTED: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET interrupt_closed_at = NOW(), interrupt_close_reason = $1, \
             interrupt_closed_by_user_id = $2, interrupt_closed_by_name = $3, \
             alternative_measure = COALESCE($6, alternative_measure), updated_at = NOW() \
         WHERE id = $4 AND tenant_id = $5",
        RETURNING_SESSION
    );

    /// 血圧の記録が足りない業務前の自動点呼を対面点呼 (`通常点呼`) へ切り替える。$1 理由 / $2 id / $3 tenant_id。
    /// 遠隔点呼ではないので `escalated_to_remote_at` は書かない。予定 (`schedule_id`) が付いたまま `通常点呼` なのが
    /// 切り替えの印 ([`is_in_person_switched`])。理由は `remote_escalation_reason` (理由の列はこれだけ)
    pub const SWITCH_IN_PERSON: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET tenko_method = '通常点呼', \
             remote_escalation_reason = $1, updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    /// 企業設定「許容幅外のときの動き」(alc-migrations 260) と、`cancel` で自動で中断で終了にするときの理由・代替措置
    /// (alc-migrations 265。NULL 可)。$1 tenant_id → 行が無ければ 0 行 (= `interrupt`)
    pub const VITALS_OUT_OF_RANGE_ACTION: &str =
        "SELECT vitals_out_of_range_action, vitals_cancel_reason, vitals_cancel_alternative_measure \
         FROM alc_api.tenko_settings WHERE tenant_id = $1";

    /// 体温・血圧の許容外で中断した点呼を、乗務員の「遠隔点呼へ移行」で自己申告の段へ戻す (続けて [`ESCALATE`])。
    /// $1 id / $2 tenant_id。段階が中断中 (A) の点呼だけ ([`super::super::phase::sql::PHASE`] と同じ見分け方。
    /// 中断で終了 (D)・子で続けた親 (C)・再開済み (B) は生き返らせない。口の判定と二重の守り。当たらなければ 0 行)
    pub const REOPEN_FOR_REMOTE: &str = concatcp!(
        "UPDATE alc_api.tenko_sessions s \
         SET status = 'self_declaration_pending', updated_at = NOW() \
         WHERE s.id = $1 AND s.tenant_id = $2 AND ",
        super::super::phase::sql::PHASE,
        " = 'interrupted'"
    );

    pub const ESCALATE: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET tenko_method = '遠隔点呼', escalated_to_remote_at = NOW(), \
             remote_escalation_reason = $1, updated_at = NOW() \
         WHERE id = $2 AND tenant_id = $3",
        RETURNING_SESSION
    );

    /// 血圧の記録がある日数 (東京の日付で数え、同じ日の複数件は 1 日)。$1 tenant_id / $2 employee_id → 日数。
    /// dev 軸は RLS が他の問い合わせと同じく効かせる
    pub const BP_HISTORY_DAYS: &str = "SELECT COUNT(DISTINCT ((COALESCE(m.bp_measured_at, m.medical_measured_at, m.measured_at) \
         AT TIME ZONE 'Asia/Tokyo')::date)) FROM alc_api.measurements m \
         WHERE m.tenant_id = $1 AND m.employee_id = $2 AND m.systolic IS NOT NULL AND m.diastolic IS NOT NULL";

    /// 乗務員の最新の血圧 (測定台で測った測定。点呼の測定に写した値も同じ値と時刻なので区別しない)。
    /// 運行管理者が「本人の測定ではない」として外した血圧 (alc-migrations 219) は使わない。
    /// $1 tenant_id / $2 employee_id → systolic / diastolic / pulse / 測定の時刻
    pub const LATEST_BP: &str = "SELECT m.systolic, m.diastolic, m.pulse, \
             COALESCE(m.bp_measured_at, m.medical_measured_at, m.measured_at) AS at FROM alc_api.measurements m \
         WHERE m.tenant_id = $1 AND m.employee_id = $2 AND m.systolic IS NOT NULL AND m.diastolic IS NOT NULL \
           AND m.bp_excluded_at IS NULL \
         ORDER BY at DESC LIMIT 1";

    /// $1 tenant_id / $2 employee_id
    pub const BASELINE: &str = concatcp!(
        "SELECT ",
        BASELINE_COLUMNS,
        " FROM alc_api.employee_health_baselines WHERE tenant_id = $1 AND employee_id = $2"
    );

    /// 測定の有効時間 (業務前 八)。列は (体温の分, 血圧の分 (NULL = 当日中。alc-migrations 222))。$1 tenant_id / $2 employee_id。
    /// 行が無ければ体温は [`DEFAULT_VALIDITY_MINUTES`]・血圧は当日中
    pub const VALIDITY: &str =
        "SELECT measurement_validity_minutes, bp_validity_minutes FROM alc_api.employee_health_baselines \
         WHERE tenant_id = $1 AND employee_id = $2";

    /// 点呼の測定の血圧の時刻 (写した測定台の血圧の時刻。無ければ体温と同じ時刻)。$1 measurement_id / $2 tenant_id
    pub const BP_MEASURED_AT: &str =
        "SELECT COALESCE(bp_measured_at, medical_measured_at) FROM alc_api.measurements \
         WHERE id = $1 AND tenant_id = $2";

    /// 点呼に写した測定台の血圧の時刻そのもの (点呼の場で測った・古い行は NULL。[`BP_MEASURED_AT`] と違い体温の時刻に
    /// 落とさない — 画面が NULL を「点呼時に測定」と読む)。$1 measurement_id / $2 tenant_id
    pub const STAND_BP_MEASURED_AT: &str =
        "SELECT bp_measured_at FROM alc_api.measurements WHERE id = $1 AND tenant_id = $2";

    /// 有効時間を過ぎた体温・血圧を測り直させる。$1 id / $2 tenant_id
    pub const BACK_TO_MEDICAL: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET status = 'medical_pending', updated_at = NOW() \
         WHERE id = $1 AND tenant_id = $2",
        RETURNING_SESSION
    );

    /// 予定の車両番号。$1 schedule_id / $2 tenant_id
    pub const SCHEDULE_VEHICLE: &str =
        "SELECT vehicle_number FROM alc_api.tenko_schedules WHERE id = $1 AND tenant_id = $2";

    /// 車両番号の記録。$1 vehicle_number / $2 source / $3 carins_cert_no / $4 carins_expires_on / $5 carins_matched_by
    /// ($3〜$5 は車検証に一致したときだけ値を入れ、無ければ既存の値を保つ) / $6 id / $7 tenant_id /
    /// $8 乗務員が打った値 (毎回上書き。NULL なら NULL に戻す — 記録が最後に登録した車両と食い違わないため)
    pub const SET_VEHICLE: &str = concatcp!(
        "WITH s AS (UPDATE alc_api.tenko_sessions SET vehicle_number = $1, vehicle_number_source = $2, \
             carins_cert_no = COALESCE($3, carins_cert_no), carins_expires_on = COALESCE($4, carins_expires_on), \
             carins_matched_by = COALESCE($5, carins_matched_by), vehicle_number_typed = $8, updated_at = NOW() \
         WHERE id = $6 AND tenant_id = $7",
        RETURNING_SESSION
    );

    /// 携行品のマスタの件数。$1 tenant_id
    pub const COUNT_CARRYING_ITEMS: &str =
        "SELECT COUNT(*)::BIGINT FROM alc_api.carrying_items WHERE tenant_id = $1";

    /// 携行品の名前。$1 item_id / $2 tenant_id
    pub const CARRYING_ITEM_NAME: &str =
        "SELECT item_name FROM alc_api.carrying_items WHERE id = $1 AND tenant_id = $2";

    /// $1 session_id / $2 item_id / $3 item_name / $4 checked / $5 checked_at
    pub const UPSERT_CARRYING_CHECK: &str = "INSERT INTO alc_api.tenko_carrying_item_checks \
             (session_id, item_id, item_name, checked, checked_at) VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (session_id, item_id) DO UPDATE SET checked = EXCLUDED.checked, checked_at = EXCLUDED.checked_at";
}

// --- 健康の基準値とページ (alc-tenko-worker の models の写しのうち、段が使う分だけ) ---

/// 健康の基準値 (`employee_health_baselines`) のうち、安全判定が使う欄
#[derive(Debug, Clone, PartialEq)]
pub struct EmployeeHealthBaseline {
    pub baseline_systolic: i32,
    pub baseline_diastolic: i32,
    pub baseline_temperature: f64,
    pub systolic_tolerance: i32,
    pub diastolic_tolerance: i32,
    pub temperature_tolerance: f64,
}

/// [`EmployeeHealthBaseline`] の欄の順
pub const BASELINE_COLUMNS: &str = "baseline_systolic, baseline_diastolic, baseline_temperature, \
     systolic_tolerance, diastolic_tolerance, temperature_tolerance";

pub fn baseline(r: &Row) -> EmployeeHealthBaseline {
    EmployeeHealthBaseline {
        baseline_systolic: r.get(0),
        baseline_diastolic: r.get(1),
        baseline_temperature: r.get(2),
        systolic_tolerance: r.get(3),
        diastolic_tolerance: r.get(4),
        temperature_tolerance: r.get(5),
    }
}

/// 体温の有効時間の既定 (分。基準値の行が無い社員。`employee_health_baselines.measurement_validity_minutes` の DEFAULT と同じ)
pub const DEFAULT_VALIDITY_MINUTES: i32 = 30;

/// 血圧の有効時間 (`employee_health_baselines.bp_validity_minutes`。alc-migrations 222)。体温の有効時間とは別
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BpValidity {
    /// 当日中 (日本時間の同じ日付)。列が NULL・基準値の行が無いとき (既定)
    SameDay,
    /// 測ってから分
    Minutes(i32),
}

impl BpValidity {
    pub fn from_column(minutes: Option<i32>) -> Self {
        minutes.map_or(Self::SameDay, Self::Minutes)
    }

    /// 血圧の測定が有効時間を過ぎているか。当日中は、測った日付 (日本時間) が今の日付より前なら過ぎている
    /// (端末の時計のずれで今より後の時刻は有効のまま)
    pub fn expired(self, measured_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        match self {
            Self::SameDay => {
                measured_at.with_timezone(&jst()).date_naive()
                    < now.with_timezone(&jst()).date_naive()
            }
            Self::Minutes(m) => medical_expired(measured_at, m, now),
        }
    }
}

/// 社員の測定の有効時間。体温は分、血圧は [`BpValidity`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Validity {
    pub temperature_minutes: i32,
    pub bp: BpValidity,
}

/// 測定台の血圧 ([`sql::LATEST_BP`] の行)
pub struct StandBp {
    pub systolic: i32,
    pub diastolic: i32,
    pub pulse: Option<i32>,
    pub measured_at: DateTime<Utc>,
}

pub fn stand_bp(r: &Row) -> StandBp {
    StandBp {
        systolic: r.get(0),
        diastolic: r.get(1),
        pulse: r.get(2),
        measured_at: r.get(3),
    }
}

/// 点呼に結ぶ予定の測定台の血圧 (`GET /tenko/sessions/{id}` の `stand_bp`)。`over` は基準値の許容幅を超えているか
/// (基準値の行が無ければ false)
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StandBpPreview {
    pub systolic: i32,
    pub diastolic: i32,
    pub pulse: Option<i32>,
    pub measured_at: DateTime<Utc>,
    pub over: bool,
}

/// `GET /tenko/sessions/{id}` の応答。点呼の欄はそのまま (`TenkoSession` は記録の hash の元なので欄を足さない)、
/// 業務前の `medical_pending` のときだけ `stand_bp` を足す (それ以外は欄を出さない)。`bp_measured_at` は常に出す
#[derive(Debug, Serialize)]
pub struct SessionWithStandBp {
    #[serde(flatten)]
    pub session: TenkoSession,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stand_bp: Option<Option<StandBpPreview>>,
    /// 体温の基準値 (`stand_bp` と同じく業務前の `medical_pending` のときだけ。基準値の行が無ければ null)。
    /// キオスクが測った体温の許容外を画面に出す (境界はサーバーと同じ「差の絶対値 > 許容幅」)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature_baseline: Option<Option<TemperatureBaseline>>,
    /// 点呼に写した測定台の血圧の時刻 (`measurements.bp_measured_at`。status を問わず出す。点呼の場で測った・
    /// 測定が無い・古い行は null)
    pub bp_measured_at: Option<DateTime<Utc>>,
    /// この点呼が続きとして結ぶ中断した点呼 (親。alc-migrations 259。無ければ null)
    pub parent_session_id: Option<Uuid>,
    /// この点呼の続きの点呼 (子。無ければ null)
    pub child_session_id: Option<Uuid>,
    /// 中断した点呼の中断した段 (= 続きを始める段。[`interrupted_stage`])。`interrupted` でない・決まらなければ null
    pub interrupted_stage: Option<String>,
    /// 点呼の段階 ([`phase`]。一覧の要素と同じ。Refs alc-app#676)
    pub phase: TenkoPhase,
}

/// 体温の基準値と許容幅 (`GET /tenko/sessions/{id}` の `temperature_baseline`)
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TemperatureBaseline {
    pub baseline: f64,
    pub tolerance: f64,
}

/// 体温 (と分で決めた血圧) の測定が有効時間を過ぎているか
pub fn medical_expired(
    measured_at: DateTime<Utc>,
    validity_minutes: i32,
    now: DateTime<Utc>,
) -> bool {
    measured_at < now - chrono::Duration::minutes(i64::from(validity_minutes))
}

/// 空・空白だけの入力は無いものとして扱い、前後の空白を落とす
pub fn clean(v: Option<&str>) -> Option<String> {
    v.map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
}

/// ページの番号と件数 (測定の一覧と同じ: 件数の既定 50・上限 100、番号は 1 から)。返すのは (page, per_page, 飛ばす件数)
pub fn paging(page: Option<i64>, per_page: Option<i64>) -> (i64, i64, i64) {
    let per_page = per_page.unwrap_or(DEFAULT_PER_PAGE).min(MAX_PER_PAGE);
    let page = page.unwrap_or(DEFAULT_PAGE).max(DEFAULT_PAGE);
    (page, per_page, (page - 1) * per_page)
}

// --- 純粋な規則 (rust と同じ) ---

/// 自己申告で引っかかった項目を足す (JSON が読めなければ何も足さない)
pub fn check_self_declaration(self_declaration: &Option<Value>, failed_items: &mut Vec<String>) {
    let decl = self_declaration
        .as_ref()
        .and_then(|j| serde_json::from_value::<SelfDeclaration>(j.clone()).ok());
    let Some(decl) = decl else { return };
    for (hit, label) in [
        (decl.illness, "illness"),
        (decl.fatigue, "fatigue"),
        (decl.sleep_deprivation, "sleep_deprivation"),
    ] {
        if hit {
            failed_items.push(label.to_owned());
        }
    }
}

/// 基準値との差 (値が無ければ差も無い)。許容を超えたら項目を足す
fn vital_diff<T>(
    val: Option<T>,
    base: T,
    tol: T,
    label: &str,
    failed: &mut Vec<String>,
) -> Option<T>
where
    T: Copy + PartialOrd + std::ops::Sub<Output = T> + std::ops::Neg<Output = T>,
{
    let v = val?;
    let d = v - base;
    if d > tol || -d > tol {
        failed.push(label.to_owned());
    }
    Some(d)
}

/// 体温・血圧の基準値との差 (基準値が無ければ差も無い)。許容を超えた項目を足す
fn vital_diffs(
    baseline: Option<&EmployeeHealthBaseline>,
    systolic: Option<i32>,
    diastolic: Option<i32>,
    temperature: Option<f64>,
    failed_items: &mut Vec<String>,
) -> MedicalDiffs {
    let Some(bl) = baseline else {
        return MedicalDiffs::default();
    };
    MedicalDiffs {
        systolic_diff: vital_diff(
            systolic,
            bl.baseline_systolic,
            bl.systolic_tolerance,
            "systolic",
            failed_items,
        ),
        diastolic_diff: vital_diff(
            diastolic,
            bl.baseline_diastolic,
            bl.diastolic_tolerance,
            "diastolic",
            failed_items,
        ),
        // 体温は 0.1 単位の整数に直してから比べる (f64 のままだと 36.8 − 37.0 が −0.2000…03 になり端ちょうどが外れる。
        // 画面の `isOverTolerance` と同じ規則)。NaN・無限は比べない (外れにしない)
        temperature_diff: vital_diff(
            temperature.filter(|t| t.is_finite()).map(tenths),
            tenths(bl.baseline_temperature),
            tenths(bl.temperature_tolerance),
            "temperature",
            failed_items,
        )
        .map(|d| d as f64 / 10.0),
    }
}

/// 体温 (℃) を 0.1 単位の整数に直す (値はどれも正なので四捨五入の向きは JS の `Math.round` と同じ)
fn tenths(x: f64) -> i64 {
    (x * 10.0).round() as i64
}

/// 血圧・体温が基準値の許容幅を外れているか (`(血圧, 体温)`)。安全判定と同じ差の判定 ([`vital_diff`]。端ちょうどは
/// 外れていない)。基準値の行が無ければどちらも false (既定の基準値は使わない)
pub fn vitals_off(
    baseline: Option<&EmployeeHealthBaseline>,
    systolic: Option<i32>,
    diastolic: Option<i32>,
    temperature: Option<f64>,
) -> (bool, bool) {
    let mut failed = Vec::new();
    vital_diffs(baseline, systolic, diastolic, temperature, &mut failed);
    let temp_off = failed.iter().any(|i| i == "temperature");
    (failed.len() > usize::from(temp_off), temp_off)
}

/// 体温・血圧の許容外で中断し、再開で遠隔点呼へ切り替えた点呼か (切り替えの理由の語で見る。測定台の血圧が無くて
/// 切り替えた点呼は当たらない)
pub fn escalated_for_vitals(reason: Option<&str>) -> bool {
    matches!(
        reason,
        Some(BP_OVER_TOLERANCE_REASON | TEMPERATURE_OVER_TOLERANCE_REASON)
    )
}

/// 安全判定の引っかかった項目から、体温・血圧の許容外の理由の語を選ぶ (血圧の項目があれば血圧の語。
/// どちらも無ければ None)
pub fn vitals_reason(failed_items: &[String]) -> Option<&'static str> {
    let has = |keys: &[&str]| failed_items.iter().any(|i| keys.contains(&i.as_str()));
    if has(&["systolic", "diastolic"]) {
        Some(BP_OVER_TOLERANCE_REASON)
    } else if has(&["temperature"]) {
        Some(TEMPERATURE_OVER_TOLERANCE_REASON)
    } else {
        None
    }
}

/// 医療の段で体温・血圧の許容外により中断した自動点呼か。そうなら遠隔点呼へ切り替える理由の語を返す
/// (乗務員の「遠隔点呼へ移行」= `escalate-remote` で切り替える。運行管理者の再開 [`resume_handler`] の後は、子の点呼が体温・血圧の測り直しから)。印は中断の安全判定の `failed_items` (体温・血圧の項目)。
/// 自己申告より前に中断したので自己申告は無い。切り替えた後は遠隔点呼なので二度は当たらない
pub fn interrupted_for_vitals(s: &TenkoSession) -> Option<&'static str> {
    if s.status != "interrupted" {
        return None;
    }
    vitals_judgment_reason(s)
}

/// 自己申告より前の自動点呼の安全判定が体温・血圧で引っかかっていれば、その理由の語
fn vitals_judgment_reason(s: &TenkoSession) -> Option<&'static str> {
    if s.tenko_method != AUTO || s.self_declaration.is_some() {
        return None;
    }
    let items: Vec<String> = s
        .safety_judgment
        .as_ref()?
        .get("failed_items")?
        .as_array()?
        .iter()
        .filter_map(|i| i.as_str().map(str::to_owned))
        .collect();
    vitals_reason(&items)
}

/// 安全判定 (rust の `perform_safety_judgment` の計算の部分)。基準値が無ければ体調は見ない
pub fn safety_judgment(
    session: &TenkoSession,
    baseline: Option<&EmployeeHealthBaseline>,
    now: DateTime<Utc>,
) -> SafetyJudgment {
    let mut failed_items = Vec::new();
    let diffs = vital_diffs(
        baseline,
        session.systolic,
        session.diastolic,
        session.temperature,
        &mut failed_items,
    );
    check_self_declaration(&session.self_declaration, &mut failed_items);
    SafetyJudgment {
        status: judgment_status(&failed_items).to_owned(),
        failed_items,
        judged_at: now,
        medical_diffs: Some(diffs),
    }
}

/// 中断の点呼 (段階の A〜D) への取消・遠隔点呼への移行を断る 409 の名前 (Refs alc-app#676)
pub const SESSION_INTERRUPTED: &str = "session_interrupted";

/// 中断の点呼 (段階の A〜D) への取消・遠隔点呼への移行の 409 `session_interrupted`
pub fn session_interrupted() -> Flow {
    Flow::Api((
        StatusCode::CONFLICT,
        Json(json!({
            "error": SESSION_INTERRUPTED,
            "message": "中断した点呼は取り消し・遠隔点呼への移行ができません",
        })),
    ))
}

/// 乗務員の側がもう進められない status か (rust の `is_terminal_tenko_status` に判定待ちを足した。中断・自己再開で弾く)
pub fn is_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "cancelled" | "interrupted" | JUDGMENT_PENDING
    )
}

/// 血圧の記録が足りず、予定から始めた自動点呼が対面点呼 (`通常点呼`) へ切り替わったセッションか。
/// 予定なしの開始で、その場で開発用の予定を作って自動点呼にするか。開発用の端末の要求が `自動点呼` を名乗ったときだけ。
/// 本番の端末の要求は名乗っても予定を作らない (409 `schedule_required`。[`start_method`])
pub fn dev_auto_schedule(dev_request: bool, tenko_method: Option<&str>) -> bool {
    dev_request && tenko_method == Some(AUTO)
}

/// 開始の点呼の方法 ([`start_method`] の結果)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMethod {
    /// 本文の予定を消費して自動点呼
    Scheduled,
    /// 開発用の端末が予定なしで自動点呼: その場で開発用の予定を作って消費する ([`dev_auto_schedule`])
    DevSchedule,
    /// 遠隔点呼 (予定を結ばない。消費も子の付け替えもしない)
    Remote,
}

/// 開始を断る理由 ([`start_method`])
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartRefusal {
    /// 自動点呼 (または方法なし) なのに予定が無い。409 `schedule_required`
    ScheduleRequired,
    /// 遠隔点呼に予定が来た。400 `schedule_not_allowed_for_remote`
    ScheduleNotAllowedForRemote,
    /// 知らない方法。400 `invalid_tenko_method`
    InvalidTenkoMethod,
}

impl StartRefusal {
    /// 応答の status と `error` の名前
    pub fn status_and_code(self) -> (StatusCode, &'static str) {
        match self {
            Self::ScheduleRequired => (StatusCode::CONFLICT, "schedule_required"),
            Self::ScheduleNotAllowedForRemote => {
                (StatusCode::BAD_REQUEST, "schedule_not_allowed_for_remote")
            }
            Self::InvalidTenkoMethod => (StatusCode::BAD_REQUEST, "invalid_tenko_method"),
        }
    }

    /// 応答の `message` (キオスクが案内に出せる文)
    pub fn message(self) -> &'static str {
        match self {
            Self::ScheduleRequired => {
                "自動点呼の予定がありません。運行管理者に予定を入れてもらってください"
            }
            Self::ScheduleNotAllowedForRemote => "遠隔点呼は予定を結びつけません",
            Self::InvalidTenkoMethod => "tenko_method は 自動点呼 か 遠隔点呼",
        }
    }

    /// 断る応答 (`{"error","message"}`)
    pub fn response(self) -> Response {
        let (status, code) = self.status_and_code();
        (
            status,
            Json(json!({ "error": code, "message": self.message() })),
        )
            .into_response()
    }
}

/// 開始の点呼の方法を決める。**方法は開始の本文 `tenko_method` で明示させ、予定の有無から推し量らない**
/// (ユーザー決定 2026-12-16。予定が無いだけで遠隔点呼にすると、予定と結びついて意図せず方法が変わるため)。
/// - `自動点呼`: 予定が必須 (無ければ 409。開発用の端末だけはその場で開発用の予定を作る)
/// - `遠隔点呼`: 予定を結ばない (来たら 400)
/// - 方法なし (古い画面): 予定ありなら自動点呼、予定なしは 409 (遠隔点呼にしない)
/// - ほかの値: 400
pub fn start_method(
    tenko_method: Option<&str>,
    has_schedule: bool,
    dev_request: bool,
) -> Result<StartMethod, StartRefusal> {
    match (tenko_method, has_schedule) {
        (Some(AUTO) | None, true) => Ok(StartMethod::Scheduled),
        (Some(AUTO), false) if dev_auto_schedule(dev_request, tenko_method) => {
            Ok(StartMethod::DevSchedule)
        }
        (Some(AUTO) | None, false) => Err(StartRefusal::ScheduleRequired),
        (Some(REMOTE), false) => Ok(StartMethod::Remote),
        (Some(REMOTE), true) => Err(StartRefusal::ScheduleNotAllowedForRemote),
        (Some(_), _) => Err(StartRefusal::InvalidTenkoMethod),
    }
}

/// 測定から作る通常点呼 ([`super::normal`]) は予定を指さない (`schedule_id` が NULL) ので、予定が付いた `通常点呼` で区別できる。
/// 乗務員の側が終わったら判定待ちになり、運行管理者が対面で確認して判定する
pub fn is_in_person_switched(tenko_method: &str, schedule_id: Option<Uuid>) -> bool {
    tenko_method == TENKO_METHOD_NORMAL && schedule_id.is_some()
}

/// 乗務員の側が最後の段 (指示の確認・運行報告) を終えたときの status。遠隔点呼は運行管理者の判定を待ち、ほかは完了
pub fn finished_status(tenko_method: &str, schedule_id: Option<Uuid>) -> &'static str {
    if tenko_method == REMOTE || is_in_person_switched(tenko_method, schedule_id) {
        JUDGMENT_PENDING
    } else {
        "completed"
    }
}

/// 遠隔点呼の着信 ([`REMOTE_TENKO_PENDING`]) を作るか: 遠隔点呼を判定待ちへ進めたときだけ。切り替えた対面点呼
/// ([`is_in_person_switched`]) も判定待ちになるので、次の status だけでは決めない。押し直しは口が前の status の確認で
/// 400 にするので、ここまで来ない (1 件 1 回)
pub fn remote_pending(tenko_method: &str, next: &str) -> bool {
    tenko_method == REMOTE && next == JUDGMENT_PENDING
}

/// [`remote_pending`] なら、判定待ちにしたセッション `s` の着信の本文 (乗務員の名前を引く)
async fn remote_pending_event(
    tx: &TenantTx<'_>,
    tenko_method: &str,
    s: &TenkoSession,
) -> Result<Option<Event>, Error> {
    if !remote_pending(tenko_method, &s.status) {
        return Ok(None);
    }
    let name = employee_name(tx, s.tenant_id, s.employee_id).await?;
    Ok(Some(pending_event(REMOTE_TENKO_PENDING, s, name)))
}

/// 運行管理者がこの中断を再開済みで、まだキオスクが続けていないか (再開した運行管理者の氏名があり、本人確認の方法が無い)。
/// 子の点呼は親の再開の欄と今回の本人確認の方法を写して始まるので、子がまた中断すると未再開に見える (運行管理者の再開が
/// 改めて要る。再開 [`sql::RESUME`] は本人確認の方法を消す)
pub fn manager_resumed(s: &TenkoSession) -> bool {
    s.resumed_by_name.is_some() && s.resume_identity_method.is_none()
}

/// 中断した点呼 (親) から作る子の点呼の始め方 ([`child_start`])
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildStart {
    /// 子が始める段 (中断した段)
    pub status: &'static str,
    /// 自己申告と安全判定を親から写す
    pub keep_declaration: bool,
    /// 日常点検を親から写す
    pub keep_inspection: bool,
    /// 携行品の確認を親から写す
    pub keep_carrying: bool,
    /// 親の測定の体温・血圧を子の新しい測定へ写す
    pub copy_vitals: bool,
    /// 親の測定をそのまま指す (アルコールを測った後の段。以後その測定へ書く段は無いので親の値は変わらない)
    pub share_measurement: bool,
}

/// 業務前の段の順 ([`child_start`] の段の番号 → status)
const PRE_OPERATION_STAGES: [&str; 6] = [
    "medical_pending",
    "self_declaration_pending",
    "daily_inspection_pending",
    "carrying_items_pending",
    super::alcohol::ALCOHOL_STATUS,
    "instruction_pending",
];

/// 中断した点呼 (親) の欄から、子が始める段 (= 中断した段) と親から写すものを決める (alc-migrations 259。ユーザー決定
/// 2026-12-15。Refs alc-app#676)。`has_carrying_items` はテナントの携行品のマスタがあるか (無ければ携行品の段は無い)。
/// 業務前・業務後でない、または最後の段まで済んでいる点呼は `None`
pub fn child_start(p: &TenkoSession, has_carrying_items: bool) -> Option<ChildStart> {
    let alcohol_done = p.alcohol_result.is_some();
    let stage = match p.tenko_type.as_str() {
        "pre_operation" => {
            let passed = p
                .safety_judgment
                .as_ref()
                .and_then(|j| j.get("status"))
                .and_then(Value::as_str)
                == Some("pass");
            if interrupted_for_vitals(p).is_some() || p.medical_measured_at.is_none() {
                0
            } else if p.self_declaration.is_none() || !passed {
                1
            } else if p.daily_inspection.is_none() {
                2
            } else if p.carrying_items_checked.is_none() && has_carrying_items {
                3
            } else if !alcohol_done {
                4
            } else if p.instruction_confirmed_at.is_none() {
                5
            } else {
                return None;
            }
        }
        "post_operation" if p.report_submitted_at.is_none() => {
            return Some(ChildStart {
                status: if alcohol_done {
                    "report_pending"
                } else {
                    super::alcohol::ALCOHOL_STATUS
                },
                keep_declaration: false,
                keep_inspection: false,
                keep_carrying: false,
                copy_vitals: false,
                share_measurement: alcohol_done,
            });
        }
        _ => return None,
    };
    Some(ChildStart {
        status: PRE_OPERATION_STAGES[stage],
        keep_declaration: stage > 1,
        keep_inspection: stage > 2,
        keep_carrying: stage > 3,
        copy_vitals: (1..=4).contains(&stage),
        share_measurement: stage > 4,
    })
}

/// [`child_start`] を DB から: 業務前は携行品のマスタの有無を数える
async fn child_start_of(tx: &TenantTx<'_>, p: &TenkoSession) -> Result<Option<ChildStart>, Error> {
    Ok(child_start(p, has_carrying_items(tx, p.tenant_id).await?))
}

/// テナントに携行品のマスタがあるか ([`sql::COUNT_CARRYING_ITEMS`])
async fn has_carrying_items(tx: &TenantTx<'_>, tenant_id: Uuid) -> Result<bool, Error> {
    let items: i64 = tx
        .query_typed_one(sql::COUNT_CARRYING_ITEMS, &[(&tenant_id, Type::UUID)])
        .await?
        .get(0);
    Ok(items > 0)
}

/// 中断した点呼の中断した段 (運行管理者の確認待ちの枠に出す。Refs alc-app#676)。段の決め方は [`child_start`] そのもの
/// (続きを始める段 = 中断した段)。`interrupted` でない・最後の段まで済んでいる・業務前後でない点呼は `None`
pub fn interrupted_stage(s: &TenkoSession, has_carrying_items: bool) -> Option<String> {
    (s.status == "interrupted")
        .then(|| child_start(s, has_carrying_items))
        .flatten()
        .map(|c| c.status.to_owned())
}

/// 本番の (dev でない) 運行管理者の鍵の要求か (管理者ログインは除く)。**判定 (judgment.rs) だけの範囲**: この鍵が判定できる点呼は
/// IT点呼 と遠隔点呼と予定付きの通常点呼で、開発用の席の鍵はどの点呼も判定できる (2026-11-02 ユーザー決定)。
/// 取り消し・中断・再開は本番の席の鍵でもどの点呼方法にも送れる (2026-12-14 ユーザー決定。ここは見ない)。
/// キオスクの鍵はここに当たらない
pub fn prod_manager_key(slot: &DeviceDevSlot, admin: bool) -> bool {
    !admin && slot.is_tenko_manager() && !slot.get()
}

/// [`prod_manager_key`] の要求が判定できない点呼か (判定の口の 403。遠隔点呼は judgment.rs が先に外す)
pub fn beyond_prod_manager(prod_manager: bool, session: &TenkoSession) -> bool {
    prod_manager
        && session.tenko_method != TENKO_METHOD_IT
        && !is_in_person_switched(&session.tenko_method, session.schedule_id)
}

// --- transaction の中の部品 ---

/// 口の結果 (transaction の外へ持ち出す)
pub enum Flow {
    /// セッションを返す。webhook があれば応答の後に順に渡す (行は大きいので箱に入れる)
    Session(Box<TenkoSession>, Vec<Event>),
    /// 1 件取得の応答 (結ぶ予定の血圧を足す。webhook は無い)
    Got(Box<SessionWithStandBp>),
    /// 中断した点呼から作った子の点呼 (`self-resume`。webhook は無い)
    Child(Box<ChildSession>),
    /// 本文の無い status (rust の `StatusCode` だけの失敗)
    Status(StatusCode),
    /// 理由付きの失敗 (rust の `ApiError`。本文は `{"error","message"}` か `{"error"}`)
    Api(ApiError),
    /// 記録が書けず段を閉じなかった (500 `record_failed`)。記録した機器故障のイベントは応答の後に渡す
    Failed(Box<RecordFailed>),
}

impl TxOutput for Flow {}

impl From<StatusCode> for Flow {
    fn from(s: StatusCode) -> Self {
        Flow::Status(s)
    }
}

/// 1 件 (行を `FOR UPDATE` で押さえる。同じセッションの段が並んでも、先に読んだ status で 2 回進めない)
pub async fn fetch(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<TenkoSession>, Error> {
    let row = tx
        .query_typed_opt(
            sql::GET_FOR_UPDATE,
            &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
        )
        .await?;
    Ok(row.as_ref().map(TenkoSession::from_row))
}

/// 更新して 1 件を読む (`RETURNING`)
pub async fn one(tx: &TenantTx<'_>, sql: &str, args: &[Arg<'_>]) -> Result<TenkoSession, Error> {
    Ok(TenkoSession::from_row(
        &tx.query_typed_one(sql, args).await?,
    ))
}

/// 予定の指示事項 (予定が無い・指示が無ければ `None`)
async fn instruction(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    schedule_id: Option<Uuid>,
) -> Result<Option<String>, Error> {
    let Some(sid) = schedule_id else {
        return Ok(None);
    };
    Ok(tx
        .query_typed_opt(
            super::record::sql::INSTRUCTION,
            &[(&sid, Type::UUID), (&tenant_id, Type::UUID)],
        )
        .await?
        .and_then(|r| r.get(0)))
}

/// 遠隔点呼で始める業務前の指示事項と、写した「1 回だけ」の登録の id ([`sql::REMOTE_INSTRUCTION`])。
/// 登録が 1 つも無ければ既定の文 ([`REMOTE_INSTRUCTION_DEFAULT`])
async fn remote_instruction(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<(Option<String>, Option<Vec<Uuid>>), Error> {
    let row = tx
        .query_typed_one(
            sql::REMOTE_INSTRUCTION,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?;
    let text: Option<String> = row.get(0);
    Ok((
        Some(text.unwrap_or_else(|| REMOTE_INSTRUCTION_DEFAULT.to_owned())),
        row.get(1),
    ))
}

/// 社員の測定の有効時間。基準値の行が無ければ体温は [`DEFAULT_VALIDITY_MINUTES`]・血圧は当日中
pub async fn validity(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Validity, Error> {
    Ok(tx
        .query_typed_opt(
            sql::VALIDITY,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?
        .map_or(
            Validity {
                temperature_minutes: DEFAULT_VALIDITY_MINUTES,
                bp: BpValidity::SameDay,
            },
            |r| Validity {
                temperature_minutes: r.get(0),
                bp: BpValidity::from_column(r.get(1)),
            },
        ))
}

/// 点呼に結ぶ測定台の血圧: 最新の血圧 ([`sql::LATEST_BP`]) のうち、血圧の有効時間 ([`BpValidity`]) 内のもの
async fn latest_stand_bp(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    bp_validity: BpValidity,
    now: DateTime<Utc>,
) -> Result<Option<StandBp>, Error> {
    Ok(tx
        .query_typed_opt(
            sql::LATEST_BP,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?
        .map(|r| stand_bp(&r))
        .filter(|b| !bp_validity.expired(b.measured_at, now)))
}

/// 社員の健康の基準値 (`employee_health_baselines`)。行が無ければ `None`
async fn health_baseline(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
) -> Result<Option<EmployeeHealthBaseline>, Error> {
    Ok(tx
        .query_typed_opt(
            sql::BASELINE,
            &[(&tenant_id, Type::UUID), (&employee_id, Type::UUID)],
        )
        .await?
        .map(|r| baseline(&r)))
}

/// 点呼に結ぶ予定の血圧 (`PUT …/medical` が本文に血圧が無いときに写すものと同じ)。無い・有効時間を過ぎたなら `None`
/// `over` は基準値 `bl` ([`health_baseline`]) で見る
pub async fn stand_bp_preview(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    employee_id: Uuid,
    bl: Option<&EmployeeHealthBaseline>,
    now: DateTime<Utc>,
) -> Result<Option<StandBpPreview>, Error> {
    let v = validity(tx, tenant_id, employee_id).await?;
    let Some(b) = latest_stand_bp(tx, tenant_id, employee_id, v.bp, now).await? else {
        return Ok(None);
    };
    let (over, _) = vitals_off(bl, Some(b.systolic), Some(b.diastolic), None);
    Ok(Some(StandBpPreview {
        systolic: b.systolic,
        diastolic: b.diastolic,
        pulse: b.pulse,
        measured_at: b.measured_at,
        over,
    }))
}

/// アルコール未測定で、記録済みの体温 (分) か血圧 ([`BpValidity`]。血圧の時刻で見る) の測定が有効時間を過ぎていれば、状態を `medical_pending` へ戻す
/// (業務前 八。体温・血圧の測り直しから。自己申告と安全判定もやり直し)。再開と、アルコールの段の直前へ進める段が使う。
/// 戻さないときは受けたセッションをそのまま返す
pub async fn back_to_medical_if_expired(
    tx: &TenantTx<'_>,
    s: TenkoSession,
    now: DateTime<Utc>,
) -> Result<TenkoSession, Error> {
    let Some(measured_at) = s.medical_measured_at else {
        return Ok(s);
    };
    if s.alcohol_result.is_some()
        || s.tenko_type != "pre_operation"
        || s.status == "medical_pending"
    {
        return Ok(s);
    }
    let v = validity(tx, s.tenant_id, s.employee_id).await?;
    let mut expired = medical_expired(measured_at, v.temperature_minutes, now);
    // 血圧の値は測定 (measurement_id) から読むので、血圧があれば measurement_id も必ずある (1 つの条件で見る)
    if let (false, Some(_), Some(mid)) = (expired, s.systolic, s.measurement_id) {
        let bp_at: Option<DateTime<Utc>> = tx
            .query_typed_opt(
                sql::BP_MEASURED_AT,
                &[(&mid, Type::UUID), (&s.tenant_id, Type::UUID)],
            )
            .await?
            .and_then(|r| r.get(0));
        expired = bp_at.is_some_and(|at| v.bp.expired(at, now));
    }
    if !expired {
        return Ok(s);
    }
    one(
        tx,
        sql::BACK_TO_MEDICAL,
        &[(&s.id, Type::UUID), (&s.tenant_id, Type::UUID)],
    )
    .await
}

/// 業務前で体温が測定に無ければ、状態を `medical_pending` へ戻す (業務前 七「体温は毎回測る」)。血圧の許容外で体温なしのまま
/// 進めた自動点呼が遠隔点呼へ移ったとき、自己申告へ進めずに遠隔点呼として体温を測らせる (ユーザー決定 2026-12-16。
/// Refs ippoan/alc-app#676)。戻さないときは受けたセッションをそのまま返す
async fn back_to_medical_if_no_temperature(
    tx: &TenantTx<'_>,
    s: TenkoSession,
) -> Result<TenkoSession, Error> {
    if !needs_temperature(&s) {
        return Ok(s);
    }
    one(
        tx,
        sql::BACK_TO_MEDICAL,
        &[(&s.id, Type::UUID), (&s.tenant_id, Type::UUID)],
    )
    .await
}

/// 業務前で体温が測定に無く、まだ体温・血圧の段に居ない点呼か ([`back_to_medical_if_no_temperature`] が戻す)
pub fn needs_temperature(s: &TenkoSession) -> bool {
    s.tenko_type == "pre_operation" && s.temperature.is_none() && s.status != "medical_pending"
}

// --- 口 ---

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/tenko/sessions", get(list_handler))
        .route("/tenko/sessions/start", post(start_handler))
        .route("/tenko/sessions/{id}", get(get_handler))
        .route("/tenko/sessions/{id}/medical", put(medical_handler))
        .route("/tenko/sessions/{id}/vehicle", put(vehicle_handler))
        .route(
            "/tenko/sessions/{id}/escalate-remote",
            put(escalate_handler),
        )
        .route(
            "/tenko/sessions/{id}/instruction-confirm",
            put(instruction_handler),
        )
        .route("/tenko/sessions/{id}/report", put(report_handler))
        .route("/tenko/sessions/{id}/cancel", post(cancel_handler))
        .route(
            "/tenko/sessions/{id}/self-declaration",
            put(self_declaration_handler),
        )
        .route(
            "/tenko/sessions/{id}/daily-inspection",
            put(daily_inspection_handler),
        )
        .route(
            "/tenko/sessions/{id}/carrying-items",
            put(carrying_items_handler),
        )
        .route("/tenko/sessions/{id}/interrupt", post(interrupt_handler))
        .route("/tenko/sessions/{id}/resume", post(resume_handler))
        .route(
            "/tenko/sessions/{id}/close-interrupted",
            post(close_interrupted_handler),
        )
        .route(
            "/tenko/sessions/{id}/self-resume",
            post(self_resume_handler),
        )
}

/// 要求の今 (時計から)
pub fn now(state: &AppState) -> DateTime<Utc> {
    (state.now)()
}

/// 1 つの transaction で `f` を流し、結果を応答にする。webhook は dev でなければ応答の extension に入れる ([`PendingFire`])。
/// DB の失敗の本文は rust の口に合わせる: 理由付きの口 (`json_errors`) は `{"error":"internal_error"}`、ほかは空
pub async fn run<F>(
    state: AppState,
    tenant_id: Uuid,
    dev: bool,
    stage: &'static str,
    json_errors: bool,
    f: F,
) -> Response
where
    F: for<'t> FnOnce(&'t TenantTx<'t>) -> futures_util::future::BoxFuture<'t, Result<Flow, Error>>
        + Send
        + 'static,
{
    let flow = {
        let mut pg = state.pg.lock().await;
        pg.tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                set_device_dev(tx, dev).await?;
                f(tx).await
            })
        })
        .await
    };
    match flow {
        Ok(Flow::Session(s, event)) => {
            let fire = PendingFire::new(&state, tenant_id, dev, event);
            (fire.map(Extension), Json(s)).into_response()
        }
        Ok(Flow::Got(s)) => Json(s).into_response(),
        Ok(Flow::Child(s)) => Json(s).into_response(),
        Ok(Flow::Status(code)) => code.into_response(),
        Ok(Flow::Api(e)) => e.into_response(),
        Ok(Flow::Failed(f)) => {
            let RecordFailed { error, event } = *f;
            let fire = PendingFire::new(&state, tenant_id, dev, vec![event]);
            let (code, body) = error;
            (code, fire.map(Extension), body).into_response()
        }
        Err(e) => {
            let code = state.db_fail(stage, &e);
            if json_errors {
                let body: ApiError = (code, Json(json!({ "error": "internal_error" })));
                body.into_response()
            } else {
                code.into_response()
            }
        }
    }
}

async fn list_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Query(filter): Query<SessionFilter>,
) -> Result<Json<SessionsResponse>, StatusCode> {
    let (page, per_page, offset) = paging(filter.page, filter.per_page);
    // 段階の絞り込みの名前は DB へ行く前に確かめる (知らない名前は 400。本文なし)
    if super::phase::parse_filter(filter.phase.as_deref()).is_err() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut pg = state.pg.lock().await;
    let dev = dev.get();
    let (total, sessions) = list(&mut pg, tenant_id, dev, filter, per_page, offset)
        .await
        .map_err(|e| state.db_fail("session list", &e))?;
    Ok(Json(SessionsResponse {
        sessions,
        total,
        page,
        per_page,
    }))
}

/// 一覧 (件数と頁)
pub async fn list(
    pg: &mut PgClient,
    tenant_id: Uuid,
    dev: bool,
    f: SessionFilter,
    limit: i64,
    offset: i64,
) -> Result<(i64, Vec<ListedSession>), Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            set_device_dev(tx, dev).await?;
            let pending = f.judgment_pending;
            // 口で確かめ済み (知らない名前は絞らない側に倒さず、ここでは来ない)
            let phases = super::phase::parse_filter(f.phase.as_deref()).unwrap_or_default();
            let args: [Arg; 11] = [
                (&tenant_id, Type::UUID),
                (&f.employee_id, Type::UUID),
                (&f.status, Type::TEXT),
                (&f.tenko_type, Type::TEXT),
                (&f.tenko_method, Type::TEXT),
                (&pending, Type::BOOL),
                (&f.date_from, Type::TIMESTAMPTZ),
                (&f.date_to, Type::TIMESTAMPTZ),
                (&f.device_id, Type::TEXT),
                (&f.office_id, Type::UUID),
                (&phases, Type::TEXT_ARRAY),
            ];
            let total: i64 = tx.query_typed_one(sql::COUNT, &args).await?.get(0);
            let mut list_args: Vec<Arg> = args.to_vec();
            list_args.push((&limit, Type::INT8));
            list_args.push((&offset, Type::INT8));
            let rows = tx.query_typed(sql::LIST, &list_args).await?;
            let mut sessions: Vec<ListedSession> = rows
                .iter()
                .map(|r| {
                    let session = TenkoSession::from_row(r);
                    let child_session_id: Option<Uuid> = r.get(sql::LIST_PARENT_COL + 1);
                    ListedSession {
                        phase: phase(&session, child_session_id.is_some()),
                        session,
                        device_id: r.get(sql::LIST_DEVICE_COL),
                        bp_measured_at: r.get(sql::LIST_BP_MEASURED_AT_COL),
                        parent_session_id: r.get(sql::LIST_PARENT_COL),
                        child_session_id,
                        interrupted_stage: None,
                    }
                })
                .collect();
            // 中断した段: 携行品のマスタの有無は中断した点呼が頁に在るときだけ、要求ごとに 1 回数える
            if sessions.iter().any(|l| l.session.status == "interrupted") {
                let items = has_carrying_items(tx, tenant_id).await?;
                for l in &mut sessions {
                    l.interrupted_stage = interrupted_stage(&l.session, items);
                }
            }
            Ok((total, sessions))
        })
    })
    .await
}

async fn get_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
) -> Response {
    let at = now(&state);
    run(
        state,
        tenant_id,
        dev.get(),
        "session get",
        false,
        move |tx| {
            Box::pin(async move {
                let row = tx
                    .query_typed_opt(sql::GET, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                    .await?;
                let Some(session) = row.as_ref().map(TenkoSession::from_row) else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                // 体温・血圧の段 (業務前) でだけ、結ぶ予定の血圧と体温の基準値を見せる (キオスクが運転者に見せる)
                let (stand_bp, temperature_baseline) = if session.tenko_type == "pre_operation"
                    && session.status == "medical_pending"
                {
                    let bl = health_baseline(tx, tenant_id, session.employee_id).await?;
                    let preview =
                        stand_bp_preview(tx, tenant_id, session.employee_id, bl.as_ref(), at)
                            .await?;
                    let temperature = bl.map(|b| TemperatureBaseline {
                        baseline: b.baseline_temperature,
                        tolerance: b.temperature_tolerance,
                    });
                    (Some(preview), Some(temperature))
                } else {
                    (None, None)
                };
                let bp_measured_at: Option<DateTime<Utc>> = match session.measurement_id {
                    Some(mid) => tx
                        .query_typed_opt(
                            sql::STAND_BP_MEASURED_AT,
                            &[(&mid, Type::UUID), (&tenant_id, Type::UUID)],
                        )
                        .await?
                        .and_then(|r| r.get(0)),
                    None => None,
                };
                let family = tx
                    .query_typed_one(sql::FAMILY, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                    .await?;
                let interrupted_stage = if session.status == "interrupted" {
                    interrupted_stage(&session, has_carrying_items(tx, tenant_id).await?)
                } else {
                    None
                };
                let child_session_id: Option<Uuid> = family.get(1);
                Ok(Flow::Got(Box::new(SessionWithStandBp {
                    phase: phase(&session, child_session_id.is_some()),
                    session,
                    stand_bp,
                    temperature_baseline,
                    bp_measured_at,
                    parent_session_id: family.get(0),
                    child_session_id,
                    interrupted_stage,
                })))
            })
        },
    )
    .await
}

async fn start_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    headers: HeaderMap,
    Json(body): Json<StartSession>,
) -> Response {
    let device_id = device_id_from(&headers, &state.log);
    let dev_request = dev.get();
    // 方法は本文で明示させる (予定の有無から推し量らない。ユーザー決定 2026-12-16)。断るなら DB に触れない
    let method_kind = match start_method(
        body.tenko_method.as_deref(),
        body.schedule_id.is_some(),
        dev_request,
    ) {
        Ok(m) => m,
        Err(r) => return r.response(),
    };
    let resp = run(
        state,
        tenant_id,
        dev_request,
        "session start",
        false,
        move |tx| {
            Box::pin(async move {
                // 自動点呼 (予定を消費) / 遠隔点呼 (予定を結ばない)。どちらかは [`start_method`] で決めてある
                // 血圧の記録が足りず対面点呼へ切り替えた理由 (切り替えないときは None)
                let mut switch_reason: Option<String> = None;
                // 開発用の端末が予定なしで自動点呼を始めるなら、その場で開発用の予定を作って以下は予定ありと同じに通す
                let schedule_id = match method_kind {
                    StartMethod::DevSchedule => {
                        let tt = body
                            .tenko_type
                            .clone()
                            .unwrap_or_else(|| "pre_operation".to_owned());
                        let id: Uuid = tx
                            .query_typed_one(
                                sql::CREATE_DEV_SCHEDULE,
                                &[
                                    (&tenant_id, Type::UUID),
                                    (&body.employee_id, Type::UUID),
                                    (&tt, Type::TEXT),
                                ],
                            )
                            .await?
                            .get(0);
                        Some(id)
                    }
                    StartMethod::Scheduled => body.schedule_id,
                    StartMethod::Remote => None,
                };
                let (tenko_type, method, manager, vehicle) = match schedule_id {
                    Some(sid) => {
                        let row = tx
                            .query_typed_opt(
                                sql::SCHEDULE_UNCONSUMED,
                                &[(&sid, Type::UUID), (&tenant_id, Type::UUID)],
                            )
                            .await?;
                        let Some(row) = row else {
                            return Ok(StatusCode::NOT_FOUND.into());
                        };
                        if row.get::<_, Uuid>(0) != body.employee_id {
                            return Ok(StatusCode::BAD_REQUEST.into());
                        }
                        // 業務前の自動点呼は血圧の記録が 10 日分そろっている乗務員だけ。足りなければ予定は消費して、
                        // 対面点呼 (通常点呼) へ切り替える (dev 端末は切り替えず、キオスクが警告を出す)
                        if row.get::<_, String>(1) == "pre_operation" && !dev_request {
                            let days: i64 = tx
                                .query_typed_one(
                                    sql::BP_HISTORY_DAYS,
                                    &[
                                        (&tenant_id, Type::UUID),
                                        (&body.employee_id, Type::UUID),
                                    ],
                                )
                                .await?
                                .get(0);
                            if days < BP_HISTORY_DAYS_REQUIRED {
                                switch_reason = Some(format!(
                                    "血圧の記録が {BP_HISTORY_DAYS_REQUIRED} 日分に満たない (いま {days} 日分) ため対面点呼"
                                ));
                            }
                        }
                        let consumed = tx
                            .execute_typed(
                                sql::CONSUME_SCHEDULE,
                                &[(&sid, Type::UUID), (&tenant_id, Type::UUID)],
                            )
                            .await?;
                        // 未消費を読んだ後に、重なった開始が先に予定を消費した (二重消費しない)
                        if consumed == 0 {
                            return Ok(Flow::Api((
                                StatusCode::CONFLICT,
                                Json(json!({
                                    "error": "schedule_already_consumed",
                                    "message": "この予定はほかの点呼で使われています",
                                })),
                            )));
                        }
                        (
                            row.get::<_, String>(1),
                            AUTO,
                            Some(row.get::<_, String>(2)),
                            clean(row.get::<_, Option<String>>(3).as_deref()),
                        )
                    }
                    None => (
                        body.tenko_type
                            .clone()
                            .unwrap_or_else(|| "pre_operation".to_owned()),
                        REMOTE,
                        None,
                        None,
                    ),
                };
                // 予定に車両番号があればセッションへ写す (取得元は schedule)
                let vehicle_source = vehicle.as_ref().map(|_| "schedule");
                // 業務前は体温・血圧から始める
                let status = if tenko_type == "pre_operation" {
                    "medical_pending"
                } else {
                    "identity_verified"
                };
                // 遠隔点呼は予定を結ばないので、業務前の指示事項はここで点呼へ写す (業務後は記録事項に無い)
                let (instruction, once_ids) = if method == REMOTE && tenko_type == "pre_operation" {
                    remote_instruction(tx, tenant_id, body.employee_id).await?
                } else {
                    (None, None)
                };
                // 点呼の値 (体温・血圧・アルコール) の置き場の測定を先に作り、セッションから指す。キオスクはこの id で
                // アルコールを保存し、端末の生の記録にも載せる
                let measurement_id: Uuid = tx
                    .query_typed_one(
                        sql::START_MEASUREMENT,
                        &[
                            (&tenant_id, Type::UUID),
                            (&body.employee_id, Type::UUID),
                            (&device_id, Type::TEXT),
                        ],
                    )
                    .await?
                    .get(0);
                let mut s = one(
                    tx,
                    sql::CREATE,
                    &[
                        (&tenant_id, Type::UUID),
                        (&body.employee_id, Type::UUID),
                        (&schedule_id, Type::UUID),
                        (&tenko_type, Type::TEXT),
                        (&method, Type::TEXT),
                        (&status, Type::TEXT),
                        (&body.identity_face_photo_url, Type::TEXT),
                        (&body.location, Type::TEXT),
                        (&manager, Type::TEXT),
                        (&measurement_id, Type::UUID),
                        (&vehicle, Type::TEXT),
                        (&vehicle_source, Type::TEXT),
                        (&device_id, Type::TEXT),
                        (&instruction, Type::TEXT),
                        (&once_ids, Type::UUID_ARRAY),
                    ],
                )
                .await?;
                // 本人確認の記録 (照合した端末・時刻・方法・顔写真。自己点検表 ト①)
                let identity_method = known_identity_method(body.identity_method.as_deref());
                insert_identity_event(
                    tx,
                    &s,
                    "start",
                    identity_method,
                    &device_id,
                    &body.identity_face_photo_url,
                )
                .await?;
                if let Some(sid) = schedule_id {
                    tx.execute_typed(
                        sql::SET_CONSUMED_BY,
                        &[
                            (&s.id, Type::UUID),
                            (&sid, Type::UUID),
                            (&tenant_id, Type::UUID),
                        ],
                    )
                    .await?;
                }
                // 対面点呼への切り替え: 方法を通常点呼にして理由を残す (状態は medical_pending のまま)
                if let Some(reason) = switch_reason {
                    s = one(
                        tx,
                        sql::SWITCH_IN_PERSON,
                        &[
                            (&reason, Type::TEXT),
                            (&s.id, Type::UUID),
                            (&tenant_id, Type::UUID),
                        ],
                    )
                    .await?;
                }
                Ok(Flow::Session(Box::new(s), Vec::new()))
            })
        },
    )
    .await;
    // rust は作成を 201 で返す
    if resp.status() == StatusCode::OK {
        let (mut parts, body) = resp.into_parts();
        parts.status = StatusCode::CREATED;
        return Response::from_parts(parts, body);
    }
    resp
}

async fn medical_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SubmitMedical>,
) -> Response {
    let at = now(&state);
    let dev_axis = dev.get();
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev_axis,
        "session medical",
        true,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(Flow::Api(not_found("session_not_found")));
                };
                if cur.tenko_type != "pre_operation" {
                    return Ok(Flow::Api(bad_request(
                        "invalid_tenko_type",
                        &format!(
                            "medical data is only accepted for pre_operation sessions (got {})",
                            cur.tenko_type
                        ),
                    )));
                }
                if cur.status != "medical_pending" {
                    return Ok(Flow::Api(bad_request(
                        "invalid_session_status",
                        &format!(
                            "session status is {} (expected medical_pending)",
                            cur.status
                        ),
                    )));
                }
                // 測定から有効時間 (社員の基準値。体温は無ければ 30 分) を過ぎた値は受けない (業務前 八)。体温の時刻は体温があるときだけ見る
                let v = validity(tx, tenant_id, cur.employee_id).await?;
                let minutes = v.temperature_minutes;
                if let (Some(_), Some(measured_at)) = (body.temperature, body.medical_measured_at) {
                    if medical_expired(measured_at, minutes, at) {
                        return Ok(Flow::Api(bad_request(
                            "measurement_expired",
                            &format!(
                                "測定から有効時間 ({minutes} 分) を過ぎています。もう一度測定してください"
                            ),
                        )));
                    }
                }
                // 血圧は点呼のキオスクではなく測定台で測る (オーナー決定 2026-11-05)。本文に血圧が無ければ、血圧の有効時間
                // (既定は当日中) 内の最新の測定台の血圧を点呼の測定に写し、基準値との差と安全判定に使う (業務前 七・八・十)。
                // 体温の時刻 (`medical_measured_at`) と血圧の時刻 (`bp_measured_at`) は別々に持つ (再開の見直しも別々)
                let mut bp = (body.systolic, body.diastolic, body.pulse);
                let measured_at = body.medical_measured_at;
                let mut bp_at: Option<DateTime<Utc>> = None;
                let mut stand_missing = false;
                if body.systolic.is_none() || body.diastolic.is_none() {
                    let stand = latest_stand_bp(tx, tenant_id, cur.employee_id, v.bp, at).await?;
                    match stand {
                        Some(b) => {
                            bp = (Some(b.systolic), Some(b.diastolic), body.pulse.or(b.pulse));
                            bp_at = Some(b.measured_at);
                        }
                        None => stand_missing = true,
                    }
                }
                // 有効な測定台の血圧が無い自動点呼は、そのまま遠隔点呼として続ける (運行管理者が通話で確かめる。
                // オーナー決定 2026-11-05)。dev 端末は切り替えない (10 日分のルールと同じ。キオスクが警告する)。
                // 結んだ血圧 (本文の値を含む) か体温が基準値の許容幅を超えた自動点呼は、切り替えずに中断する (dev 端末でも。
                // デモで基準値を変えて見せる)。キオスクの「遠隔点呼へ移行」で遠隔点呼へ、運行管理者の再開なら自動点呼のまま続ける ([`interrupted_for_vitals`]。
                // ユーザー決定 2026-12-14。Refs ippoan/alc-app#676)。中断は測定台の血圧が無い切り替えより先に見る
                let bl = health_baseline(tx, tenant_id, cur.employee_id).await?;
                let (bp_off, temp_off) = vitals_off(bl.as_ref(), bp.0, bp.1, body.temperature);
                let auto = cur.tenko_method == AUTO;
                // 体温は毎回測る (業務前 七。オーナー決定 2026-12-04)。無ければ段を進めない (体温が無いと安全判定が体温を
                // 飛ばして pass になり得る。要件 18。Refs ippoan/alc-app#724)。ただし自動点呼で血圧が許容外なら、体温なしのまま
                // 下の中断・遠隔点呼・中止へ進める (キオスクは赤を出して 10 秒後に送る。体温は測定に NULL のまま。遠隔点呼へ
                // 移ったら体温・血圧の段へ戻して体温を測らせる。ユーザー決定 2026-12-16。Refs ippoan/alc-app#676)
                if body.temperature.is_none() && !(auto && bp_off) {
                    return Ok(Flow::Api(bad_request(
                        "temperature_required",
                        "体温を測ってから次へ進んでください",
                    )));
                }
                // 企業設定が `auto_remote` のテナントは中断せず遠隔点呼へ直行する (#987 の元の動き。両方外れて
                // いれば血圧の語)。`interrupt` と `cancel` はどちらも中断。`cancel` は中断と同時に「中断で終了」にする
                // (運行管理者の確認待ちの枠に出さない。ユーザー決定 2026-12-15。Refs alc-app#676)
                let off = auto && (bp_off || temp_off);
                let settings = if off {
                    Some(vitals_settings(tx, tenant_id).await?)
                } else {
                    None
                };
                let action = settings.as_ref().map(|v| v.action);
                let auto_remote = action == Some(VitalsOutOfRangeAction::AutoRemote);
                let interrupt = off && !auto_remote;
                let escalate = if auto_remote {
                    Some(if bp_off {
                        BP_OVER_TOLERANCE_REASON
                    } else {
                        TEMPERATURE_OVER_TOLERANCE_REASON
                    })
                } else {
                    (auto && !off && stand_missing && !dev_axis).then_some(STAND_BP_MISSING_REASON)
                };
                // 値の置き場の測定に先に書く (セッションの応答はその測定から読む)。測定を持たない古いセッションは、
                // 開始の口と同じ started の測定を作って結ぶ
                let mid: Uuid = match cur.measurement_id {
                    Some(mid) => mid,
                    None => {
                        let device: Option<String> = None;
                        let mid: Uuid = tx
                            .query_typed_one(
                                sql::START_MEASUREMENT,
                                &[
                                    (&tenant_id, Type::UUID),
                                    (&cur.employee_id, Type::UUID),
                                    (&device, Type::TEXT),
                                ],
                            )
                            .await?
                            .get(0);
                        tx.execute_typed(
                            sql::SET_MEASUREMENT,
                            &[
                                (&mid, Type::UUID),
                                (&id, Type::UUID),
                                (&tenant_id, Type::UUID),
                            ],
                        )
                        .await?;
                        mid
                    }
                };
                tx.execute_typed(
                    sql::MEDICAL_TO_MEASUREMENT,
                    &[
                        (&body.temperature, Type::FLOAT8),
                        (&bp.0, Type::INT4),
                        (&bp.1, Type::INT4),
                        (&bp.2, Type::INT4),
                        (&measured_at, Type::TIMESTAMPTZ),
                        (&body.medical_manual_input, Type::BOOL),
                        (&mid, Type::UUID),
                        (&tenant_id, Type::UUID),
                        (&bp_at, Type::TIMESTAMPTZ),
                    ],
                )
                .await?;
                // セッションは段だけ進める (値は測定に書いた。応答の値はその測定から読む)
                let s = one(
                    tx,
                    sql::UPDATE_MEDICAL,
                    &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
                )
                .await?;
                // 許容外の中断は安全判定の中断と同じ書き方 (判定の failed_items に体温・血圧の項目が入り、それが印になる)
                if interrupt {
                    let judgment = safety_judgment(&s, bl.as_ref(), at);
                    let reason = vitals_reason(&judgment.failed_items);
                    // `cancel` は中断と同時に中断で終了。理由・代替措置 (業務前 二十 タ) は企業設定の文、空なら既定文
                    let close = settings
                        .filter(|v| v.action == VitalsOutOfRangeAction::Cancel)
                        .map(|v| vitals_cancel_texts(&v, reason));
                    return interrupt_by_judgment(tx, tenant_id, id, judgment, reason, close, at, &log)
                        .await;
                }
                let Some(reason) = escalate else {
                    return Ok(Flow::Session(Box::new(s), Vec::new()));
                };
                let reason = reason.to_owned();
                let s = one(
                    tx,
                    sql::ESCALATE,
                    &[
                        (&reason, Type::TEXT),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                // 許容外の切り替え (許容外の語で切り替わるのは企業設定 ② 自動で遠隔だけ) は運行管理者へ知らせる (測定台の血圧が
                // 無い切り替えは知らせない)。安全判定の不合格も出すが、同じ出来事のメールは tenko_escalated が出すので mail: false
                let mut events = Vec::new();
                if escalated_for_vitals(Some(&reason)) {
                    events.push(escalated_event(tx, &s, &reason, at).await?);
                    let judgment = safety_judgment(&s, bl.as_ref(), at);
                    let name = employee_name(tx, tenant_id, s.employee_id).await?;
                    events.push(safety_judgment_fail(
                        &s,
                        name,
                        &judgment.failed_items,
                        at,
                        Mail::Off,
                    ));
                }
                // 体温なしで受けた点呼は、遠隔点呼として体温を測るところから
                let s = back_to_medical_if_no_temperature(tx, s).await?;
                Ok(Flow::Session(Box::new(s), events))
            })
        },
    )
    .await
}

/// 企業設定 `tenko_settings.vitals_out_of_range_action` (alc-migrations 260) の 3 値。体温・血圧が許容幅外の自動点呼の動き
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VitalsOutOfRangeAction {
    /// 中断し、キオスクが「遠隔点呼へ移行」と「中断」を出す (既定)
    Interrupt,
    /// 中断せず遠隔点呼へ直行する
    AutoRemote,
    /// 選ばせず中断で終える。中断の記録は [`Self::Interrupt`] と同じで、中断と同時に「中断で終了」
    /// (`interrupt_closed_at`。alc-migrations 262) も入る (運行管理者の確認待ちの枠に出さない)
    Cancel,
}

impl VitalsOutOfRangeAction {
    /// 列の値から。CHECK で 3 値に限るが、知らない値は既定の中断に倒す
    pub fn from_db(v: &str) -> Self {
        match v {
            "auto_remote" => Self::AutoRemote,
            "cancel" => Self::Cancel,
            _ => Self::Interrupt,
        }
    }
}

/// 企業設定の体温・血圧の許容幅外の扱い ([`sql::VITALS_OUT_OF_RANGE_ACTION`])
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VitalsSettings {
    /// 許容幅外のときの動き (行が無ければ `interrupt`)
    pub action: VitalsOutOfRangeAction,
    /// `cancel` で自動で中断で終了にするときの理由 (alc-migrations 265。空・空白だけは None = 既定文)
    pub cancel_reason: Option<String>,
    /// 同じく代替措置の内容 (同上)
    pub cancel_alternative_measure: Option<String>,
}

/// ③ 中止 (企業設定 `cancel`) で自動で中断で終了にした点呼の理由の既定文の頭 (後ろに ` (<理由の語>)` を付ける)
pub const VITALS_CANCEL_DEFAULT_REASON: &str = "体温・血圧が平時の値から外れたため自動で中止";

/// ③ 中止で自動で中断で終了にした点呼の代替措置の既定文
pub const VITALS_CANCEL_DEFAULT_ALTERNATIVE_MEASURE: &str =
    "点呼を中止。必要な場合は新規に点呼を行う";

/// ③ 中止で自動で中断で終了にする点呼の (理由, 代替措置) (業務前 二十 タ)。企業設定の文があればそれ、空なら既定文。
/// 理由の既定文には外れた項目の語 ([`vitals_reason`]。体温か血圧) を括弧で付ける (語が無ければ付けない)
pub fn vitals_cancel_texts(settings: &VitalsSettings, word: Option<&str>) -> (String, String) {
    let reason = settings
        .cancel_reason
        .clone()
        .unwrap_or_else(|| match word {
            Some(w) => format!("{VITALS_CANCEL_DEFAULT_REASON} ({w})"),
            None => VITALS_CANCEL_DEFAULT_REASON.to_owned(),
        });
    let alternative = settings
        .cancel_alternative_measure
        .clone()
        .unwrap_or_else(|| VITALS_CANCEL_DEFAULT_ALTERNATIVE_MEASURE.to_owned());
    (reason, alternative)
}

/// 企業設定「許容幅外のときの動き」と `cancel` の理由・代替措置を 1 回で読む ([`sql::VITALS_OUT_OF_RANGE_ACTION`])
async fn vitals_settings(tx: &TenantTx<'_>, tenant_id: Uuid) -> Result<VitalsSettings, Error> {
    Ok(tx
        .query_typed_opt(sql::VITALS_OUT_OF_RANGE_ACTION, &[(&tenant_id, Type::UUID)])
        .await?
        .map_or(
            VitalsSettings {
                action: VitalsOutOfRangeAction::Interrupt,
                cancel_reason: None,
                cancel_alternative_measure: None,
            },
            |r| VitalsSettings {
                action: VitalsOutOfRangeAction::from_db(r.get::<_, &str>(0)),
                cancel_reason: clean(r.get(1)),
                cancel_alternative_measure: clean(r.get(2)),
            },
        ))
}

/// 安全判定で中断する (status = interrupted・`interrupted_at`・判定を書き、点呼の記録を作って閉じる)。webhook
/// `tenko_interrupted` (`data.failed_items`。体温・血圧の許容外で中断したときは `data.reason` に理由の語も) を渡す。
/// `close` が在れば中断と同時に「中断で終了」にし、その (理由, 代替措置) を書く (企業設定 `cancel` の許容幅外。運行管理者の
/// 確認待ちの枠に出さない。ユーザー決定 2026-12-15。終了者は点呼の責任者 ([`sql::UPDATE_SAFETY_JUDGMENT`])。Refs alc-app#676)
#[allow(clippy::too_many_arguments)]
async fn interrupt_by_judgment(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
    judgment: SafetyJudgment,
    reason: Option<&str>,
    close: Option<(String, String)>,
    at: DateTime<Utc>,
    log: &crate::LogSink,
) -> Result<Flow, Error> {
    let next = "interrupted";
    let interrupted_at = Some(at);
    let judgment_json = serde_json::to_value(&judgment).expect("判定は JSON にできる");
    let closing = close.is_some();
    let (close_reason, close_alternative) = close.unzip();
    let args: [Arg<'_>; 8] = [
        (&next, Type::TEXT),
        (&judgment_json, Type::JSONB),
        (&interrupted_at, Type::TIMESTAMPTZ),
        (&id, Type::UUID),
        (&tenant_id, Type::UUID),
        (&closing, Type::BOOL),
        (&close_reason, Type::TEXT),
        (&close_alternative, Type::TEXT),
    ];
    let s = match close_with_record(tx, one(tx, sql::UPDATE_SAFETY_JUDGMENT, &args), log).await? {
        Ok(s) => s,
        Err(e) => return Ok(Flow::Failed(e)),
    };
    let name = employee_name(tx, tenant_id, s.employee_id).await?;
    let mut data = json!({
        "session_id": s.id,
        "employee_id": s.employee_id,
        "employee_name": name.clone().unwrap_or_default(),
        "failed_items": judgment.failed_items,
        "responsible_manager_name": s.responsible_manager_name,
        "tenko_type": s.tenko_type,
    });
    if let Some(reason) = reason {
        data["reason"] = json!(reason);
    }
    // 同じ出来事 (安全判定の不合格) のメールは不合格のイベントが出す。中断は mail: false (企業設定 ① 中断・③ 中止とも)
    let payload = json!({
        "event": TENKO_INTERRUPTED,
        "timestamp": at,
        "tenant_id": tenant_id,
        "data": data,
        "mail": false,
    });
    let fail = safety_judgment_fail(&s, name, &judgment.failed_items, at, Mail::On);
    Ok(Flow::Session(
        Box::new(s),
        vec![fail, Event::new(TENKO_INTERRUPTED, payload)],
    ))
}

/// 許容外で中断した点呼を遠隔点呼へ切り替えたことを運行管理者へ知らせる webhook `tenko_escalated` (`data`: session_id・
/// employee_id・employee_name・tenko_type・reason・測った systolic/diastolic/temperature・baseline_*。値の無い欄は省く)
async fn escalated_event(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    reason: &str,
    at: DateTime<Utc>,
) -> Result<Event, Error> {
    let bl = health_baseline(tx, s.tenant_id, s.employee_id).await?;
    let name = employee_name(tx, s.tenant_id, s.employee_id).await?;
    let data: serde_json::Map<String, Value> = [
        ("session_id", json!(s.id)),
        ("employee_id", json!(s.employee_id)),
        ("employee_name", json!(name.unwrap_or_default())),
        ("tenko_type", json!(s.tenko_type)),
        ("reason", json!(reason)),
        ("systolic", json!(s.systolic)),
        ("diastolic", json!(s.diastolic)),
        ("temperature", json!(s.temperature)),
        (
            "baseline_systolic",
            json!(bl.as_ref().map(|b| b.baseline_systolic)),
        ),
        (
            "baseline_diastolic",
            json!(bl.as_ref().map(|b| b.baseline_diastolic)),
        ),
        (
            "baseline_temperature",
            json!(bl.as_ref().map(|b| b.baseline_temperature)),
        ),
    ]
    .into_iter()
    .filter(|(_, v)| !v.is_null())
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    let payload = json!({
        "event": ESCALATED_EVENT,
        "timestamp": at,
        "tenant_id": s.tenant_id,
        "data": data,
    });
    Ok(Event::new(ESCALATED_EVENT, payload))
}

/// 体温・血圧の許容外で中断した点呼を、乗務員の「遠隔点呼へ移行」で続ける。自己申告の段へ戻し ([`sql::REOPEN_FOR_REMOTE`])、
/// 遠隔点呼へ切り替え ([`sql::ESCALATE`]。理由は中断の理由の語)、`tenko_escalated` を渡し、中断から抜けたことを
/// `tenko_resume_events` に 1 行 (kind `self`・本人確認の方法なし・理由と氏名は [`DRIVER_ESCALATE_REASON`] /
/// [`DRIVER_ESCALATE_BY_NAME`]。運行管理者の再開の列 `resumed_*` は書かない)。測定が有効時間を過ぎていれば測り直しから
async fn escalate_from_vitals_interrupt(
    tx: &TenantTx<'_>,
    tenant_id: Uuid,
    id: Uuid,
    vitals: &'static str,
    at: DateTime<Utc>,
) -> Result<Flow, Error> {
    // 中断中 (A) でなければ 0 行 (口の判定と二重の守り)。そのときは切り替えずに断る
    let reopened = tx
        .execute_typed(
            sql::REOPEN_FOR_REMOTE,
            &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
        )
        .await?;
    if reopened == 0 {
        return Ok(session_interrupted());
    }
    let reason = vitals.to_owned();
    let s = one(
        tx,
        sql::ESCALATE,
        &[
            (&reason, Type::TEXT),
            (&id, Type::UUID),
            (&tenant_id, Type::UUID),
        ],
    )
    .await?;
    let event = escalated_event(tx, &s, &reason, at).await?;
    let s = back_to_medical_if_expired(tx, s, at).await?;
    // 体温なしで中断した点呼は、遠隔点呼として体温を測るところから (自己申告へ進めない)
    let s = back_to_medical_if_no_temperature(tx, s).await?;
    insert_resume_event(
        tx,
        &s,
        &s.status,
        ResumeEvent {
            kind: "self",
            reason: DRIVER_ESCALATE_REASON,
            by: None,
            by_name: Some(DRIVER_ESCALATE_BY_NAME),
            identity_method: None,
        },
    )
    .await?;
    Ok(Flow::Session(Box::new(s), vec![event]))
}

async fn escalate_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<Escalate>,
) -> Response {
    let at = now(&state);
    let reason = body.reason.trim().to_owned();
    if reason.is_empty() || reason.chars().count() > MAX_ESCALATE_REASON_LEN {
        return StatusCode::BAD_REQUEST.into_response();
    }
    run(
        state,
        tenant_id,
        dev.get(),
        "session escalate",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                // 業務前の自動点呼だけ。終了済みは弾く
                if cur.tenko_type != "pre_operation"
                    || cur.tenko_method != AUTO
                    || matches!(cur.status.as_str(), "completed" | "cancelled")
                {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 中断の点呼で受けるのは中断中 (A) だけ。再開済み (B)・子で続けた親 (C。親は再開の欄を持つので子を
                // 見なくても B と同じく弾かれる)・中断で終了 (D) は 409 (終わった点呼を生き返らせない。Refs alc-app#676)
                let p = phase(&cur, false);
                if p.is_interrupt() && p != TenkoPhase::Interrupted {
                    return Ok(session_interrupted());
                }
                // 体温・血圧の許容外で中断した点呼で乗務員が「遠隔点呼へ移行」を選んだ: 自己申告の段へ戻して遠隔点呼へ
                // 切り替える (同じ transaction)。理由は本文ではなく中断の理由の語 ([`escalated_for_vitals`] が見る)
                if let Some(vitals) = interrupted_for_vitals(&cur) {
                    return escalate_from_vitals_interrupt(tx, tenant_id, id, vitals, at).await;
                }
                let s = one(
                    tx,
                    sql::ESCALATE,
                    &[
                        (&reason, Type::TEXT),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                Ok(Flow::Session(Box::new(s), Vec::new()))
            })
        },
    )
    .await
}

async fn instruction_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
) -> Response {
    let at = now(&state);
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev.get(),
        "session instruction",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if cur.status != "instruction_pending" {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 業務前は車両番号が入るまで終えない (業務前 二十 ハ)。遠隔点呼も同じ (記録事項 (3) の
                // 事業用自動車を識別できる表示。キオスクは遠隔点呼でも車両番号の段を挟む。alc-app#778)
                if cur.tenko_type == "pre_operation"
                    && clean(cur.vehicle_number.as_deref()).is_none()
                {
                    return Ok(Flow::Api(bad_request(
                        "vehicle_required",
                        "車両番号を登録してから点呼を終えてください",
                    )));
                }
                let next = finished_status(&cur.tenko_method, cur.schedule_id);
                let args: [Arg<'_>; 3] = [
                    (&next, Type::TEXT),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                ];
                // 判定待ちは記録を書かない (判定で書く)。遠隔点呼なら着信を知らせる
                if next != "completed" {
                    let s = one(tx, sql::CONFIRM_INSTRUCTION, &args).await?;
                    let event = remote_pending_event(tx, &cur.tenko_method, &s).await?;
                    return Ok(Flow::Session(Box::new(s), event.into_iter().collect()));
                }
                let s = match close_with_record(tx, one(tx, sql::CONFIRM_INSTRUCTION, &args), &log)
                    .await?
                {
                    Ok(s) => s,
                    Err(e) => return Ok(Flow::Failed(e)),
                };
                let event = on_close(tx, &s, at, Mail::On).await?;
                Ok(Flow::Session(Box::new(s), event.into_iter().collect()))
            })
        },
    )
    .await
}

async fn report_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SubmitReport>,
) -> Response {
    // 両項目とも必須 (テキストか「報告なし」)
    if body.vehicle_road_status.trim().is_empty() || body.driver_alternation.trim().is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let at = now(&state);
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev.get(),
        "session report",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if cur.tenko_type != "post_operation" || cur.status != "report_pending" {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                let pending = instruction(tx, tenant_id, cur.schedule_id).await?.is_some();
                let next = if pending {
                    "instruction_pending"
                } else {
                    finished_status(&cur.tenko_method, cur.schedule_id)
                };
                let completed_at = (next == "completed").then_some(at);
                let args: [Arg<'_>; 8] = [
                    (&next, Type::TEXT),
                    (&body.vehicle_road_status, Type::TEXT),
                    (&body.driver_alternation, Type::TEXT),
                    (&body.vehicle_road_audio_url, Type::TEXT),
                    (&body.driver_alternation_audio_url, Type::TEXT),
                    (&completed_at, Type::TIMESTAMPTZ),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                ];
                let s = if next == "completed" {
                    match close_with_record(tx, one(tx, sql::UPDATE_REPORT, &args), &log).await? {
                        Ok(s) => s,
                        Err(e) => return Ok(Flow::Failed(e)),
                    }
                } else {
                    one(tx, sql::UPDATE_REPORT, &args).await?
                };
                let payload = json!({
                    "event": "report_submitted",
                    "timestamp": at,
                    "tenant_id": tenant_id,
                    "data": {
                        "session_id": s.id,
                        "employee_id": s.employee_id,
                        "vehicle_road_status": body.vehicle_road_status,
                        "driver_alternation": body.driver_alternation,
                        "vehicle_road_audio_url": body.vehicle_road_audio_url,
                        "driver_alternation_audio_url": body.driver_alternation_audio_url,
                    }
                });
                // 遠隔点呼を判定待ちにしたら、運行報告の後に着信も知らせる
                let remote = remote_pending_event(tx, &cur.tenko_method, &s).await?;
                // 完了したら tenko_completed も (運行報告の後)
                let done = on_close(tx, &s, at, Mail::On).await?;
                let events = std::iter::once(Event::new("report_submitted", payload))
                    .chain(remote)
                    .chain(done)
                    .collect();
                Ok(Flow::Session(Box::new(s), events))
            })
        },
    )
    .await
}

async fn cancel_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(body): Json<Cancel>,
) -> Response {
    // 運行管理者 (管理者ログインか運行管理者の鍵。`resume` と同じ見方)。キオスクの鍵は当たらない
    let manager = user.is_some() || dev.is_tenko_manager();
    let at = now(&state);
    let log = state.log.clone();
    let alternative_measure = clean(body.alternative_measure.as_deref());
    run(
        state,
        tenant_id,
        dev.get(),
        "session cancel",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                // 判定待ちは乗務員の側が終わっている (閉じるのは運行管理者の判定)。ただし遠隔点呼の判定待ちは
                // 運行管理者を通話で呼んでいる間なので、出ないときに乗務員がやめられる (2026-11-01 ユーザー決定)。
                // IT点呼 の判定待ちを取り消せるのは運行管理者だけ (通話に出られなかった点呼など。
                // 2026-12-31 ユーザー決定。Refs ippoan/alc-app#1340)。ほか (切り替えた対面点呼) は誰も取り消せない
                let closed = matches!(cur.status.as_str(), "completed" | "cancelled");
                let judging = cur.status == JUDGMENT_PENDING
                    && cur.tenko_method != REMOTE
                    && !(manager && cur.tenko_method == TENKO_METHOD_IT);
                if closed || judging {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 中断の点呼 (中断中・再開済み・子で続けた親・中断で終了) は取り消さない (中断の記録を上書きしない。
                // 終えるのは close-interrupted。ユーザー決定 2026-12-16。Refs alc-app#676)。受けるのは進行中と、遠隔点呼・IT点呼の判定待ち
                if phase(&cur, false).is_interrupt() {
                    return Ok(session_interrupted());
                }
                let args: [Arg<'_>; 4] = [
                    (&body.reason, Type::TEXT),
                    (&alternative_measure, Type::TEXT),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                ];
                let s = match close_with_record(tx, one(tx, sql::CANCEL, &args), &log).await? {
                    Ok(s) => s,
                    Err(e) => return Ok(Flow::Failed(e)),
                };
                // やり直し (直後に新しい点呼が始まる。異常ではない) の取消はメールしない (Webhook は渡す)
                let restart = body.reason.as_deref() == Some(RESTART_CANCEL_REASON);
                if restart {
                    tx.execute_typed(
                        sql::RELEASE_SCHEDULE,
                        &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
                    )
                    .await?;
                }
                let mail = if restart { Mail::Off } else { Mail::On };
                let event = on_close(tx, &s, at, mail).await?;
                Ok(Flow::Session(Box::new(s), event.into_iter().collect()))
            })
        },
    )
    .await
}

async fn self_declaration_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SubmitSelfDeclaration>,
) -> Response {
    let at = now(&state);
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev.get(),
        "session self-declaration",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if cur.tenko_type != "pre_operation" || cur.status != "self_declaration_pending" {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 体温・血圧の項目を免除する点呼 (下の excuse_vitals) でも、体温が測定に無いまま判定しない (業務前 七。
                // 体温・血圧の段へ戻して測らせる。Refs ippoan/alc-app#676)
                if escalated_for_vitals(cur.remote_escalation_reason.as_deref())
                    && needs_temperature(&cur)
                {
                    let s = back_to_medical_if_no_temperature(tx, cur).await?;
                    return Ok(Flow::Session(Box::new(s), Vec::new()));
                }
                let declaration = serde_json::to_value(SelfDeclaration {
                    illness: body.illness,
                    fatigue: body.fatigue,
                    sleep_deprivation: body.sleep_deprivation,
                    declared_at: at,
                })
                .expect("自己申告は JSON にできる");
                let s = one(
                    tx,
                    sql::UPDATE_SELF_DECLARATION,
                    &[
                        (&declaration, Type::JSONB),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                // 安全判定を続けて行う
                let bl = health_baseline(tx, tenant_id, s.employee_id).await?;
                if bl.is_none() {
                    log("measurements: no health baseline, safety judgment defaults to pass");
                }
                let mut judgment = safety_judgment(&s, bl.as_ref(), at);
                // 体温・血圧の許容外で中断し、遠隔点呼へ切り替えた点呼は、体温・血圧ではもう中断しない
                // (運行管理者は再開の前に確かめ、最後の通話でも確かめる。
                // 疾病・疲労・睡眠不足の申告は今までどおり中断。ユーザー決定 2026-12-14)
                // 運行管理者の再開で作った子の点呼は除かない (体温・血圧を測り直し、また許容外なら中断してよい。
                // ユーザー決定 2026-12-15。Refs alc-app#676)
                if escalated_for_vitals(s.remote_escalation_reason.as_deref()) {
                    judgment.excuse_vitals();
                }
                if judgment.status == "pass" {
                    let next = "daily_inspection_pending";
                    let interrupted_at: Option<DateTime<Utc>> = None;
                    let judgment_json =
                        serde_json::to_value(&judgment).expect("判定は JSON にできる");
                    // 中断しないので中断で終了の 3 列 ($7・$8 と終了者) は変えない (引数の数は合わせて NULL)
                    let close = false;
                    let no_text: Option<String> = None;
                    let args: [Arg<'_>; 8] = [
                        (&next, Type::TEXT),
                        (&judgment_json, Type::JSONB),
                        (&interrupted_at, Type::TIMESTAMPTZ),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                        (&close, Type::BOOL),
                        (&no_text, Type::TEXT),
                        (&no_text, Type::TEXT),
                    ];
                    let s = one(tx, sql::UPDATE_SAFETY_JUDGMENT, &args).await?;
                    return Ok(Flow::Session(Box::new(s), Vec::new()));
                }
                interrupt_by_judgment(tx, tenant_id, id, judgment, None, None, at, &log).await
            })
        },
    )
    .await
}

async fn daily_inspection_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SubmitDailyInspection>,
) -> Response {
    let items = [
        &body.brakes,
        &body.tires,
        &body.lights,
        &body.steering,
        &body.wipers,
        &body.mirrors,
        &body.horn,
        &body.seatbelts,
    ];
    if items.iter().any(|i| *i != "ok" && *i != "ng") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let has_ng = items.iter().any(|i| *i == "ng");
    let at = now(&state);
    let inspection = json!({
        "brakes": body.brakes,
        "tires": body.tires,
        "lights": body.lights,
        "steering": body.steering,
        "wipers": body.wipers,
        "mirrors": body.mirrors,
        "horn": body.horn,
        "seatbelts": body.seatbelts,
        "inspected_at": at,
    });
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev.get(),
        "session daily-inspection",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if cur.tenko_type != "pre_operation" || cur.status != "daily_inspection_pending" {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                let next = if has_ng {
                    "cancelled"
                } else {
                    // 携行品のマスタがあれば携行品の確認、なければ本人確認済み
                    let count: i64 = tx
                        .query_typed_one(sql::COUNT_CARRYING_ITEMS, &[(&tenant_id, Type::UUID)])
                        .await?
                        .get(0);
                    if count > 0 {
                        "carrying_items_pending"
                    } else {
                        "identity_verified"
                    }
                };
                let cancel_reason = has_ng.then(|| INSPECTION_ABORT_REASON.to_owned());
                let completed_at = has_ng.then_some(at);
                let args: [Arg<'_>; 6] = [
                    (&next, Type::TEXT),
                    (&inspection, Type::JSONB),
                    (&cancel_reason, Type::TEXT),
                    (&completed_at, Type::TIMESTAMPTZ),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                ];
                if !has_ng {
                    let s = one(tx, sql::UPDATE_DAILY_INSPECTION, &args).await?;
                    // 携行品の確認が無く、アルコールの段の直前 (本人確認済み) へ進んだときは測定の有効時間を見る
                    let s = if next == "identity_verified" {
                        back_to_medical_if_expired(tx, s, at).await?
                    } else {
                        s
                    };
                    return Ok(Flow::Session(Box::new(s), Vec::new()));
                }
                let s =
                    match close_with_record(tx, one(tx, sql::UPDATE_DAILY_INSPECTION, &args), &log)
                        .await?
                    {
                        Ok(s) => s,
                        Err(e) => return Ok(Flow::Failed(e)),
                    };
                let name = employee_name(tx, tenant_id, s.employee_id).await?;
                let payload = json!({
                    "event": "inspection_ng",
                    "timestamp": at,
                    "tenant_id": tenant_id,
                    "data": {
                        "session_id": s.id,
                        "employee_id": s.employee_id,
                        "employee_name": name.clone().unwrap_or_default(),
                        "inspection": inspection,
                        "responsible_manager_name": s.responsible_manager_name,
                    }
                });
                // 中止の取消は同じ出来事 (日常点検 NG) のメールを inspection_ng が出すので mail: false
                let cancel = cancelled(&s, name, at, Mail::Off);
                Ok(Flow::Session(
                    Box::new(s),
                    vec![Event::new("inspection_ng", payload), cancel],
                ))
            })
        },
    )
    .await
}

async fn carrying_items_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SubmitCarryingItems>,
) -> Response {
    let at = now(&state);
    run(
        state,
        tenant_id,
        dev.get(),
        "session carrying-items",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if cur.status != "carrying_items_pending" {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                let mut results = Vec::with_capacity(body.checks.len());
                for check in &body.checks {
                    let name: String = tx
                        .query_typed_opt(
                            sql::CARRYING_ITEM_NAME,
                            &[(&check.item_id, Type::UUID), (&tenant_id, Type::UUID)],
                        )
                        .await?
                        .map(|r| r.get(0))
                        .unwrap_or_default();
                    let checked_at = check.checked.then_some(at);
                    tx.execute_typed(
                        sql::UPSERT_CARRYING_CHECK,
                        &[
                            (&id, Type::UUID),
                            (&check.item_id, Type::UUID),
                            (&name, Type::TEXT),
                            (&check.checked, Type::BOOL),
                            (&checked_at, Type::TIMESTAMPTZ),
                        ],
                    )
                    .await?;
                    results.push(json!({
                        "item_id": check.item_id,
                        "item_name": name,
                        "checked": check.checked,
                    }));
                }
                let carrying = json!({ "items": results, "checked_at": at });
                let s = one(
                    tx,
                    sql::UPDATE_CARRYING_ITEMS,
                    &[
                        (&carrying, Type::JSONB),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                // アルコールの段の直前: 体温・血圧の測定が有効時間を過ぎていれば測り直しへ戻す
                let s = back_to_medical_if_expired(tx, s, at).await?;
                Ok(Flow::Session(Box::new(s), Vec::new()))
            })
        },
    )
    .await
}

async fn interrupt_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<Reason>,
) -> Response {
    let at = now(&state);
    let log = state.log.clone();
    run(
        state,
        tenant_id,
        dev.get(),
        "session interrupt",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                if is_terminal(&cur.status) {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 中断した点呼はもう続かない (続きは運行管理者の再開の後の子の点呼) ので、ここで点呼の記録を書いて閉じる
                // (安全判定の中断と同じ。書けなければ中断しない)
                let args: [Arg<'_>; 3] = [
                    (&body.reason, Type::TEXT),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                ];
                let s = match close_with_record(tx, one(tx, sql::INTERRUPT, &args), &log).await? {
                    Ok(s) => s,
                    Err(e) => return Ok(Flow::Failed(e)),
                };
                let name = employee_name(tx, tenant_id, s.employee_id).await?;
                let payload = json!({
                    "event": "tenko_interrupted",
                    "timestamp": at,
                    "tenant_id": tenant_id,
                    "data": {
                        "session_id": s.id,
                        "employee_id": s.employee_id,
                        "employee_name": name.unwrap_or_default(),
                        "reason": body.reason,
                        "responsible_manager_name": s.responsible_manager_name,
                        "tenko_type": s.tenko_type,
                    }
                });
                Ok(Flow::Session(
                    Box::new(s),
                    vec![Event::new("tenko_interrupted", payload)],
                ))
            })
        },
    )
    .await
}

/// 運行管理者の再開。再開のたびに `tenko_resume_events` へ 1 行 (kind = `manager`)
async fn resume_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(body): Json<Resume>,
) -> Response {
    // 管理者ログイン (AuthUser が入る) か、運行管理者の鍵だけ通す。キオスクの鍵は弾く (キオスクは self-resume)
    if user.is_none() && !dev.is_tenko_manager() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if body.reason.trim().is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    // 運行管理者の鍵からは NULL のまま (承認した管理者の列なので、ログインの無い席で埋めると嘘になる)
    let by = user.as_ref().map(|Extension(u)| u.user_id);
    // 再開を判断した運行管理者の氏名 (業務前 二十 ヨ)
    let Some(by_name) = manager_name(body.resumed_by_name.as_deref(), user.as_ref().map(|u| &u.0))
    else {
        return bad_request(
            "resumed_by_name_required",
            "再開した運行管理者の氏名は必須です",
        )
        .into_response();
    };
    run(
        state,
        tenant_id,
        dev.get(),
        "session resume",
        false,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(StatusCode::NOT_FOUND.into());
                };
                // 再開できるのは中断したまま、まだ運行管理者が再開していない点呼 (再開済みの点呼をもう一度は 400)。
                // 中断で終了した点呼 (alc-migrations 262) も再開させない
                if cur.status != "interrupted"
                    || manager_resumed(&cur)
                    || cur.interrupt_closed_at.is_some()
                {
                    return Ok(StatusCode::BAD_REQUEST.into());
                }
                // 再開後の段 = 子が始める段。子を始められない点呼 (IT点呼など業務前・業務後でない) は再開の記録だけで
                // 中断のまま (席の鍵はどの点呼方法にも再開を送れる。2026-12-14 ユーザー決定)
                let to = child_start_of(tx, &cur)
                    .await?
                    .map_or("interrupted", |c| c.status);
                // 親は interrupted のまま再開の欄だけ書く。続きはキオスクが本人確認の後に作る子の点呼 (self-resume。
                // 親の測った値を上書きしない。ユーザー決定 2026-12-15。Refs alc-app#676)
                let s = one(
                    tx,
                    sql::RESUME,
                    &[
                        (&body.reason, Type::TEXT),
                        (&by, Type::UUID),
                        (&by_name, Type::TEXT),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                // 再開のたびに 1 行 (書けなければ再開ごと戻す)。再開後の段は子が始める段
                insert_resume_event(
                    tx,
                    &s,
                    to,
                    ResumeEvent {
                        kind: "manager",
                        reason: &body.reason,
                        by,
                        by_name: Some(by_name.as_str()),
                        identity_method: None,
                    },
                )
                .await?;
                // 親の点呼の記録をもう 1 行 (追記。中断した時の行は残す)。中断に至った判定結果 (安全判定・測定値) と
                // 再開を判断した運行管理者の氏名・理由・時刻が同じ行にそろう (業務前 二十 ヨ)。書けなければ再開ごと戻す
                write_record(tx, &s).await?;
                Ok(Flow::Session(Box::new(s), Vec::new()))
            })
        },
    )
    .await
}

/// 再開・中断で終了を判断した運行管理者の氏名 (業務前 二十 ヨ)。本文の値があればそれ、無ければログインの利用者の
/// 名前 (kit の復元は name を空で入れるため、空ならメール)。運行管理者の鍵 (利用者なし) で本文も無ければ None。
/// None を断るかは呼び手が決める (`resume`・`close-interrupted` とも必須で 400)
pub fn manager_name(given: Option<&str>, user: Option<&AuthUser>) -> Option<String> {
    clean(given)
        .or_else(|| user.and_then(|u| clean(Some(&u.name)).or_else(|| clean(Some(&u.email)))))
}

/// 中断した点呼を「中断で終了」(= 従事させない) にする (alc-migrations 262。ユーザー決定 2026-12-15・16。Refs alc-app#676)。
/// status は `interrupted` のまま、時刻・終えた人・理由・代替措置を書き、運行管理者の確認待ちから外す。認可は [`resume_handler`]
/// と同じ (管理者ログインか運行管理者の鍵。キオスクの鍵は 401)。業務前 二十 タ (従事できないと判断した理由と代替措置の内容) の
/// 記録なので、理由と代替措置が空なら 400 `reason_and_alternative_required`、氏名 ([`manager_name`]。運行管理者の席でも
/// 本人確認した運行管理者の名前が画面から来る) が無ければ 400 `closed_by_name_required` (再開と同じ)。閉じたら点呼の記録を
/// 1 行追記する ([`close_with_record`]。中断した時の行は残る。書けなければ閉じない)。webhook は渡さない
async fn close_interrupted_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(body): Json<CloseInterrupted>,
) -> Response {
    if user.is_none() && !dev.is_tenko_manager() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (Some(reason), Some(alternative_measure)) = (
        clean(body.reason.as_deref()),
        clean(body.alternative_measure.as_deref()),
    ) else {
        return bad_request(
            "reason_and_alternative_required",
            "従事できないと判断した理由と代替措置の内容を入れてください。入力欄が無い場合は画面を更新してください",
        )
        .into_response();
    };
    let log = state.log.clone();
    // 運行管理者の鍵からは NULL のまま (resume と同じ)
    let by = user.as_ref().map(|Extension(u)| u.user_id);
    let Some(by_name) = manager_name(body.closed_by_name.as_deref(), user.as_ref().map(|u| &u.0))
    else {
        return bad_request(
            "closed_by_name_required",
            "中断で終了した運行管理者の氏名は必須です",
        )
        .into_response();
    };
    run(
        state,
        tenant_id,
        dev.get(),
        "session close-interrupted",
        true,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(Flow::Api(not_found("session_not_found")));
                };
                // 子の点呼 (再開の続き) が在る点呼は終えない (続きの側で扱う)
                let child: Option<Uuid> = tx
                    .query_typed_one(sql::FAMILY, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                    .await?
                    .get(1);
                // 終えられるのは中断したまま、終了も再開もしていない点呼だけ
                if cur.status != "interrupted"
                    || cur.interrupt_closed_at.is_some()
                    || manager_resumed(&cur)
                    || child.is_some()
                {
                    return Ok(Flow::Api(bad_request(
                        "session_not_closable",
                        "この点呼は中断で終了できません",
                    )));
                }
                // 閉じたら点呼の記録を 1 行追記 (中断した時の行の後に、判定結果 (ヨ) と理由・代替措置・終えた人 (タ) の行)
                let args: [Arg<'_>; 6] = [
                    (&reason, Type::TEXT),
                    (&by, Type::UUID),
                    (&by_name, Type::TEXT),
                    (&id, Type::UUID),
                    (&tenant_id, Type::UUID),
                    (&alternative_measure, Type::TEXT),
                ];
                Ok(
                    match close_with_record(tx, one(tx, sql::CLOSE_INTERRUPTED, &args), &log)
                        .await?
                    {
                        Ok(s) => Flow::Session(Box::new(s), Vec::new()),
                        Err(e) => Flow::Failed(e),
                    },
                )
            })
        },
    )
    .await
}

/// 本人確認の方法として記録する値 (`vein` / `face` だけ。ほかは記録しない)
pub fn known_identity_method(m: Option<&str>) -> Option<&str> {
    m.filter(|m| RESUME_IDENTITY_METHODS.contains(m))
}

/// 点呼の本人確認を 1 行記録する ([`sql::INSERT_IDENTITY_EVENT`])
async fn insert_identity_event(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    phase: &str,
    method: Option<&str>,
    device_id: &Option<String>,
    face_photo_url: &Option<String>,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_IDENTITY_EVENT,
        &[
            (&s.tenant_id, Type::UUID),
            (&s.id, Type::UUID),
            (&s.employee_id, Type::UUID),
            (&phase, Type::TEXT),
            (&method, Type::TEXT),
            (device_id, Type::TEXT),
            (face_photo_url, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// 再開 1 回の記録の中身 ([`sql::INSERT_RESUME_EVENT`])
struct ResumeEvent<'a> {
    kind: &'a str,
    reason: &'a str,
    by: Option<Uuid>,
    by_name: Option<&'a str>,
    identity_method: Option<&'a str>,
}

/// 再開を 1 行記録する (点呼 `s` に付ける)。`resume_to` は再開後の段 (運行管理者の再開は子が始める段、子を作った
/// 自己再開は子の status、遠隔点呼への移行は応答の status。どれも有効時間切れで `medical_pending` へ戻した後の値)
async fn insert_resume_event(
    tx: &TenantTx<'_>,
    s: &TenkoSession,
    resume_to: &str,
    e: ResumeEvent<'_>,
) -> Result<(), tokio_postgres::Error> {
    tx.execute_typed(
        sql::INSERT_RESUME_EVENT,
        &[
            (&s.tenant_id, Type::UUID),
            (&s.id, Type::UUID),
            (&e.kind, Type::TEXT),
            (&e.reason, Type::TEXT),
            (&e.by, Type::UUID),
            (&e.by_name, Type::TEXT),
            (&e.identity_method, Type::TEXT),
            (&resume_to, Type::TEXT),
        ],
    )
    .await?;
    Ok(())
}

/// キオスクの本人確認つきの再開 = 中断した点呼 (親 = `{id}`) に結ぶ子の点呼を作る (alc-migrations 259。ユーザー決定
/// 2026-12-15。Refs alc-app#676)。運行管理者が再開した親だけ受け、子は中断した段 ([`child_start`]) から始める。
/// 親の点呼・測定は変えない。本人確認は子で取り直す。親に `tenko_resume_events` を 1 行 (kind = `self`、resume_to = 子の status)。
/// 応答は子の点呼 ([`ChildSession`])
async fn self_resume_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<Resume>,
) -> Response {
    let reason = body.reason.trim().to_owned();
    if reason.is_empty() {
        return bad_request("reason_required", "再開理由は必須です").into_response();
    }
    let device_id = device_id_from(&headers, &state.log);
    let face_photo_url = clean(body.identity_face_photo_url.as_deref());
    // 本人確認 (業務前 十三): 照合で決まった社員と方法が無ければ受けない (鍵だけでは再開させない)
    let Some(identity) = body
        .identity
        .filter(|i| RESUME_IDENTITY_METHODS.contains(&i.method.as_str()))
    else {
        return bad_request(
            "identity_required",
            "本人確認 (指静脈) をしてから再開してください",
        )
        .into_response();
    };
    let at = now(&state);
    run(
        state,
        tenant_id,
        dev.get(),
        "session self-resume",
        true,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(Flow::Api(not_found("session_not_found")));
                };
                let not_resumable = || {
                    Flow::Api(bad_request(
                        "session_not_resumable",
                        "この点呼は再開できません。新しく点呼をやり直してください",
                    ))
                };
                // 続きを作れるのは中断したままの点呼だけ (古い作りで段へ戻した点呼・終わった点呼は受けない)。
                // 中断で終了した点呼 (alc-migrations 262) も受けない (終了は再開されていない点呼だけなので
                // manager_resumed でも弾かれるが、念のため先に見る)
                if cur.status != "interrupted" || cur.interrupt_closed_at.is_some() {
                    return Ok(not_resumable());
                }
                // 照合で決まった人が点呼の乗務員でなければ再開させない
                if identity.employee_id != cur.employee_id {
                    return Ok(Flow::Api((
                        StatusCode::FORBIDDEN,
                        Json(json!({
                            "error": "identity_mismatch",
                            "message": "本人確認の結果が点呼の乗務員と一致しません。本人の指を置いてください",
                        })),
                    )));
                }
                // 続きから再開できるのは、運行管理者が再開した点呼 (業務前 十二: 判定に至った内容を確かめて再開) だけ。
                // 運転者が自分で止めた点呼は途中から続けさせず、最初からやり直させる (2025/10/6 FAQ)。
                // 管理者の再開は `resumed_by_name` を必ず埋める
                if !manager_resumed(&cur) {
                    return Ok(Flow::Api(bad_request(
                        "manager_resume_required",
                        "運行管理者が再開した点呼だけ続きから再開できます。新しく点呼をやり直してください",
                    )));
                }
                // 親 1 件に子は 1 件 (既に続きがあれば受けない。行は FOR UPDATE で押さえているので並んでも 1 件)
                let family = tx
                    .query_typed_one(sql::FAMILY, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                    .await?;
                let child: Option<Uuid> = family.get(1);
                if child.is_some() {
                    return Ok(not_resumable());
                }
                let Some(start) = child_start_of(tx, &cur).await? else {
                    return Ok(not_resumable());
                };
                // 子の測定: アルコールの後の段は親の測定をそのまま指す。前の段は新しい測定 (測り直しても親の値を変えない)
                let measurement_id = match (start.share_measurement, cur.measurement_id) {
                    (true, Some(mid)) => mid,
                    _ => {
                        let mid: Uuid = tx
                            .query_typed_one(
                                sql::START_MEASUREMENT,
                                &[
                                    (&tenant_id, Type::UUID),
                                    (&cur.employee_id, Type::UUID),
                                    (&device_id, Type::TEXT),
                                ],
                            )
                            .await?
                            .get(0);
                        if let (true, Some(parent_mid)) = (start.copy_vitals, cur.measurement_id) {
                            tx.execute_typed(
                                sql::COPY_VITALS,
                                &[
                                    (&mid, Type::UUID),
                                    (&parent_mid, Type::UUID),
                                    (&tenant_id, Type::UUID),
                                ],
                            )
                            .await?;
                        }
                        mid
                    }
                };
                let s = one(
                    tx,
                    sql::CREATE_CHILD,
                    &[
                        (&start.status, Type::TEXT),
                        (&face_photo_url, Type::TEXT),
                        (&identity.method, Type::TEXT),
                        (&measurement_id, Type::UUID),
                        (&start.keep_declaration, Type::BOOL),
                        (&start.keep_inspection, Type::BOOL),
                        (&start.keep_carrying, Type::BOOL),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                // 予定の消費を親から子へ付け替える (子のやり直しの取消で予定を戻せるように)
                tx.execute_typed(
                    sql::MOVE_CONSUMED_BY,
                    &[
                        (&s.id, Type::UUID),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                    ],
                )
                .await?;
                if start.keep_carrying {
                    tx.execute_typed(
                        sql::COPY_CARRYING_CHECKS,
                        &[(&s.id, Type::UUID), (&id, Type::UUID)],
                    )
                    .await?;
                }
                // 本人確認の記録 (照合した端末・時刻・方法・顔写真。自己点検表 ト①)。子の点呼に付ける
                insert_identity_event(
                    tx,
                    &s,
                    "resume",
                    Some(identity.method.as_str()),
                    &device_id,
                    &face_photo_url,
                )
                .await?;
                // 写した測定が有効時間を過ぎていれば体温・血圧の測り直しから
                let s = back_to_medical_if_expired(tx, s, at).await?;
                // 再開のたびに 1 行 (書けなければ再開ごと戻す)。中断した親に付け、再開後の段は子の status
                insert_resume_event(
                    tx,
                    &cur,
                    &s.status,
                    ResumeEvent {
                        kind: "self",
                        reason: &reason,
                        by: None,
                        by_name: None,
                        identity_method: Some(identity.method.as_str()),
                    },
                )
                .await?;
                Ok(Flow::Child(Box::new(ChildSession {
                    session: s,
                    parent_session_id: id,
                })))
            })
        },
    )
    .await
}

/// 車両番号 `PUT /tenko/sessions/{id}/vehicle` (自己点検表 業務前 二十 ハ)。終わっていないセッションだけ。
/// 車検証の管理番号が car_inspection に一致すればその登録番号 (取得元 `carins`)、
/// 一致しない・無ければ入力の車両番号 (予定の値と同じなら `schedule`、違えば `manual`)。どちらも無ければ 400
async fn vehicle_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
    Json(body): Json<SetVehicle>,
) -> Response {
    let cert_no = clean(body.carins_cert_no.as_deref());
    let typed = clean(body.vehicle_number.as_deref());
    // 乗務員が入力欄に打った値。登録の判定 (vehicle_required) には使わず、列に残すだけ
    let typed_input = clean(body.vehicle_number_typed.as_deref());
    if cert_no.is_none() && typed.is_none() {
        return bad_request(
            "vehicle_required",
            "車検証の番号か車両番号を入力してください",
        )
        .into_response();
    }
    run(
        state,
        tenant_id,
        dev.get(),
        "session vehicle",
        true,
        move |tx| {
            Box::pin(async move {
                let Some(cur) = fetch(tx, tenant_id, id).await? else {
                    return Ok(Flow::Api(not_found("session_not_found")));
                };
                if is_terminal(&cur.status) {
                    return Ok(Flow::Api(bad_request(
                        "session_not_editable",
                        "この点呼は終了しているため車両番号を変更できません",
                    )));
                }
                let found = match cert_no.as_deref() {
                    Some(c) => lookup_expiry(tx, tenant_id, Some(c), None).await?,
                    None => CarinsLookup {
                        expires_on: None,
                        matched_by: "none",
                        car_no: None,
                    },
                };
                // 車検証に一致したときだけ carins の列も埋める (一致しなければ既存の値を保つ)
                let matched = found.car_no.is_some();
                let carins_cert: Option<&str> = cert_no.as_deref().filter(|_| matched);
                let carins_expires: Option<chrono::NaiveDate> =
                    found.expires_on.filter(|_| matched);
                let carins_matched: Option<&str> = matched.then_some(found.matched_by);
                let (vehicle, source) = match found.car_no {
                    Some(car_no) => (car_no, "carins"),
                    None => {
                        let Some(typed) = typed else {
                            return Ok(Flow::Api(bad_request(
                                "vehicle_required",
                                "車検証が見つかりません。車両番号を入力してください",
                            )));
                        };
                        let scheduled: Option<String> = match cur.schedule_id {
                            Some(sid) => tx
                                .query_typed_opt(
                                    sql::SCHEDULE_VEHICLE,
                                    &[(&sid, Type::UUID), (&tenant_id, Type::UUID)],
                                )
                                .await?
                                .and_then(|r| r.get(0)),
                            None => None,
                        };
                        let source = if scheduled.as_deref().map(str::trim) == Some(typed.as_str())
                        {
                            "schedule"
                        } else {
                            "manual"
                        };
                        (typed, source)
                    }
                };
                let s = one(
                    tx,
                    sql::SET_VEHICLE,
                    &[
                        (&vehicle, Type::TEXT),
                        (&source, Type::TEXT),
                        (&carins_cert, Type::TEXT),
                        (&carins_expires, Type::DATE),
                        (&carins_matched, Type::TEXT),
                        (&id, Type::UUID),
                        (&tenant_id, Type::UUID),
                        (&typed_input, Type::TEXT),
                    ],
                )
                .await?;
                Ok(Flow::Session(Box::new(s), Vec::new()))
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_pending_only_when_remote_reaches_judgment() {
        // 遠隔点呼を判定待ちへ進めたときだけ着信を作る。切り替えた対面点呼 (通常点呼 + 予定) も判定待ちになるが作らない
        assert!(remote_pending(REMOTE, JUDGMENT_PENDING));
        assert!(!remote_pending(REMOTE, "completed"));
        assert!(!remote_pending(REMOTE, "instruction_pending"));
        assert!(!remote_pending(TENKO_METHOD_NORMAL, JUDGMENT_PENDING));
        assert!(!remote_pending(AUTO, "completed"));
        assert_eq!(
            finished_status(TENKO_METHOD_NORMAL, Some(Uuid::nil())),
            JUDGMENT_PENDING
        );
    }

    #[test]
    fn stand_bp_preview_json_shape() {
        // キオスク (alc-app) が読む形: 欄名と型を固定する
        let p = StandBpPreview {
            systolic: 130,
            diastolic: 85,
            pulse: None,
            measured_at: DateTime::parse_from_rfc3339("2026-12-13T00:30:00Z")
                .unwrap()
                .with_timezone(&Utc),
            over: true,
        };
        assert_eq!(
            serde_json::to_value(&p).unwrap(),
            json!({ "systolic": 130, "diastolic": 85, "pulse": null, "measured_at": "2026-12-13T00:30:00Z", "over": true })
        );
    }

    #[test]
    fn temperature_baseline_json_shape() {
        // キオスク (alc-app) が読む形
        let b = TemperatureBaseline {
            baseline: 36.5,
            tolerance: 0.5,
        };
        assert_eq!(
            serde_json::to_value(&b).unwrap(),
            json!({ "baseline": 36.5, "tolerance": 0.5 })
        );
    }

    #[test]
    fn vitals_off_table() {
        let tight = EmployeeHealthBaseline {
            temperature_tolerance: 0.0,
            ..base()
        };
        let lower = EmployeeHealthBaseline {
            temperature_tolerance: 0.4,
            ..base()
        };
        let b37 = EmployeeHealthBaseline {
            baseline_temperature: 37.0,
            temperature_tolerance: 0.2,
            ..base()
        };
        let b37_tight = EmployeeHealthBaseline {
            temperature_tolerance: 0.0,
            ..b37.clone()
        };
        let bp = (Some(120), Some(80));
        // (基準値, 最高, 最低, 体温) → (血圧, 体温)
        for (bl, sys, dia, temp, want) in [
            // 体温 36.6 / 基準 36.5 ±0.0 → 外れ、36.5 → 外れない
            (Some(&tight), bp.0, bp.1, Some(36.6), (false, true)),
            (Some(&tight), bp.0, bp.1, Some(36.5), (false, false)),
            // ±0.5 の端ちょうどは外れない
            (Some(&base()), bp.0, bp.1, Some(37.0), (false, false)),
            (Some(&base()), bp.0, bp.1, Some(36.0), (false, false)),
            // 下限側 36.0 / ±0.4 → 外れ
            (Some(&lower), bp.0, bp.1, Some(36.0), (false, true)),
            // 血圧だけ・両方 (最低の下限側も)
            (Some(&base()), Some(131), bp.1, Some(36.5), (true, false)),
            (Some(&base()), bp.0, Some(69), Some(37.1), (true, true)),
            // 値が無ければ外れない
            (Some(&base()), None, None, None, (false, false)),
            // 基準値の行が無い → 外れない
            (None, Some(200), Some(120), Some(39.0), (false, false)),
            // 37.0 ±0.2: 浮動小数の端ちょうど (36.8 − 37.0 = −0.2000…03) は外れない
            (Some(&b37), bp.0, bp.1, Some(36.8), (false, false)),
            (Some(&b37), bp.0, bp.1, Some(36.7), (false, true)),
            (Some(&b37), bp.0, bp.1, Some(37.2), (false, false)),
            (Some(&b37), bp.0, bp.1, Some(37.3), (false, true)),
            // 37.0 ±0.0
            (Some(&b37_tight), bp.0, bp.1, Some(37.0), (false, false)),
            (Some(&b37_tight), bp.0, bp.1, Some(37.1), (false, true)),
            // NaN は外れにしない
            (Some(&b37_tight), bp.0, bp.1, Some(f64::NAN), (false, false)),
        ] {
            assert_eq!(vitals_off(bl, sys, dia, temp), want);
        }
        // 差は 0.1 単位に丸めた値
        let mut failed = Vec::new();
        let diffs = vital_diffs(Some(&b37), None, None, Some(36.8), &mut failed);
        assert_eq!((diffs.temperature_diff, failed.len()), (Some(-0.2), 0));
    }

    #[test]
    fn excuse_vitals_keeps_declarations_and_diffs() {
        let now: DateTime<Utc> = "2026-10-22T22:00:00Z".parse().unwrap();
        let judged = |items: &[&str]| SafetyJudgment {
            status: judgment_status(&items.iter().map(|i| i.to_string()).collect::<Vec<_>>())
                .to_owned(),
            failed_items: items.iter().map(|i| i.to_string()).collect(),
            judged_at: now,
            medical_diffs: Some(MedicalDiffs {
                systolic_diff: Some(30),
                ..MedicalDiffs::default()
            }),
        };
        let mut j = judged(&["systolic", "diastolic", "temperature"]);
        assert_eq!(j.status, "fail");
        j.excuse_vitals();
        assert_eq!((j.status.as_str(), j.failed_items.len()), ("pass", 0));
        assert_eq!(j.medical_diffs.unwrap().systolic_diff, Some(30));
        let mut j = judged(&["temperature", "fatigue"]);
        j.excuse_vitals();
        assert_eq!(
            (j.status.as_str(), j.failed_items),
            ("fail", vec!["fatigue".to_owned()])
        );
        // 切り替えの理由の語で見る (測定台の血圧が無い・手動の切り替えは当たらない)
        assert!(escalated_for_vitals(Some(BP_OVER_TOLERANCE_REASON)));
        assert!(escalated_for_vitals(Some(
            TEMPERATURE_OVER_TOLERANCE_REASON
        )));
        assert!(!escalated_for_vitals(Some(STAND_BP_MISSING_REASON)));
        assert!(!escalated_for_vitals(Some("通話で確認する")));
        assert!(!escalated_for_vitals(None));
    }

    #[test]
    fn vitals_reason_prefers_bp() {
        let items = |v: &[&str]| v.iter().map(|i| i.to_string()).collect::<Vec<_>>();
        assert_eq!(
            vitals_reason(&items(&["temperature", "diastolic"])),
            Some(BP_OVER_TOLERANCE_REASON)
        );
        assert_eq!(
            vitals_reason(&items(&["systolic"])),
            Some(BP_OVER_TOLERANCE_REASON)
        );
        assert_eq!(
            vitals_reason(&items(&["temperature"])),
            Some(TEMPERATURE_OVER_TOLERANCE_REASON)
        );
        // 申告だけの中断は体温・血圧の理由にならない
        assert_eq!(vitals_reason(&items(&["fatigue"])), None);
    }

    #[test]
    fn vitals_cancel_texts_prefers_settings_then_defaults() {
        let set = |r: Option<&str>, a: Option<&str>| VitalsSettings {
            action: VitalsOutOfRangeAction::Cancel,
            cancel_reason: r.map(str::to_owned),
            cancel_alternative_measure: a.map(str::to_owned),
        };
        // 企業設定の文があればそのまま (語は付けない)
        assert_eq!(
            vitals_cancel_texts(
                &set(Some("会社の理由"), Some("会社の措置")),
                Some(BP_OVER_TOLERANCE_REASON)
            ),
            ("会社の理由".to_owned(), "会社の措置".to_owned())
        );
        // 空なら既定文。理由には外れた項目の語を括弧で付ける
        assert_eq!(
            vitals_cancel_texts(&set(None, None), Some(TEMPERATURE_OVER_TOLERANCE_REASON)),
            (
                format!("{VITALS_CANCEL_DEFAULT_REASON} ({TEMPERATURE_OVER_TOLERANCE_REASON})"),
                VITALS_CANCEL_DEFAULT_ALTERNATIVE_MEASURE.to_owned()
            )
        );
        // 片方だけの設定と、語が無いとき
        assert_eq!(
            vitals_cancel_texts(&set(None, Some("会社の措置")), None),
            (
                VITALS_CANCEL_DEFAULT_REASON.to_owned(),
                "会社の措置".to_owned()
            )
        );
    }

    #[test]
    fn identity_method_keeps_only_known() {
        assert_eq!(known_identity_method(Some("vein")), Some("vein"));
        assert_eq!(known_identity_method(Some("face")), Some("face"));
        assert_eq!(known_identity_method(Some("pin")), None);
        assert_eq!(known_identity_method(None), None);
    }

    fn base() -> EmployeeHealthBaseline {
        EmployeeHealthBaseline {
            baseline_systolic: 120,
            baseline_diastolic: 80,
            baseline_temperature: 36.5,
            systolic_tolerance: 10,
            diastolic_tolerance: 10,
            temperature_tolerance: 0.5,
        }
    }

    #[test]
    fn self_declaration_items() {
        let mut f = Vec::new();
        check_self_declaration(&None, &mut f);
        check_self_declaration(&Some(json!({ "something": "else" })), &mut f);
        assert!(f.is_empty());
        let decl = json!({ "illness": true, "fatigue": true, "sleep_deprivation": true, "declared_at": "2026-01-01T00:00:00Z" });
        check_self_declaration(&Some(decl), &mut f);
        assert_eq!(f, vec!["illness", "fatigue", "sleep_deprivation"]);
    }

    #[test]
    fn start_method_is_explicit_not_inferred_from_schedule() {
        use StartMethod::*;
        use StartRefusal::*;
        for dev in [false, true] {
            // 自動点呼: 予定必須 (開発用の端末だけ予定なしでその場の予定)
            assert_eq!(start_method(Some(AUTO), true, dev), Ok(Scheduled));
            assert_eq!(
                start_method(Some(AUTO), false, dev),
                if dev {
                    Ok(DevSchedule)
                } else {
                    Err(ScheduleRequired)
                }
            );
            // 遠隔点呼: 予定を結ばない
            assert_eq!(start_method(Some(REMOTE), false, dev), Ok(Remote));
            assert_eq!(
                start_method(Some(REMOTE), true, dev),
                Err(ScheduleNotAllowedForRemote)
            );
            // 方法なし (古い画面): 予定ありは自動点呼、予定なしは遠隔点呼にせず断る
            assert_eq!(start_method(None, true, dev), Ok(Scheduled));
            assert_eq!(start_method(None, false, dev), Err(ScheduleRequired));
            // 知らない方法
            for sch in [false, true] {
                assert_eq!(
                    start_method(Some("通常点呼"), sch, dev),
                    Err(InvalidTenkoMethod)
                );
                assert_eq!(start_method(Some(""), sch, dev), Err(InvalidTenkoMethod));
            }
        }
    }

    #[test]
    fn start_refusal_names_and_status() {
        assert_eq!(
            StartRefusal::ScheduleRequired.status_and_code(),
            (StatusCode::CONFLICT, "schedule_required")
        );
        assert_eq!(
            StartRefusal::ScheduleNotAllowedForRemote.status_and_code(),
            (StatusCode::BAD_REQUEST, "schedule_not_allowed_for_remote")
        );
        assert_eq!(
            StartRefusal::InvalidTenkoMethod.status_and_code(),
            (StatusCode::BAD_REQUEST, "invalid_tenko_method")
        );
        assert_eq!(
            StartRefusal::ScheduleRequired.message(),
            "自動点呼の予定がありません。運行管理者に予定を入れてもらってください"
        );
        for r in [
            StartRefusal::ScheduleRequired,
            StartRefusal::ScheduleNotAllowedForRemote,
            StartRefusal::InvalidTenkoMethod,
        ] {
            assert!(!r.message().is_empty());
            assert_eq!(r.response().status(), r.status_and_code().0);
        }
    }

    #[test]
    fn dev_auto_schedule_only_for_dev_device_naming_auto() {
        assert!(dev_auto_schedule(true, Some(AUTO)));
        assert!(!dev_auto_schedule(false, Some(AUTO)));
        assert!(!dev_auto_schedule(true, Some(REMOTE)));
        assert!(!dev_auto_schedule(true, None));
    }

    #[test]
    fn vital_diff_reports_both_directions() {
        let mut f = Vec::new();
        assert_eq!(vital_diff(Some(135), 120, 10, "systolic", &mut f), Some(15));
        assert_eq!(
            vital_diff(Some(105), 120, 10, "systolic", &mut f),
            Some(-15)
        );
        assert_eq!(vital_diff(Some(125), 120, 10, "systolic", &mut f), Some(5));
        assert_eq!(vital_diff(None, 120, 10, "systolic", &mut f), None);
        assert_eq!(f, vec!["systolic", "systolic"]);
        let b = base();
        assert_eq!(b.baseline_systolic, 120);
    }

    #[test]
    fn terminal_and_resume_to() {
        for s in ["completed", "cancelled", "interrupted", "judgment_pending"] {
            assert!(is_terminal(s));
        }
        for s in ["identity_verified", "medical_pending", "unexpected"] {
            assert!(!is_terminal(s));
        }
    }

    #[test]
    fn manager_resumed_until_the_kiosk_continues() {
        let mut s = super::super::record::tests::sample_session();
        assert!(!manager_resumed(&s));
        s.resumed_by_name = Some("運行 太郎".into());
        assert!(manager_resumed(&s));
        // 子の点呼 (親の再開の欄と本人確認の方法を写した) がまた中断した
        s.resume_identity_method = Some("vein".into());
        assert!(!manager_resumed(&s));
    }

    #[test]
    fn manager_name_from_body_then_login() {
        let user = |name: &str| AuthUser {
            user_id: Uuid::nil(),
            email: "admin@example.invalid".into(),
            name: name.into(),
            tenant_id: Uuid::nil(),
            tenant_slug: None,
            role: "admin".into(),
        };
        // 本文の値 (前後の空白を落とす) が先、無ければログインの名前、名前が空ならメール
        assert_eq!(
            manager_name(Some(" 運行 太郎 "), Some(&user("管理 花子"))).as_deref(),
            Some("運行 太郎")
        );
        assert_eq!(
            manager_name(Some("  "), Some(&user("管理 花子"))).as_deref(),
            Some("管理 花子")
        );
        assert_eq!(
            manager_name(None, Some(&user(""))).as_deref(),
            Some("admin@example.invalid")
        );
        // 運行管理者の鍵 (ログインなし) で本文も無ければ無し
        assert_eq!(manager_name(None, None), None);
    }

    #[test]
    fn interrupted_stage_only_for_interrupted() {
        let mut s = super::super::record::tests::sample_session();
        s.tenko_type = "pre_operation".into();
        s.medical_measured_at = None;
        // 中断でない点呼は段を出さない
        s.status = "medical_pending".into();
        assert_eq!(interrupted_stage(&s, false), None);
        // 中断した点呼は続きを始める段 (= child_start の status)
        s.status = "interrupted".into();
        assert_eq!(
            interrupted_stage(&s, false).as_deref(),
            Some("medical_pending")
        );
        // 業務前後でない点呼は決まらない
        s.tenko_type = "normal".into();
        assert_eq!(interrupted_stage(&s, true), None);
    }

    #[test]
    fn child_start_by_interrupted_stage() {
        let mut p = super::super::record::tests::sample_session();
        let at = p.started_at;
        p.status = "interrupted".into();
        p.tenko_type = "pre_operation".into();
        p.tenko_method = AUTO.into();
        p.alcohol_result = None;
        let st = |p: &TenkoSession, items: bool| child_start(p, items).map(|c| c.status);
        // 体温が未測定 → 測り直し (写すものなし・新しい測定)
        assert_eq!(
            child_start(&p, true),
            Some(ChildStart {
                status: "medical_pending",
                keep_declaration: false,
                keep_inspection: false,
                keep_carrying: false,
                copy_vitals: false,
                share_measurement: false,
            })
        );
        // 体温・血圧の許容外で中断 → 測り直し
        p.medical_measured_at = at;
        p.safety_judgment = Some(json!({ "status": "fail", "failed_items": ["systolic"] }));
        assert_eq!(st(&p, true), Some("medical_pending"));
        // 自己申告の NG で中断 → 自己申告から (体温・血圧は写す)
        p.self_declaration = Some(json!({ "illness": true }));
        p.safety_judgment = Some(json!({ "status": "fail", "failed_items": ["illness"] }));
        let c = child_start(&p, true).unwrap();
        assert_eq!(
            (c.status, c.copy_vitals, c.keep_declaration),
            ("self_declaration_pending", true, false)
        );
        // 自己申告の段の手前で手動の中断 (判定なし)
        p.self_declaration = None;
        p.safety_judgment = None;
        assert_eq!(st(&p, true), Some("self_declaration_pending"));
        // 日常点検の段 → 自己申告と判定を写す
        p.self_declaration = Some(json!({ "illness": false }));
        p.safety_judgment = Some(json!({ "status": "pass", "failed_items": [] }));
        let c = child_start(&p, true).unwrap();
        assert_eq!(
            (c.status, c.keep_declaration, c.keep_inspection),
            ("daily_inspection_pending", true, false)
        );
        // 携行品の段 (マスタがあるときだけ)。無ければアルコールの段
        p.daily_inspection = Some(json!({ "brakes": "ok" }));
        let c = child_start(&p, true).unwrap();
        assert_eq!(
            (c.status, c.keep_inspection, c.keep_carrying),
            ("carrying_items_pending", true, false)
        );
        let c = child_start(&p, false).unwrap();
        assert_eq!(
            (
                c.status,
                c.keep_carrying,
                c.copy_vitals,
                c.share_measurement
            ),
            ("identity_verified", true, true, false)
        );
        // 指示の確認の段 → 親の測定をそのまま指す
        p.carrying_items_checked = Some(json!([]));
        p.alcohol_result = Some("normal".into());
        let c = child_start(&p, true).unwrap();
        assert_eq!(
            (c.status, c.copy_vitals, c.share_measurement),
            ("instruction_pending", false, true)
        );
        // 最後の段まで済んでいる
        p.instruction_confirmed_at = at;
        assert_eq!(child_start(&p, true), None);
        // 業務後: アルコールの前と後
        p.tenko_type = "post_operation".into();
        assert_eq!(
            child_start(&p, true),
            Some(ChildStart {
                status: "report_pending",
                keep_declaration: false,
                keep_inspection: false,
                keep_carrying: false,
                copy_vitals: false,
                share_measurement: true,
            })
        );
        p.alcohol_result = None;
        let c = child_start(&p, true).unwrap();
        assert_eq!(
            (c.status, c.share_measurement),
            ("identity_verified", false)
        );
        p.report_submitted_at = at;
        assert_eq!(child_start(&p, true), None);
        // 業務前・業務後でない
        p.tenko_type = "normal".into();
        assert_eq!(child_start(&p, true), None);
    }

    #[test]
    fn remote_waits_for_judgment() {
        let sid = Some(Uuid::nil());
        assert_eq!(finished_status("遠隔点呼", None), "judgment_pending");
        assert_eq!(finished_status("自動点呼", sid), "completed");
        // 予定から切り替わった対面点呼だけ判定待ち。測定から作る通常点呼 (予定なし) は完了
        assert_eq!(finished_status("通常点呼", sid), "judgment_pending");
        assert_eq!(finished_status("通常点呼", None), "completed");
    }

    #[test]
    fn medical_expiry_and_clean() {
        let now: DateTime<Utc> = "2026-10-22T22:00:00Z".parse().unwrap();
        let at = |s: &str| s.parse::<DateTime<Utc>>().unwrap();
        // ちょうど有効時間は有効、1 秒過ぎたら過ぎている
        assert!(!medical_expired(at("2026-10-22T21:30:00Z"), 30, now));
        assert!(medical_expired(at("2026-10-22T21:29:59Z"), 30, now));
        // 血圧: 列が NULL = 当日中 (日本時間)。今は 10/23 07:00 JST。10/23 00:00 JST (= 10/22 15:00Z) からは有効、その前は過ぎている。
        // 今より後 (端末の時計のずれ) は有効
        let same_day = BpValidity::from_column(None);
        assert_eq!(same_day, BpValidity::SameDay);
        assert!(!same_day.expired(at("2026-10-22T15:00:00Z"), now));
        assert!(same_day.expired(at("2026-10-22T14:59:59Z"), now));
        assert!(!same_day.expired(at("2026-10-23T03:00:00Z"), now));
        // 分で決めた血圧は体温と同じ比べ方
        let minutes = BpValidity::from_column(Some(30));
        assert_eq!(minutes, BpValidity::Minutes(30));
        assert!(!minutes.expired(at("2026-10-22T21:30:00Z"), now));
        assert!(minutes.expired(at("2026-10-22T21:29:59Z"), now));
        assert_eq!(clean(Some("  品川 ")), Some("品川".to_owned()));
        assert_eq!(clean(Some("  ")), None);
        assert_eq!(clean(None), None);
    }

    #[test]
    fn paging_defaults_and_caps() {
        assert_eq!(paging(None, None), (1, 50, 0));
        assert_eq!(paging(Some(0), Some(500)), (1, 100, 0));
        assert_eq!(paging(Some(3), Some(10)), (3, 10, 20));
    }
}
