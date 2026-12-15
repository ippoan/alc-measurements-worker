//! 顔写真・動画の口 (rust-alc-api の `alc-misc` の measurements.rs の `get_face_photo`・`get_video` の写し)。
//!
//! - `GET /measurements/{id}/face-photo` — R2 の顔写真を返す (`Content-Type: image/jpeg`)
//! - `GET /measurements/{id}/video` — R2 の動画を返す (`Content-Type: video/webm`)
//! - `GET /tenko/identity-events/{id}/face-photo` — 点呼の本人確認 (指静脈の照合) のとき端末のカメラで撮った顔写真
//!   (`tenko_identity_events.face_photo_url`。自己点検表 ト①。Refs ippoan/alc-app#720)。振る舞いは測定の顔写真と同じ
//! - `GET /employees/{id}/face-photo` — 顔の登録のとき撮った社員の顔写真 (`employees.face_photo_url`)。管理者が顔の承認で
//!   本人かを見るため (Refs ippoan/alc-app#975)。消した社員は 404。振る舞いは測定の顔写真と同じ
//!
//! - `GET /tenko/sessions/{id}/report-audio/{kind}` — 業務後点呼の運行報告で録音した音声 (`kind` = `vehicle_road` は
//!   「運行の状況」の `report_vehicle_road_audio_url`、`driver_alternation` は「交替する運転者への通告」の
//!   `report_driver_alternation_audio_url`。それ以外の `kind` は 404)。`Content-Type: audio/webm`。運行管理者の画面で再生する
//!   (Refs yhonda-ohishi-alc/alc-app#676)。振る舞いは測定の顔写真と同じ
//! - `GET /auth-log/{method}/{id}/photo` — 認証の履歴 (alc-vein-worker の `GET /vein/auth-log`) の 1 行の顔写真。`method` =
//!   `vein` は指静脈の照合 (`vein_match_events.photo_url`)、`face` は顔認証 (`face_auth_events.photo_url`)、それ以外は 404。
//!   どちらの表にも dev の列が無いので dev の軸では絞らない (`app.device_dev` を立てない)。運行管理者の画面が出す
//!   (Refs yhonda-ohishi-alc/alc-app#676)。振る舞いは測定の顔写真と同じ
//!
//! どちらも `Cache-Control: private, max-age=3600`、本文は R2 のバイト列。測定を `tenant_id` 付きで取る →
//! 無ければ 404、URL の列 (`face_photo_url` / `video_url`) が NULL でも 404 → URL から R2 のキーを取り出せなければ 500 →
//! R2 の取得に失敗 (オブジェクト無しを含む) しても 500。エラー応答の本文は空 (rust と同じ)。ログは固定の語だけ。
//! R2 の binding が無ければ (ローカルなど) この 2 口だけ 503 (ほかの口は動く)。
//!
//! DB は短い transaction で終えてから R2 を読む (R2 の future は `Send` でないので `tenant_tx` の中で await しない)。
//!
//! # キーの取り出しは rust と違う ([`extract_key`])
//!
//! rust は URL の接頭辞 `{R2_PUBLIC_URL_BASE}/` を剥いでキーにする。だがその既定値には account ID が入り、
//! public repo に書けない。保存時のキーは rust-alc-api の upload.rs で `{tenant_id}/{uuid}.jpg`・
//! `{tenant_id}/blow-video/{uuid}.webm` と決まっているので、この Worker は接頭辞を持たず、**要求の tenant_id で切り出す**。
//! 副作用として、別の tenant の写真・動画を指す URL は読めなくなる (rust より厳しい)。

use std::sync::Arc;

use alc_core_wasm::{DeviceDevSlot, TenantId};
use alc_worker_db::PgClient;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Router};
use futures_util::future::BoxFuture;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::measurements::get_one;
use crate::models::Measurement;
use crate::set_device_dev;
use crate::{AppState, LogSink};

/// R2 の段の失敗。持つのは段の名前だけ (キーやランタイムのエラー文を持たない)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreError(pub &'static str);

/// ファイルの置き場 (Worker では R2 の binding `MEASUREMENTS_R2`、テストではモック)。
/// axum の state と handler が要るので `Send + Sync` で `Send` な future を返す
pub trait FileStore: Send + Sync {
    /// 無いキーも失敗 (rust の `storage.download` と同じく 500 にする)
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, StoreError>>;

    /// 置く ([`crate::upload`] の 3 口)
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        content_type: &'a str,
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// `prefix` で始まるキーを全部 (順は問わない。R2 は cursor で全部回す。通話の録画の一覧)
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<StoredObject>, StoreError>>;
}

pub type SharedStore = Arc<dyn FileStore>;

/// 置き場に在る 1 つ ([`FileStore::list`] が返す。キー・大きさ・置いた時刻)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    pub key: String,
    pub size: u64,
    pub uploaded: chrono::DateTime<chrono::Utc>,
}

/// 口が返す種類 (測定の顔写真・動画と、遠隔点呼の通話の録画 [`crate::call_recording`])
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Media {
    FacePhoto,
    Video,
    /// 通話の録画。キーは保存した URL からではなく口が組み立てる ([`extract_key`] は通さない)
    CallRecording,
    /// 業務後点呼の運行報告の音声 (`{tenant_id}/report-audio/{uuid}.webm`。[`crate::upload`] が置く)
    ReportAudio,
}

impl Media {
    /// ログの段の名前
    pub(crate) fn stage(self) -> &'static str {
        match self {
            Self::FacePhoto => "face-photo",
            Self::Video => "video",
            Self::CallRecording => "call-recording",
            Self::ReportAudio => "report-audio",
        }
    }

    pub(crate) fn content_type(self) -> &'static str {
        match self {
            Self::FacePhoto => "image/jpeg",
            Self::Video | Self::CallRecording => "video/webm",
            Self::ReportAudio => "audio/webm",
        }
    }

    /// キーの `{tenant_id}/` より後ろの (接頭辞, 拡張子)。間に uuid が入る
    /// (rust-alc-api の upload.rs: `{tenant_id}/{uuid}.jpg`・`{tenant_id}/blow-video/{uuid}.webm`)。
    /// 通話の録画は URL から読まないので `None`
    fn shape(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::FacePhoto => Some(("", ".jpg")),
            Self::Video => Some(("blow-video/", ".webm")),
            Self::ReportAudio => Some(("report-audio/", ".webm")),
            Self::CallRecording => None,
        }
    }
}

/// 保存時の uuid の長さ (ハイフン込みの 36 字)
const UUID_LEN: usize = 36;

/// 保存した URL から R2 のキーを取り出す。URL の中で `/{tenant_id}/` が**最後に**現れる位置から後ろ (先頭の `/` は含めない)
/// をキーとし、`{tenant_id}/{uuid}.jpg` (動画は `{tenant_id}/blow-video/{uuid}.webm`) の形に一致するときだけ返す
/// (uuid は小文字の 16 進とハイフンの 36 字)。取り出せなければ `None` (= 呼び手は 500)。
/// 別の tenant の ID で始まる URL・接頭辞だけ・拡張子違い・`..` を含むものは `None`
pub fn extract_key(url: &str, tenant_id: Uuid, media: Media) -> Option<String> {
    let marker = format!("/{tenant_id}/");
    let key = &url[url.rfind(&marker)? + 1..];
    let (prefix, ext) = media.shape()?;
    let name = key
        .strip_prefix(&format!("{tenant_id}/"))?
        .strip_prefix(prefix)?
        .strip_suffix(ext)?;
    let valid = name.len() == UUID_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-');
    valid.then(|| key.to_owned())
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/measurements/{id}/face-photo", get(get_face_photo))
        .route("/measurements/{id}/video", get(get_video))
        .route(
            "/tenko/identity-events/{id}/face-photo",
            get(get_identity_face_photo),
        )
        .route("/employees/{id}/face-photo", get(get_employee_face_photo))
        .route(
            "/tenko/sessions/{id}/report-audio/{kind}",
            get(get_report_audio),
        )
        .route("/auth-log/{method}/{id}/photo", get(get_auth_log_photo))
}

/// 認証の履歴の `method` → 引く文 (表は固定の文から選ぶ。要求の値を SQL に入れない)。知らない `method` は None (= 404)
fn auth_log_photo_sql(method: &str) -> Option<&'static str> {
    match method {
        "vein" => {
            Some("SELECT photo_url FROM alc_api.vein_match_events WHERE id = $1 AND tenant_id = $2")
        }
        "face" => {
            Some("SELECT photo_url FROM alc_api.face_auth_events WHERE id = $1 AND tenant_id = $2")
        }
        _ => None,
    }
}

/// 認証の履歴の 1 行の顔写真の URL (行が無い・写真が無ければ None)。dev の軸は立てない (表に dev の列が無い)
async fn auth_log_photo_url(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
    sql: &'static str,
) -> Result<Option<String>, tokio_postgres::Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            Ok(tx
                .query_typed_opt(sql, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                .await?
                .and_then(|r| r.get::<_, Option<String>>(0)))
        })
    })
    .await
}

async fn get_auth_log_photo(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path((method, id)): Path<(String, Uuid)>,
) -> Result<Response, StatusCode> {
    let stage = "auth-log-photo";
    let sql = auth_log_photo_sql(&method).ok_or(StatusCode::NOT_FOUND)?;
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let url = {
        let mut pg = state.pg.lock().await;
        auth_log_photo_url(&mut pg, tenant_id, id, sql)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    }
    .ok_or(StatusCode::NOT_FOUND)?;
    respond(&state, &files, tenant_id, &url, Media::FacePhoto, stage).await
}

/// 運行報告の音声の `kind` → 引く文 (列名は固定の文から選ぶ。要求の値を SQL に入れない)。知らない `kind` は None (= 404)
fn report_audio_sql(kind: &str) -> Option<&'static str> {
    match kind {
        "vehicle_road" => Some(
            "SELECT report_vehicle_road_audio_url FROM alc_api.tenko_sessions WHERE id = $1 AND tenant_id = $2",
        ),
        "driver_alternation" => Some(
            "SELECT report_driver_alternation_audio_url FROM alc_api.tenko_sessions WHERE id = $1 AND tenant_id = $2",
        ),
        _ => None,
    }
}

/// 点呼の運行報告の音声の URL (点呼が無い・音声が無ければ None)
async fn report_audio_url(
    pg: &mut PgClient,
    tenant_id: Uuid,
    dev: bool,
    id: Uuid,
    sql: &'static str,
) -> Result<Option<String>, tokio_postgres::Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            set_device_dev(tx, dev).await?;
            Ok(tx
                .query_typed_opt(sql, &[(&id, Type::UUID), (&tenant_id, Type::UUID)])
                .await?
                .and_then(|r| r.get::<_, Option<String>>(0)))
        })
    })
    .await
}

async fn get_report_audio(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path((id, kind)): Path<(Uuid, String)>,
) -> Result<Response, StatusCode> {
    let media = Media::ReportAudio;
    let stage = media.stage();
    let sql = report_audio_sql(&kind).ok_or(StatusCode::NOT_FOUND)?;
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let url = {
        let mut pg = state.pg.lock().await;
        report_audio_url(&mut pg, tenant_id, dev.get(), id, sql)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    }
    .ok_or(StatusCode::NOT_FOUND)?;
    respond(&state, &files, tenant_id, &url, media, stage).await
}

/// 社員の顔の登録の写真の URL (社員が居ない・消した・写真が無ければ None)
async fn employee_face_url(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<String>, tokio_postgres::Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            Ok(tx
                .query_typed_opt(
                    "SELECT face_photo_url FROM alc_api.employees WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL",
                    &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
                )
                .await?
                .and_then(|r| r.get::<_, Option<String>>(0)))
        })
    })
    .await
}

async fn get_employee_face_photo(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<Response, StatusCode> {
    let stage = "employee-face-photo";
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let url = {
        let mut pg = state.pg.lock().await;
        employee_face_url(&mut pg, tenant_id, id)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    }
    .ok_or(StatusCode::NOT_FOUND)?;
    respond(&state, &files, tenant_id, &url, Media::FacePhoto, stage).await
}

/// 点呼の本人確認の顔写真の URL (行が無い・写真が無ければ None)
async fn identity_face_url(
    pg: &mut PgClient,
    tenant_id: Uuid,
    dev: bool,
    id: Uuid,
) -> Result<Option<String>, tokio_postgres::Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            set_device_dev(tx, dev).await?;
            Ok(tx
                .query_typed_opt(
                    "SELECT face_photo_url FROM alc_api.tenko_identity_events WHERE id = $1 AND tenant_id = $2",
                    &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
                )
                .await?
                .and_then(|r| r.get::<_, Option<String>>(0)))
        })
    })
    .await
}

async fn get_identity_face_photo(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
) -> Result<Response, StatusCode> {
    let stage = "identity-face-photo";
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let url = {
        let mut pg = state.pg.lock().await;
        identity_face_url(&mut pg, tenant_id, dev.get(), id)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    }
    .ok_or(StatusCode::NOT_FOUND)?;
    respond(&state, &files, tenant_id, &url, Media::FacePhoto, stage).await
}

async fn get_face_photo(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
) -> Result<Response, StatusCode> {
    serve(state, tenant_id, dev, id, Media::FacePhoto, |m| {
        m.face_photo_url
    })
    .await
}

async fn get_video(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(id): Path<Uuid>,
) -> Result<Response, StatusCode> {
    serve(state, tenant_id, dev, id, Media::Video, |m| m.video_url).await
}

/// 保存した URL の写真・動画を R2 から読む (口 [`serve`] と検知メールの添付で同じ手順)。URL → [`extract_key`]
/// (要求の tenant_id で照合。別 tenant の URL は読めない) → [`FileStore::get`]。キーが取れない・R2 の失敗は
/// ログ 1 行 (`stage` と固定の語だけ。URL・キーを出さない) を残して `None`
pub async fn read_media(
    log: &LogSink,
    files: &SharedStore,
    tenant_id: Uuid,
    url: &str,
    media: Media,
    stage: &str,
) -> Option<Vec<u8>> {
    let Some(key) = extract_key(url, tenant_id, media) else {
        log(&format!("measurements: {stage} failed: key"));
        return None;
    };
    fetch(log, files, &key, stage).await
}

/// R2 の `key` を読む。失敗はログ 1 行 (`stage` と固定の語だけ。キーを出さない) を残して `None`
async fn fetch(log: &LogSink, files: &SharedStore, key: &str, stage: &str) -> Option<Vec<u8>> {
    match files.get(key).await {
        Ok(bytes) => Some(bytes),
        Err(e) => {
            log(&format!("measurements: {stage} failed: storage ({})", e.0));
            None
        }
    }
}

async fn serve(
    state: AppState,
    tenant_id: Uuid,
    dev: DeviceDevSlot,
    id: Uuid,
    media: Media,
    pick: fn(Measurement) -> Option<String>,
) -> Result<Response, StatusCode> {
    let stage = media.stage();
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    // DB は短い transaction で終え、lock も離してから R2 を読む
    let measurement = {
        let mut pg = state.pg.lock().await;
        get_one(&mut pg, tenant_id, dev.get(), id)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    };
    let url = measurement.and_then(pick).ok_or(StatusCode::NOT_FOUND)?;
    respond(&state, &files, tenant_id, &url, media, stage).await
}

/// 保存した URL の写真・動画を R2 から読んで返す (読めなければ 500)
async fn respond(
    state: &AppState,
    files: &SharedStore,
    tenant_id: Uuid,
    url: &str,
    media: Media,
    stage: &str,
) -> Result<Response, StatusCode> {
    let bytes = read_media(&state.log, files, tenant_id, url, media, stage).await;
    reply(bytes, media)
}

/// 口が組み立てた R2 の `key` をそのまま読んで返す (通話の録画。読めなければ 500)
pub(crate) async fn respond_key(
    state: &AppState,
    files: &SharedStore,
    key: &str,
    media: Media,
) -> Result<Response, StatusCode> {
    let bytes = fetch(&state.log, files, key, media.stage()).await;
    reply(bytes, media)
}

/// 読めたバイト列を `media` の Content-Type と `Cache-Control` で返す (読めなければ 500)
fn reply(bytes: Option<Vec<u8>>, media: Media) -> Result<Response, StatusCode> {
    let bytes = bytes.ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((
        [
            (header::CONTENT_TYPE, media.content_type()),
            (header::CACHE_CONTROL, "private, max-age=3600"),
        ],
        bytes,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Uuid = Uuid::from_u128(0x1111_1111_2222_3333_4444_5555_5555_5555);

    /// 保存時と同じ形 (小文字の 16 進とハイフンの 36 字) の uuid
    fn u() -> String {
        Uuid::from_u128(0x0a1b_2c3d_4e5f_4a6b_8c7d_9e0f_1a2b_3c4d).to_string()
    }

    fn photo(url: &str) -> Option<String> {
        extract_key(url, T, Media::FacePhoto)
    }

    fn video(url: &str) -> Option<String> {
        extract_key(url, T, Media::Video)
    }

    #[test]
    fn extract_key_takes_the_tail_from_the_tenant_id() {
        let u = u();
        // 接頭辞 (ホスト・bucket の path) は何でもよい。要るのは `/{tenant}/` から後ろの形だけ
        assert_eq!(
            photo(&format!("https://files.example.test/{T}/{u}.jpg")),
            Some(format!("{T}/{u}.jpg"))
        );
        assert_eq!(
            video(&format!(
                "https://files.example.test/base/{T}/blow-video/{u}.webm"
            )),
            Some(format!("{T}/blow-video/{u}.webm"))
        );
    }

    #[test]
    fn extract_key_rejects_other_tenants_and_the_wrong_media() {
        let u = u();
        let other = Uuid::from_u128(1);
        assert_eq!(photo(&format!("https://h.test/{other}/{u}.jpg")), None);
        assert_eq!(
            video(&format!("https://h.test/{other}/blow-video/{u}.webm")),
            None
        );
        // 写真の URL を動画の口へ・動画の URL を写真の口へは通さない
        assert_eq!(video(&format!("https://h.test/{T}/{u}.jpg")), None);
        assert_eq!(
            photo(&format!("https://h.test/{T}/blow-video/{u}.webm")),
            None
        );
    }

    #[test]
    fn extract_key_rejects_malformed_tails() {
        let u = u();
        // tenant が URL に無い・接頭辞だけ
        assert_eq!(photo("https://h.test/x.jpg"), None);
        assert_eq!(photo(&format!("https://h.test/{T}/")), None);
        assert_eq!(video(&format!("https://h.test/{T}/blow-video/")), None);
        // 拡張子違い・uuid の長さ違い・大文字・query
        assert_eq!(photo(&format!("https://h.test/{T}/{u}.png")), None);
        assert_eq!(photo(&format!("https://h.test/{T}/{}.jpg", &u[1..])), None);
        assert_eq!(
            photo(&format!("https://h.test/{T}/{}.jpg", u.to_uppercase())),
            None
        );
        assert_eq!(photo(&format!("https://h.test/{T}/{u}.jpg?x=1")), None);
        // `..` を含む (36 字に収めても字種で落ちる)
        assert_eq!(photo(&format!("https://h.test/{T}/{}..jpg", &u[2..])), None);
        assert_eq!(photo(&format!("https://h.test/{T}/../{u}.jpg")), None);
    }

    #[test]
    fn extract_key_uses_the_last_occurrence_of_the_tenant_id() {
        let u = u();
        // tenant が 2 回出る URL は最後の位置から切る (手前の `/{tenant}/...` を鍵に混ぜない)
        assert_eq!(
            photo(&format!("https://h.test/{T}/dir/{T}/{u}.jpg")),
            Some(format!("{T}/{u}.jpg"))
        );
        // 最後の位置から後ろが形に合わなければ、手前が合っていても通さない
        assert_eq!(photo(&format!("https://h.test/{T}/{u}.jpg/{T}/x")), None);
    }

    #[test]
    fn call_recordings_are_never_read_through_a_stored_url() {
        let u = u();
        assert_eq!(
            extract_key(
                &format!("https://h.test/{T}/{u}.webm"),
                T,
                Media::CallRecording
            ),
            None
        );
        assert_eq!(Media::CallRecording.content_type(), "video/webm");
        assert_eq!(Media::CallRecording.stage(), "call-recording");
    }

    #[test]
    fn report_audio_keys_are_webm_under_report_audio() {
        let u = u();
        let audio = |url: &str| extract_key(url, T, Media::ReportAudio);
        // upload が返す `r2://alc-media/{key}` から取れる
        assert_eq!(
            audio(&format!("r2://alc-media/{T}/report-audio/{u}.webm")),
            Some(format!("{T}/report-audio/{u}.webm"))
        );
        // 動画・写真のキーは音声の口で読まない
        assert_eq!(
            audio(&format!("https://h.test/{T}/blow-video/{u}.webm")),
            None
        );
        assert_eq!(audio(&format!("https://h.test/{T}/{u}.jpg")), None);
        assert_eq!(Media::ReportAudio.content_type(), "audio/webm");
        assert_eq!(Media::ReportAudio.stage(), "report-audio");
    }

    #[test]
    fn report_audio_kinds_are_the_two_report_items() {
        assert!(report_audio_sql("vehicle_road")
            .unwrap()
            .contains("report_vehicle_road_audio_url"));
        assert!(report_audio_sql("driver_alternation")
            .unwrap()
            .contains("report_driver_alternation_audio_url"));
        for k in ["", "video", "report_vehicle_road_audio_url"] {
            assert_eq!(report_audio_sql(k), None);
        }
    }

    #[test]
    fn auth_log_photo_methods_are_vein_and_face() {
        assert!(auth_log_photo_sql("vein")
            .unwrap()
            .contains("alc_api.vein_match_events"));
        assert!(auth_log_photo_sql("face")
            .unwrap()
            .contains("alc_api.face_auth_events"));
        for m in ["", "Vein", "fingerprint", "vein_match_events"] {
            assert_eq!(auth_log_photo_sql(m), None);
        }
    }
}
