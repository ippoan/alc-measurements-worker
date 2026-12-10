//! 遠隔点呼・IT点呼の通話の録画 (rust に無い。Refs ippoan/alc-app#870)。運転者の端末と運行管理者の側の両方が通話を録り、
//! 60 秒ごとに区切った webm を上げる。管理画面の点呼の詳細で一覧・再生する。
//!
//! - `POST /tenko-call-recordings/{session_id}?side=driver|manager&seq=N` — 本文は生の webm (multipart ではない)。
//!   `side` は `driver` か `manager`、`seq` は 0〜9999 の整数 (それ以外・本文が空は 400)。点呼がその tenant に無ければ 404、
//!   遠隔点呼か IT点呼でなければ 409。キー [`object_key`] に `video/webm` で置き、`{"name"}` を返す (200)
//! - `GET /tenko-call-recordings/{session_id}` — 点呼の存在だけを見て (点呼方法は見ない)、キーの接頭辞 [`prefix`] で R2 を
//!   全部引き、`[{name, side, seq, size, uploaded}]` を side・seq の順で返す (形に合わないキーは出さない)
//! - `GET /tenko-call-recordings/{session_id}/{name}` — `name` が [`parse_name`] の形でなければ 400。点呼の検査は一覧と同じ。
//!   配信は顔写真・動画と同じ ([`crate::files::respond_key`]。R2 に無いキーも 500)
//!
//! どれも R2 の binding が無ければ 503。DB は短い transaction で終えてから R2 に触る。エラー応答の本文は空、
//! ログは固定の語だけ (キー・tenant を出さない)。`call-recording/` は R2 の lifecycle で 7 日で消える (コードでは消さない)。
//! 時刻 (ファイル名の `epoch_ms`) は `AppState.now`。

use alc_core_wasm::{DeviceDevSlot, TenantId};
use alc_worker_db::PgClient;
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::files::{respond_key, Media, SharedStore, StoredObject};
use crate::set_device_dev;
use crate::tenko::flow::REMOTE;
use crate::tenko::normal::TENKO_METHOD_IT;
use crate::AppState;

/// 録った側
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Driver,
    Manager,
}

impl Side {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "driver" => Some(Self::Driver),
            "manager" => Some(Self::Manager),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Driver => "driver",
            Self::Manager => "manager",
        }
    }
}

/// `seq` の上限 (ファイル名の 4 桁)
pub const SEQ_MAX: u16 = 9999;

/// `seq` を読む (10 進の数字だけ・0〜[`SEQ_MAX`]。符号・空白・空は `None`)
pub fn parse_seq(s: &str) -> Option<u16> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<u32>()
        .ok()
        .filter(|n| *n <= u32::from(SEQ_MAX))
        .map(|n| n as u16)
}

/// ファイル名 `{side}-{seq:04}-{epoch_ms}.webm`
pub fn file_name(side: Side, seq: u16, epoch_ms: i64) -> String {
    format!("{}-{seq:04}-{epoch_ms}.webm", side.as_str())
}

/// ファイル名を読む (`^(driver|manager)-\d{4}-\d{13}\.webm$` だけ。(side, seq, epoch_ms))
pub fn parse_name(name: &str) -> Option<(Side, u16, i64)> {
    let stem = name.strip_suffix(".webm")?;
    let mut parts = stem.split('-');
    let (side, seq, ms) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || seq.len() != 4 || ms.len() != 13 {
        return None;
    }
    if !ms.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((Side::parse(side)?, parse_seq(seq)?, ms.parse().ok()?))
}

/// 1 つの点呼の録画のキーの接頭辞
pub fn prefix(tenant_id: Uuid, session_id: Uuid) -> String {
    format!("call-recording/{tenant_id}/{session_id}/")
}

/// R2 のキー `call-recording/{tenant_id}/{session_id}/{name}`
pub fn object_key(tenant_id: Uuid, session_id: Uuid, name: &str) -> String {
    format!("{}{name}", prefix(tenant_id, session_id))
}

/// 一覧の 1 件
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Recording {
    pub name: String,
    pub side: Side,
    pub seq: u16,
    pub size: u64,
    pub uploaded: chrono::DateTime<chrono::Utc>,
}

/// R2 の一覧を口の形にする (`prefix` の直下で [`parse_name`] の形のものだけ。side・seq・時刻の順)
pub fn recordings(prefix: &str, objects: Vec<StoredObject>) -> Vec<Recording> {
    let mut out: Vec<Recording> = objects
        .into_iter()
        .filter_map(|o| {
            let name = o.key.strip_prefix(prefix)?;
            let (side, seq, _) = parse_name(name)?;
            Some(Recording {
                name: name.to_owned(),
                side,
                seq,
                size: o.size,
                uploaded: o.uploaded,
            })
        })
        .collect();
    out.sort_by(|a, b| (a.side, a.seq, &a.name).cmp(&(b.side, b.seq, &b.name)));
    out
}

/// 上げる口が受ける点呼方法 (遠隔点呼と IT点呼)
pub fn records_calls(tenko_method: &str) -> bool {
    tenko_method == REMOTE || tenko_method == TENKO_METHOD_IT
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/tenko-call-recordings/{session_id}",
            post(upload).get(list),
        )
        .route("/tenko-call-recordings/{session_id}/{name}", get(fetch))
}

/// 点呼の点呼方法 (その tenant に行が無ければ None)
async fn session_method(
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
                    "SELECT tenko_method FROM alc_api.tenko_sessions WHERE id = $1 AND tenant_id = $2",
                    &[(&id, Type::UUID), (&tenant_id, Type::UUID)],
                )
                .await?
                .map(|r| r.get::<_, String>(0)))
        })
    })
    .await
}

/// R2 の binding (503) → 点呼の点呼方法 (無ければ 404)
async fn store_and_method(
    state: &AppState,
    tenant_id: Uuid,
    dev: DeviceDevSlot,
    session_id: Uuid,
    stage: &str,
) -> Result<(SharedStore, String), StatusCode> {
    let Some(files) = state.files.clone() else {
        (state.log)(&format!(
            "measurements: {stage} failed: storage (unconfigured)"
        ));
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let method = {
        let mut pg = state.pg.lock().await;
        session_method(&mut pg, tenant_id, dev.get(), session_id)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    }
    .ok_or(StatusCode::NOT_FOUND)?;
    Ok((files, method))
}

#[derive(Debug, Deserialize)]
pub struct UploadQuery {
    side: String,
    seq: String,
}

#[derive(Debug, Serialize)]
pub struct Uploaded {
    pub name: String,
}

async fn upload(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(session_id): Path<Uuid>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    body: Bytes,
) -> Result<Json<Uploaded>, StatusCode> {
    let stage = "call-recording upload";
    let Query(q) = query.map_err(|_| StatusCode::BAD_REQUEST)?;
    let side = Side::parse(&q.side).ok_or(StatusCode::BAD_REQUEST)?;
    let seq = parse_seq(&q.seq).ok_or(StatusCode::BAD_REQUEST)?;
    if body.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let (files, method) = store_and_method(&state, tenant_id, dev, session_id, stage).await?;
    if !records_calls(&method) {
        return Err(StatusCode::CONFLICT);
    }
    let name = file_name(side, seq, (state.now)().timestamp_millis());
    let key = object_key(tenant_id, session_id, &name);
    if let Err(e) = files
        .put(&key, body.to_vec(), Media::CallRecording.content_type())
        .await
    {
        (state.log)(&format!("measurements: {stage} failed: storage ({})", e.0));
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(Uploaded { name }))
}

async fn list(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path(session_id): Path<Uuid>,
) -> Result<Json<Vec<Recording>>, StatusCode> {
    let stage = "call-recording list";
    let (files, _) = store_and_method(&state, tenant_id, dev, session_id, stage).await?;
    let prefix = prefix(tenant_id, session_id);
    match files.list(&prefix).await {
        Ok(objects) => Ok(Json(recordings(&prefix, objects))),
        Err(e) => {
            (state.log)(&format!("measurements: {stage} failed: storage ({})", e.0));
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn fetch(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Extension(dev): Extension<DeviceDevSlot>,
    Path((session_id, name)): Path<(Uuid, String)>,
) -> Result<Response, StatusCode> {
    parse_name(&name).ok_or(StatusCode::BAD_REQUEST)?;
    let media = Media::CallRecording;
    let (files, _) = store_and_method(&state, tenant_id, dev, session_id, media.stage()).await?;
    respond_key(
        &state,
        &files,
        &object_key(tenant_id, session_id, &name),
        media,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Uuid = Uuid::from_u128(0x1111_1111_2222_3333_4444_5555_5555_5555);
    const S: Uuid = Uuid::from_u128(0x0a1b_2c3d_4e5f_4a6b_8c7d_9e0f_1a2b_3c4d);
    const MS: i64 = 1_765_331_200_123;

    #[test]
    fn side_and_seq_accept_only_the_documented_values() {
        assert_eq!(Side::parse("driver"), Some(Side::Driver));
        assert_eq!(Side::parse("manager"), Some(Side::Manager));
        for bad in ["", "Driver", "admin", "driver "] {
            assert_eq!(Side::parse(bad), None, "{bad:?}");
        }
        assert_eq!(parse_seq("0"), Some(0));
        assert_eq!(parse_seq("0042"), Some(42));
        assert_eq!(parse_seq("9999"), Some(9999));
        for bad in ["", "10000", "-1", "+1", " 1", "1.0", "x", "99999999999"] {
            assert_eq!(parse_seq(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn names_and_keys_have_the_fixed_shape() {
        let name = file_name(Side::Manager, 7, MS);
        assert_eq!(name, format!("manager-0007-{MS}.webm"));
        assert_eq!(parse_name(&name), Some((Side::Manager, 7, MS)));
        assert_eq!(
            object_key(T, S, &name),
            format!("call-recording/{T}/{S}/manager-0007-{MS}.webm")
        );
        assert_eq!(prefix(T, S), format!("call-recording/{T}/{S}/"));
    }

    #[test]
    fn parse_name_rejects_everything_else() {
        for bad in [
            format!("driver-0001-{MS}.mp4"),
            format!("driver-001-{MS}.webm"),
            format!("driver-00001-{MS}.webm"),
            "driver-0001-176533120012.webm".to_owned(),
            "driver-0001-17653312001234.webm".to_owned(),
            "driver-0001-176533120012x.webm".to_owned(),
            "driver-00x1-1765331200123.webm".to_owned(),
            format!("admin-0001-{MS}.webm"),
            format!("driver-0001-{MS}-x.webm"),
            format!("../driver-0001-{MS}.webm"),
            "driver-0001.webm".to_owned(),
            "driver.webm".to_owned(),
            ".webm".to_owned(),
        ] {
            assert_eq!(parse_name(&bad), None, "{bad:?}");
        }
    }

    #[test]
    fn only_remote_and_it_tenko_record_calls() {
        assert!(records_calls("遠隔点呼"));
        assert!(records_calls("IT点呼"));
        assert!(!records_calls("自動点呼"));
        assert!(!records_calls("通常点呼"));
    }

    #[test]
    fn recordings_keep_the_fixed_shape_and_sort_by_side_then_seq() {
        let p = prefix(T, S);
        let at = chrono::DateTime::from_timestamp_millis(MS).unwrap();
        let obj = |key: String, size| StoredObject {
            key,
            size,
            uploaded: at,
        };
        let got = recordings(
            &p,
            vec![
                obj(format!("{p}manager-0001-{MS}.webm"), 3),
                obj(format!("{p}driver-0002-{MS}.webm"), 2),
                obj(format!("{p}driver-0001-{}.webm", MS + 1), 5),
                obj(format!("{p}driver-0001-{MS}.webm"), 1),
                // 形に合わない・接頭辞の外は出さない
                obj(format!("{p}note.txt"), 9),
                obj(format!("{p}sub/driver-0001-{MS}.webm"), 9),
                obj(format!("call-recording/{T}/other/driver-0001-{MS}.webm"), 9),
            ],
        );
        let names: Vec<(&str, u64)> = got.iter().map(|r| (r.name.as_str(), r.size)).collect();
        assert_eq!(
            names,
            [
                (format!("driver-0001-{MS}.webm").as_str(), 1),
                (format!("driver-0001-{}.webm", MS + 1).as_str(), 5),
                (format!("driver-0002-{MS}.webm").as_str(), 2),
                (format!("manager-0001-{MS}.webm").as_str(), 3),
            ]
        );
        assert_eq!(
            serde_json::to_value(&got[0]).unwrap(),
            serde_json::json!({
                "name": format!("driver-0001-{MS}.webm"),
                "side": "driver",
                "seq": 1,
                "size": 1,
                "uploaded": "2025-12-10T01:46:40.123Z",
            })
        );
    }
}
