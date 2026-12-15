//! 顔写真・動画の 2 口を口から実 DB + R2 のモックまで通す (rust-alc-api の tests/mock_tests/mock_measurements_test.rs の
//! `test_get_face_photo_*`・`test_get_video_*` の 12 件の写し。rust は mock の repo、ここは実 DB と `MockStore`)。
//!
//! 6 つの振る舞い (success・no_url・measurement_not_found・db_error・storage_download_error・extract_key_fails) を
//! 顔写真・動画の両方で、加えて別の tenant の URL (500)・R2 の binding 無し (503)。

mod support;

use measurements::files::SharedStore;
use serde_json::json;
use support::*;
use uuid::Uuid;

/// 2 口の違い (path・保存した列・Content-Type・キーの形)
struct Kind {
    sub: &'static str,
    column: &'static str,
    content_type: &'static str,
    stage: &'static str,
    /// `{uuid}` の前後 (`{tenant}/` より後ろ)
    prefix: &'static str,
    ext: &'static str,
}

const FACE: Kind = Kind {
    sub: "face-photo",
    column: "face_photo_url",
    content_type: "image/jpeg",
    stage: "face-photo",
    prefix: "",
    ext: ".jpg",
};

const VIDEO: Kind = Kind {
    sub: "video",
    column: "video_url",
    content_type: "video/webm",
    stage: "video",
    prefix: "blow-video/",
    ext: ".webm",
};

const BYTES: &[u8] = b"\xff\xd8\xffbytes-from-r2";

impl Kind {
    /// 保存時と同じ形のキー (rust-alc-api の upload.rs)
    fn key(&self, tenant: Uuid) -> String {
        format!("{tenant}/{}{}{}", self.prefix, Uuid::new_v4(), self.ext)
    }

    /// 保存した URL (公開 URL の接頭辞 + キー。接頭辞はこの Worker が見ない)
    fn url(key: &str) -> String {
        format!("https://files.example.test/{key}")
    }

    fn uri(&self, id: &str) -> String {
        format!("/api/measurements/{id}/{}", self.sub)
    }
}

/// 測定を保存し、`kind` の列に `url` を入れて id を返す
async fn measurement_with(app: &App, tenant: Uuid, kind: &Kind, url: Option<&str>) -> String {
    let emp = employee(tenant, "運行者", &Uuid::new_v4().simple().to_string()[..8]).await;
    let mut body = measurement_body(emp, "pass", "2026-09-12T01:00:00Z", false, None);
    if let Some(url) = url {
        body[kind.column] = json!(url);
    }
    let res = call(app, "POST", "/api/measurements", Some(tenant), Some(body)).await;
    assert_eq!(res.status, 201);
    res.json()["id"].as_str().unwrap().to_owned()
}

fn shared(store: &std::sync::Arc<MockStore>) -> SharedStore {
    store.clone()
}

async fn success(kind: Kind) {
    let tenant = tenant().await;
    let key = kind.key(tenant);
    let store = MockStore::with(&key, BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let id = measurement_with(&app, tenant, &kind, Some(&Kind::url(&key))).await;

    let res = call(&app, "GET", &kind.uri(&id), Some(tenant), None).await;
    assert_eq!(res.status, 200);
    assert_eq!(res.headers["content-type"], kind.content_type);
    assert_eq!(res.headers["cache-control"], "private, max-age=3600");
    assert_eq!(res.body, BYTES);
    assert_eq!(store.gets(), [key], "R2 から読むキーは {{tenant}}/... の形");
    assert!(app.logs().is_empty());
}

async fn no_url(kind: Kind) {
    // URL の列が NULL → 404 (本文は空・R2 は読まない)
    let tenant = tenant().await;
    let store = MockStore::with("x", BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let id = measurement_with(&app, tenant, &kind, None).await;

    let res = call(&app, "GET", &kind.uri(&id), Some(tenant), None).await;
    assert_eq!(res.status, 404);
    assert!(res.body.is_empty());
    assert!(store.gets().is_empty());
}

async fn measurement_not_found(kind: Kind) {
    let tenant = tenant().await;
    let store = MockStore::with("x", BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));

    let res = call(
        &app,
        "GET",
        &kind.uri(&Uuid::new_v4().to_string()),
        Some(tenant),
        None,
    )
    .await;
    assert_eq!(res.status, 404);
    assert!(res.body.is_empty());
    assert!(store.gets().is_empty());
}

async fn db_error(kind: Kind) {
    // DB に届かない (接続が切れた) → 500・本文は空・ログは段と kind だけ・R2 は読まない
    let tenant = tenant().await;
    let store = MockStore::with("x", BYTES);
    let app = build_with(broken_client().await, Some(shared(&store)));
    let id = Uuid::new_v4();

    let res = call(&app, "GET", &kind.uri(&id.to_string()), Some(tenant), None).await;
    assert_eq!(res.status, 500);
    assert!(res.body.is_empty());
    let logs = app.logs();
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(
        logs[0].starts_with(&format!("measurements: {} failed: db (", kind.stage)),
        "{}",
        logs[0]
    );
    assert!(!logs[0].contains(&tenant.to_string()) && !logs[0].contains(&id.to_string()));
    assert!(store.gets().is_empty());
}

async fn storage_download_error(kind: Kind) {
    // R2 にオブジェクトが無い (取得の失敗) → 500・本文は空・ログに key も tenant も出ない
    let tenant = tenant().await;
    let key = kind.key(tenant);
    let store = MockStore::with("other-key", BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let id = measurement_with(&app, tenant, &kind, Some(&Kind::url(&key))).await;

    let res = call(&app, "GET", &kind.uri(&id), Some(tenant), None).await;
    assert_eq!(res.status, 500);
    assert!(res.body.is_empty());
    assert_eq!(store.gets(), std::slice::from_ref(&key));
    assert_eq!(
        app.logs(),
        [format!(
            "measurements: {} failed: storage (missing)",
            kind.stage
        )]
    );
}

async fn extract_key_fails(kind: Kind) {
    // 保存した URL から R2 のキーを取り出せない → 500・R2 は読まない・ログは固定
    let tenant = tenant().await;
    let store = MockStore::with("x", BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let id = measurement_with(
        &app,
        tenant,
        &kind,
        Some("https://files.example.test/not-a-key"),
    )
    .await;

    let res = call(&app, "GET", &kind.uri(&id), Some(tenant), None).await;
    assert_eq!(res.status, 500);
    assert!(res.body.is_empty());
    assert!(store.gets().is_empty());
    assert_eq!(
        app.logs(),
        [format!("measurements: {} failed: key", kind.stage)]
    );
}

/// 1 つの振る舞いを顔写真・動画の 2 本の `#[tokio::test]` にする (rust の件名と同じ `test_get_face_photo_*`・`test_get_video_*`)
macro_rules! both {
    ($behavior:ident, $face:ident, $video:ident) => {
        #[tokio::test]
        async fn $face() {
            $behavior(FACE).await
        }

        #[tokio::test]
        async fn $video() {
            $behavior(VIDEO).await
        }
    };
}

both!(success, test_get_face_photo_success, test_get_video_success);
both!(no_url, test_get_face_photo_no_url, test_get_video_no_url);
both!(
    measurement_not_found,
    test_get_face_photo_measurement_not_found,
    test_get_video_measurement_not_found
);
both!(
    db_error,
    test_get_face_photo_db_error,
    test_get_video_db_error
);
both!(
    storage_download_error,
    test_get_face_photo_storage_download_error,
    test_get_video_storage_download_error
);
both!(
    extract_key_fails,
    test_get_face_photo_extract_key_fails,
    test_get_video_extract_key_fails
);

#[tokio::test]
async fn test_other_tenants_url_is_500_and_never_read() {
    // 別の tenant の写真・動画を指す URL (rust は読めたが、この Worker は要求の tenant で切り出すので読まない)
    let tenant_a = tenant().await;
    let tenant_b = tenant().await;
    for kind in [FACE, VIDEO] {
        let other_key = kind.key(tenant_b);
        let store = MockStore::with(&other_key, BYTES);
        let app = build_with(rt_client().await, Some(shared(&store)));
        let id = measurement_with(&app, tenant_a, &kind, Some(&Kind::url(&other_key))).await;

        let res = call(&app, "GET", &kind.uri(&id), Some(tenant_a), None).await;
        assert_eq!(res.status, 500, "{}", kind.sub);
        assert!(res.body.is_empty());
        assert!(
            store.gets().is_empty(),
            "別の tenant のキーを R2 に渡さない"
        );
        // 別の tenant からは測定そのものが見えない (404)
        let res = call(&app, "GET", &kind.uri(&id), Some(tenant_b), None).await;
        assert_eq!(res.status, 404, "{}", kind.sub);
    }
}

#[tokio::test]
async fn test_without_r2_binding_the_two_routes_are_503() {
    // R2 の binding が無い (ローカルなど) → 503。ほかの口は動く
    let app = build_with(rt_client().await, None);
    let tenant = tenant().await;
    for kind in [FACE, VIDEO] {
        let res = call(
            &app,
            "GET",
            &kind.uri(&Uuid::new_v4().to_string()),
            Some(tenant),
            None,
        )
        .await;
        assert_eq!(res.status, 503, "{}", kind.sub);
        assert!(res.body.is_empty());
    }
    assert_eq!(
        app.logs(),
        [
            "measurements: face-photo failed: storage (unconfigured)",
            "measurements: video failed: storage (unconfigured)"
        ]
    );
    let res = call(&app, "GET", "/api/measurements", Some(tenant), None).await;
    assert_eq!(res.status, 200);
}

/// 点呼の本人確認のとき端末のカメラで撮った顔写真 (`GET /api/tenko/identity-events/{id}/face-photo`。自己点検表 ト①。
/// Refs ippoan/alc-app#720): 写真あり → 200 (R2 のバイト列)・写真なし / 行なし → 404・DB に届かない → 500・R2 の binding 無し → 503
#[tokio::test]
async fn identity_event_face_photo() {
    let other = tenant().await;
    let tenant = tenant().await;
    let emp = employee(tenant, "運行者", &Uuid::new_v4().simple().to_string()[..8]).await;
    let key = FACE.key(tenant);
    let (session, with_photo, without) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    admin()
        .await
        .batch_execute(&format!(
            "INSERT INTO alc_api.tenko_sessions (id, tenant_id, employee_id, tenko_type, status) \
             VALUES ('{session}', '{tenant}', '{emp}', 'pre_operation', 'medical_pending'); \
             INSERT INTO alc_api.tenko_identity_events (id, tenant_id, session_id, employee_id, phase, face_photo_url) VALUES \
             ('{with_photo}', '{tenant}', '{session}', '{emp}', 'start', '{url}'), \
             ('{without}', '{tenant}', '{session}', '{emp}', 'resume', NULL);",
            url = Kind::url(&key)
        ))
        .await
        .unwrap();
    let uri = |id: Uuid| format!("/api/tenko/identity-events/{id}/face-photo");

    let store = MockStore::with(&key, BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let res = call(&app, "GET", &uri(with_photo), Some(tenant), None).await;
    assert_eq!(res.status, 200);
    assert_eq!(res.headers["content-type"], "image/jpeg");
    assert_eq!(res.body, BYTES);
    assert_eq!(store.gets(), [key]);
    for id in [without, Uuid::new_v4()] {
        assert_eq!(
            call(&app, "GET", &uri(id), Some(tenant), None).await.status,
            404
        );
    }
    // 別の tenant からは見えない
    assert_eq!(
        call(&app, "GET", &uri(with_photo), Some(other), None)
            .await
            .status,
        404
    );

    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        call(&broken, "GET", &uri(with_photo), Some(tenant), None)
            .await
            .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: identity-face-photo failed: db ("));

    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        call(&no_store, "GET", &uri(with_photo), Some(tenant), None)
            .await
            .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        ["measurements: identity-face-photo failed: storage (unconfigured)"]
    );
}

/// 顔の登録のとき撮った社員の顔写真 (`GET /api/employees/{id}/face-photo`。顔の承認で本人かを見る。Refs ippoan/alc-app#975):
/// 写真あり → 200 (R2 のバイト列)・写真なし / 社員なし / 消した社員 / 別の tenant → 404・DB に届かない → 500・R2 の binding 無し → 503
#[tokio::test]
async fn employee_face_photo() {
    let other = tenant().await;
    let tenant = tenant().await;
    let key = FACE.key(tenant);
    let code = || Uuid::new_v4().simple().to_string()[..8].to_owned();
    let with_photo = employee(tenant, "写真あり", &code()).await;
    let without = employee(tenant, "写真なし", &code()).await;
    let deleted = employee(tenant, "消した人", &code()).await;
    admin()
        .await
        .batch_execute(&format!(
            "UPDATE alc_api.employees SET face_photo_url = '{url}' WHERE id IN ('{with_photo}', '{deleted}'); \
             UPDATE alc_api.employees SET deleted_at = NOW() WHERE id = '{deleted}';",
            url = Kind::url(&key)
        ))
        .await
        .unwrap();
    let uri = |id: Uuid| format!("/api/employees/{id}/face-photo");

    let store = MockStore::with(&key, BYTES);
    let app = build_with(rt_client().await, Some(shared(&store)));
    let res = call(&app, "GET", &uri(with_photo), Some(tenant), None).await;
    assert_eq!(res.status, 200);
    assert_eq!(res.headers["content-type"], "image/jpeg");
    assert_eq!(res.body, BYTES);
    assert_eq!(store.gets(), [key]);
    for id in [without, deleted, Uuid::new_v4()] {
        assert_eq!(
            call(&app, "GET", &uri(id), Some(tenant), None).await.status,
            404
        );
    }
    // 別の tenant からは見えない
    assert_eq!(
        call(&app, "GET", &uri(with_photo), Some(other), None)
            .await
            .status,
        404
    );

    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        call(&broken, "GET", &uri(with_photo), Some(tenant), None)
            .await
            .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: employee-face-photo failed: db ("));

    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        call(&no_store, "GET", &uri(with_photo), Some(tenant), None)
            .await
            .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        ["measurements: employee-face-photo failed: storage (unconfigured)"]
    );
}

/// 業務後点呼の運行報告の音声 (`GET /api/tenko/sessions/{id}/report-audio/{kind}`。Refs yhonda-ohishi-alc/alc-app#676):
/// 音声あり → 200 (audio/webm・R2 のバイト列)・音声なし / 点呼なし / 別の tenant / 知らない kind → 404・
/// DB に届かない → 500・R2 の binding 無し → 503
#[tokio::test]
async fn report_audio() {
    let other = tenant().await;
    let tenant = tenant().await;
    let emp = employee(tenant, "運行者", &Uuid::new_v4().simple().to_string()[..8]).await;
    let audio_key = || format!("{tenant}/report-audio/{}.webm", Uuid::new_v4());
    let (road, alt) = (audio_key(), audio_key());
    let (with_audio, without) = (Uuid::new_v4(), Uuid::new_v4());
    admin()
        .await
        .batch_execute(&format!(
            "INSERT INTO alc_api.tenko_sessions (id, tenant_id, employee_id, tenko_type, status, \
             report_vehicle_road_audio_url, report_driver_alternation_audio_url) VALUES \
             ('{with_audio}', '{tenant}', '{emp}', 'post_operation', 'identity_verified', 'r2://alc-media/{road}', 'r2://alc-media/{alt}'), \
             ('{without}', '{tenant}', '{emp}', 'post_operation', 'identity_verified', NULL, NULL);"
        ))
        .await
        .unwrap();
    let uri = |id: Uuid, kind: &str| format!("/api/tenko/sessions/{id}/report-audio/{kind}");
    let audio: &[u8] = b"\x1a\x45\xdf\xa3audio-bytes";

    let store = std::sync::Arc::new(MockStore::default());
    for (key, bytes) in [(&road, audio), (&alt, &b"alt"[..])] {
        store
            .objects
            .lock()
            .unwrap()
            .insert(key.clone(), bytes.to_vec());
    }
    let app = build_with(rt_client().await, Some(shared(&store)));
    for (kind, body) in [("vehicle_road", audio), ("driver_alternation", &b"alt"[..])] {
        let res = call(&app, "GET", &uri(with_audio, kind), Some(tenant), None).await;
        assert_eq!(res.status, 200);
        assert_eq!(res.headers["content-type"], "audio/webm");
        assert_eq!(res.headers["cache-control"], "private, max-age=3600");
        assert_eq!(res.body, body);
    }
    assert_eq!(store.gets(), [road.clone(), alt.clone()]);
    // 音声なし・点呼なし・知らない kind
    for (id, kind) in [
        (without, "vehicle_road"),
        (without, "driver_alternation"),
        (Uuid::new_v4(), "vehicle_road"),
        (with_audio, "video"),
        (with_audio, "report_vehicle_road_audio_url"),
    ] {
        assert_eq!(
            call(&app, "GET", &uri(id, kind), Some(tenant), None)
                .await
                .status,
            404
        );
    }
    // 別の tenant からは見えない (点呼の行が引けない)
    assert_eq!(
        call(
            &app,
            "GET",
            &uri(with_audio, "vehicle_road"),
            Some(other),
            None
        )
        .await
        .status,
        404
    );
    assert_eq!(store.gets().len(), 2);

    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        call(
            &broken,
            "GET",
            &uri(with_audio, "vehicle_road"),
            Some(tenant),
            None
        )
        .await
        .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: report-audio failed: db ("));

    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        call(
            &no_store,
            "GET",
            &uri(with_audio, "vehicle_road"),
            Some(tenant),
            None
        )
        .await
        .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        ["measurements: report-audio failed: storage (unconfigured)"]
    );
}

/// 認証の履歴の 1 行の顔写真 (`GET /api/auth-log/{vein|face}/{id}/photo`。Refs yhonda-ohishi-alc/alc-app#676):
/// 写真あり → 200 (image/jpeg・R2 のバイト列)・写真なし / 行なし / 別の tenant / 知らない method → 404・
/// DB に届かない → 500・R2 の binding 無し → 503
#[tokio::test]
async fn auth_log_photo() {
    let other = tenant().await;
    let tenant = tenant().await;
    let (vein_key, face_key) = (FACE.key(tenant), FACE.key(tenant));
    let (vein, vein_none, face, face_none) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    admin()
        .await
        .batch_execute(&format!(
            "INSERT INTO alc_api.vein_match_events (id, tenant_id, device_id, mode, result, captured_at, photo_url) VALUES \
             ('{vein}', '{tenant}', 'dev-1', 'identify', 'IDENTIFIED', now(), 'r2://alc-media/{vein_key}'), \
             ('{vein_none}', '{tenant}', 'dev-1', 'identify', 'NOMATCH', now(), NULL); \
             INSERT INTO alc_api.face_auth_events (id, tenant_id, kind, result, captured_at, photo_url) VALUES \
             ('{face}', '{tenant}', 'auth', 'nomatch', now(), 'r2://alc-media/{face_key}'), \
             ('{face_none}', '{tenant}', 'auth', 'match', now(), NULL);"
        ))
        .await
        .unwrap();
    let uri = |method: &str, id: Uuid| format!("/api/auth-log/{method}/{id}/photo");

    let store = std::sync::Arc::new(MockStore::default());
    for (key, bytes) in [(&vein_key, BYTES), (&face_key, &b"face"[..])] {
        store
            .objects
            .lock()
            .unwrap()
            .insert(key.clone(), bytes.to_vec());
    }
    let app = build_with(rt_client().await, Some(shared(&store)));
    for (method, id, body) in [("vein", vein, BYTES), ("face", face, &b"face"[..])] {
        let res = call(&app, "GET", &uri(method, id), Some(tenant), None).await;
        assert_eq!(res.status, 200);
        assert_eq!(res.headers["content-type"], "image/jpeg");
        assert_eq!(res.headers["cache-control"], "private, max-age=3600");
        assert_eq!(res.body, body);
    }
    assert_eq!(store.gets(), [vein_key.clone(), face_key.clone()]);
    // 写真なし・行なし・表違い (vein の id を face で引く)・知らない method
    for (method, id) in [
        ("vein", vein_none),
        ("face", face_none),
        ("vein", Uuid::new_v4()),
        ("face", Uuid::new_v4()),
        ("face", vein),
        ("vein", face),
        ("fingerprint", vein),
        ("vein_match_events", vein),
    ] {
        assert_eq!(
            call(&app, "GET", &uri(method, id), Some(tenant), None)
                .await
                .status,
            404
        );
    }
    // 別の tenant からは見えない
    for (method, id) in [("vein", vein), ("face", face)] {
        assert_eq!(
            call(&app, "GET", &uri(method, id), Some(other), None)
                .await
                .status,
            404
        );
    }
    assert_eq!(store.gets().len(), 2);

    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        call(&broken, "GET", &uri("vein", vein), Some(tenant), None)
            .await
            .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: auth-log-photo failed: db ("));

    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        call(&no_store, "GET", &uri("face", face), Some(tenant), None)
            .await
            .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        ["measurements: auth-log-photo failed: storage (unconfigured)"]
    );
}

// ---- 遠隔点呼・IT点呼の通話の録画 (`/api/tenko-call-recordings/...`。Refs ippoan/alc-app#870) ----

/// テストの `AppState.now` (2026-10-22T22:00:00Z) のミリ秒 = 上げたファイル名の `epoch_ms`
const NOW_MS: &str = "1792706400000";
const WEBM: &[u8] = b"\x1a\x45\xdf\xa3webm-bytes";

/// `tenko_method` の点呼を 1 つ作る (superuser で)
async fn call_session(tenant: Uuid, tenko_method: &str) -> Uuid {
    let emp = employee(tenant, "運行者", &Uuid::new_v4().simple().to_string()[..8]).await;
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.tenko_sessions (tenant_id, employee_id, tenko_type, status, tenko_method) \
             VALUES ($1, $2, 'pre_operation', 'identity_verified', $3) RETURNING id",
            &[&tenant, &emp, &tenko_method],
        )
        .await
        .unwrap()
        .get(0)
}

async fn put_recording(app: &App, tenant: Uuid, session: Uuid, query: &str, body: &[u8]) -> Got {
    call_raw(
        app,
        "POST",
        &format!("/api/tenko-call-recordings/{session}{query}"),
        Some(tenant),
        &[("content-type", "video/webm")],
        body.to_vec(),
    )
    .await
}

async fn get_recordings(app: &App, tenant: Uuid, session: Uuid, name: Option<&str>) -> Got {
    let uri = match name {
        Some(n) => format!("/api/tenko-call-recordings/{session}/{n}"),
        None => format!("/api/tenko-call-recordings/{session}"),
    };
    call(app, "GET", &uri, Some(tenant), None).await
}

/// 遠隔点呼: 上げる (キー・Content-Type・返す名前) → 一覧 (side・seq の順・形) → 1 つを再生
#[tokio::test]
async fn call_recordings_upload_list_and_play() {
    let tenant = tenant().await;
    let session = call_session(tenant, "遠隔点呼").await;
    let store = std::sync::Arc::new(MockStore::default());
    let app = build_with(rt_client().await, Some(shared(&store)));

    for (query, name) in [
        ("?side=manager&seq=0", format!("manager-0000-{NOW_MS}.webm")),
        ("?side=driver&seq=12", format!("driver-0012-{NOW_MS}.webm")),
        (
            "?seq=0003&side=driver",
            format!("driver-0003-{NOW_MS}.webm"),
        ),
    ] {
        let res = put_recording(&app, tenant, session, query, WEBM).await;
        assert_eq!(res.status, 200, "{query}");
        assert_eq!(res.json(), json!({ "name": name }));
        let key = format!("call-recording/{tenant}/{session}/{name}");
        assert_eq!(
            store.puts().last().unwrap(),
            &(key.clone(), "video/webm".to_owned())
        );
        assert_eq!(store.objects.lock().unwrap()[&key], WEBM);
    }
    // 別の点呼・接頭辞の外のものは一覧に出ない
    let other_session = call_session(tenant, "遠隔点呼").await;
    store.objects.lock().unwrap().insert(
        format!("call-recording/{tenant}/{other_session}/driver-0001-{NOW_MS}.webm"),
        b"x".to_vec(),
    );
    store.objects.lock().unwrap().insert(
        format!("call-recording/{tenant}/{session}/stray.bin"),
        b"x".to_vec(),
    );

    let res = get_recordings(&app, tenant, session, None).await;
    assert_eq!(res.status, 200);
    let size = WEBM.len();
    assert_eq!(
        res.json(),
        json!([
            {"name": format!("driver-0003-{NOW_MS}.webm"), "side": "driver", "seq": 3, "size": size, "uploaded": MOCK_UPLOADED},
            {"name": format!("driver-0012-{NOW_MS}.webm"), "side": "driver", "seq": 12, "size": size, "uploaded": MOCK_UPLOADED},
            {"name": format!("manager-0000-{NOW_MS}.webm"), "side": "manager", "seq": 0, "size": size, "uploaded": MOCK_UPLOADED},
        ])
    );

    let name = format!("driver-0012-{NOW_MS}.webm");
    let res = get_recordings(&app, tenant, session, Some(&name)).await;
    assert_eq!(res.status, 200);
    assert_eq!(res.headers["content-type"], "video/webm");
    assert_eq!(res.headers["cache-control"], "private, max-age=3600");
    assert_eq!(res.body, WEBM);
    assert_eq!(
        store.gets(),
        [format!("call-recording/{tenant}/{session}/{name}")]
    );
    assert!(app.logs().is_empty(), "{:?}", app.logs());
}

/// IT点呼の点呼にも上げられる (自動点呼・通常点呼は 409)
#[tokio::test]
async fn call_recordings_accept_it_tenko_sessions() {
    let tenant = tenant().await;
    let session = call_session(tenant, "IT点呼").await;
    let store = std::sync::Arc::new(MockStore::default());
    let app = build_with(rt_client().await, Some(shared(&store)));
    let res = put_recording(&app, tenant, session, "?side=driver&seq=1", WEBM).await;
    assert_eq!(res.status, 200);
    assert_eq!(
        res.json(),
        json!({ "name": format!("driver-0001-{NOW_MS}.webm") })
    );
    assert_eq!(store.puts().len(), 1);
}

/// 上げる口の断り: query・本文の 400 → 点呼が無い・別 tenant の 404 → 点呼方法の 409 → R2 の 500・binding 無しの 503・DB の 500
#[tokio::test]
async fn call_recording_upload_rejections() {
    let other = tenant().await;
    let tenant = tenant().await;
    let remote = call_session(tenant, "遠隔点呼").await;
    let auto = call_session(tenant, "自動点呼").await;
    let store = std::sync::Arc::new(MockStore::default());
    let app = build_with(rt_client().await, Some(shared(&store)));

    for query in [
        "",
        "?side=driver",
        "?seq=1",
        "?side=Driver&seq=1",
        "?side=admin&seq=1",
        "?side=driver&seq=10000",
        "?side=driver&seq=-1",
        "?side=driver&seq=x",
    ] {
        assert_eq!(
            put_recording(&app, tenant, remote, query, WEBM)
                .await
                .status,
            400,
            "{query:?}"
        );
    }
    // 本文が空
    assert_eq!(
        put_recording(&app, tenant, remote, "?side=driver&seq=1", b"")
            .await
            .status,
        400
    );
    // session_id が UUID でない
    let res = call_raw(
        &app,
        "POST",
        "/api/tenko-call-recordings/not-a-uuid?side=driver&seq=1",
        Some(tenant),
        &[],
        WEBM.to_vec(),
    )
    .await;
    assert_eq!(res.status, 400);
    // 点呼が無い・別の tenant の点呼
    for (t, s) in [(tenant, Uuid::new_v4()), (other, remote)] {
        assert_eq!(
            put_recording(&app, t, s, "?side=driver&seq=1", WEBM)
                .await
                .status,
            404
        );
    }
    // 遠隔点呼でも IT点呼でもない
    assert_eq!(
        put_recording(&app, tenant, auto, "?side=driver&seq=1", WEBM)
            .await
            .status,
        409
    );
    assert!(store.puts().is_empty());
    assert!(app.logs().is_empty(), "{:?}", app.logs());

    // R2 に置けない → 500
    store
        .fail_put
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        put_recording(&app, tenant, remote, "?side=driver&seq=1", WEBM)
            .await
            .status,
        500
    );
    assert_eq!(
        app.logs(),
        ["measurements: call-recording upload failed: storage (put)"]
    );

    // R2 の binding が無い → 503
    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        put_recording(&no_store, tenant, remote, "?side=driver&seq=1", WEBM)
            .await
            .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        ["measurements: call-recording upload failed: storage (unconfigured)"]
    );

    // DB に繋がらない → 500
    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        put_recording(&broken, tenant, remote, "?side=driver&seq=1", WEBM)
            .await
            .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: call-recording upload failed: db ("));
}

/// 一覧・再生の断り: 名前の 400 → 点呼が無い・別 tenant の 404 → R2 の 500・binding 無しの 503・DB の 500。
/// 点呼方法は見ない (自動点呼の点呼でも一覧は 200)
#[tokio::test]
async fn call_recording_list_and_play_rejections() {
    let other = tenant().await;
    let tenant = tenant().await;
    let remote = call_session(tenant, "遠隔点呼").await;
    let auto = call_session(tenant, "自動点呼").await;
    let store = std::sync::Arc::new(MockStore::default());
    let app = build_with(rt_client().await, Some(shared(&store)));
    let name = format!("driver-0001-{NOW_MS}.webm");

    // 点呼方法は見ない・録画が無ければ空
    let res = get_recordings(&app, tenant, auto, None).await;
    assert_eq!((res.status, res.json()), (200, json!([])));

    for bad in [
        "driver-1-1792706400000.webm",
        "driver-0001-1792706400000.mp4",
        "admin-0001-1792706400000.webm",
        "x.webm",
    ] {
        assert_eq!(
            get_recordings(&app, tenant, remote, Some(bad)).await.status,
            400,
            "{bad}"
        );
    }
    for (t, s) in [(tenant, Uuid::new_v4()), (other, remote)] {
        assert_eq!(get_recordings(&app, t, s, None).await.status, 404);
        assert_eq!(get_recordings(&app, t, s, Some(&name)).await.status, 404);
    }
    assert!(store.gets().is_empty());
    assert!(app.logs().is_empty(), "{:?}", app.logs());

    // R2 に無い → 500
    assert_eq!(
        get_recordings(&app, tenant, remote, Some(&name))
            .await
            .status,
        500
    );
    assert_eq!(
        app.logs(),
        ["measurements: call-recording failed: storage (missing)"]
    );
    // 一覧が引けない → 500
    store
        .fail_list
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(get_recordings(&app, tenant, remote, None).await.status, 500);
    assert_eq!(
        app.logs()[1],
        "measurements: call-recording list failed: storage (list)"
    );

    // R2 の binding が無い → 503
    let no_store = build_with(rt_client().await, None);
    assert_eq!(
        get_recordings(&no_store, tenant, remote, None).await.status,
        503
    );
    assert_eq!(
        get_recordings(&no_store, tenant, remote, Some(&name))
            .await
            .status,
        503
    );
    assert_eq!(
        no_store.logs(),
        [
            "measurements: call-recording list failed: storage (unconfigured)",
            "measurements: call-recording failed: storage (unconfigured)"
        ]
    );

    // DB に繋がらない → 500
    let broken = build_with(broken_client().await, Some(shared(&store)));
    assert_eq!(
        get_recordings(&broken, tenant, remote, Some(&name))
            .await
            .status,
        500
    );
    assert!(broken.logs()[0].starts_with("measurements: call-recording failed: db ("));
}
