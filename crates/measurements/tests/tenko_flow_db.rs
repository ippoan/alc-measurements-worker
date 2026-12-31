//! 自動点呼・遠隔点呼の段と運行管理者の判定を実 DB で通す (Refs ippoan/rust-alc-api#680。ippoan/alc-tenko-worker の
//! tests/sessions_db.rs から移した。元は rust-alc-api の tests/tenko_* と mock_tenko の要点・device_dev_axis_test の点呼の検査)。
//! 接続は本番の worker と同じ実行用ロール `alc_api_rt` (RLS が効く)。webhook は alc-tenko-worker の Service Binding の偽物が
//! 受けたものを見る (送信そのものは alc-tenko-worker の tests/sessions_db.rs の webhook の送信の検査)。

mod support;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use support::{admin, broken_client, build_tenko, call_raw, tenant, App, Got, MockService};
use uuid::Uuid;

/// alc-tenko-worker の偽物 (202 で受ける) を付けた app
async fn app() -> App {
    build_tenko(support::rt_client().await, MockService::with(202, false))
}

/// 社員を 1 人作る (社員コードは乱数)
async fn employee(t: Uuid, name: &str) -> Uuid {
    support::employee(t, name, &Uuid::new_v4().simple().to_string()[..8]).await
}

/// 欄を足して打つ
async fn call_with(
    app: &App,
    method: &str,
    uri: &str,
    tenant: Option<Uuid>,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Got {
    let mut h = headers.to_vec();
    let bytes = match body {
        Some(v) => {
            h.push(("content-type", "application/json"));
            serde_json::to_vec(&v).unwrap()
        }
        None => Vec::new(),
    };
    call_raw(app, method, uri, tenant, &h, bytes).await
}

/// 測定を 1 件作り、完了の保存 (`tenko_session_id` 付き) でアルコールの段を進める。応答の `tenko_session` を返す
async fn measure(app: &App, t: Uuid, emp: Uuid, session: &str, result: &str) -> Value {
    let m = support::start_measurement(app, t, emp).await;
    let mut body = support::completed_body(result, "2026-10-22T21:59:00Z", false, None, None);
    body["tenko_session_id"] = json!(session);
    support::put_measurement_ok(app, t, &m, &body).await["tenko_session"].clone()
}

/// ログが固定の頭で始まり、識別子・名前・番号を含まないこと
fn assert_logs_clean(app: &App, secrets: &[String]) {
    for line in app.logs() {
        assert!(
            line.starts_with("measurements: "),
            "固定の頭で始まらないログ"
        );
        for s in secrets {
            assert!(!line.contains(s.as_str()), "ログに識別子・名前が出た");
        }
    }
}

const ADMIN_USER: &str = "0b9f5a52-6a1e-4c1b-9d2a-3f4e5d6c7b8a";

fn admin_headers() -> Vec<(&'static str, &'static str)> {
    vec![
        ("X-User-ID", ADMIN_USER),
        ("X-User-Email", "admin@example.invalid"),
        ("X-User-Role", "admin"),
    ]
}

/// `POST …/close-interrupted` の本文 (理由・代替措置は必須。氏名は管理者ログインなら省略でき、ログインの表示になる)
fn close_body() -> Value {
    json!({ "reason": "本日は乗務させない", "alternative_measure": "代わりの乗務員を手配した" })
}

async fn send(app: &App, method: &str, uri: &str, t: Uuid, body: Option<Value>) -> Got {
    call_with(app, method, uri, Some(t), &[], body).await
}

async fn send_h(
    app: &App,
    method: &str,
    uri: &str,
    t: Uuid,
    h: &[(&str, &str)],
    body: Option<Value>,
) -> Got {
    call_with(app, method, uri, Some(t), h, body).await
}

/// セッションを 1 件作る (superuser で)。`extra` は列名 → SQL の値 (テストの固定値を直に書く)
async fn sess(
    t: Uuid,
    emp: Uuid,
    tenko_type: &str,
    method: &str,
    status: &str,
    extra: &[(&str, &str)],
) -> Uuid {
    let id = Uuid::new_v4();
    let mut extra = extra.to_vec();
    if !extra.iter().any(|(c, _)| *c == "started_at") {
        extra.push(("started_at", "NOW()"));
    }
    // 値 (体温・血圧) は値の置き場の測定に入れ、セッションはそれを指す (セッションの値の列は読まれない)
    let (values, mut extra): (Vec<_>, Vec<_>) = extra.into_iter().partition(|(c, _)| {
        [
            "temperature",
            "systolic",
            "diastolic",
            "pulse",
            "medical_measured_at",
            "bp_measured_at",
            "result",
            "device_id",
        ]
        .contains(c)
    });
    if !values.is_empty() {
        let cols: String = values.iter().map(|(c, _)| format!(", {c}")).collect();
        let vals: String = values.iter().map(|(_, v)| format!(", {v}")).collect();
        let mid: Uuid = admin()
            .await
            .query_one(
                &format!(
                    "INSERT INTO alc_api.measurements (tenant_id, employee_id, status{cols}) \
                     VALUES ($1, $2, 'started'{vals}) RETURNING id"
                ),
                &[&t, &emp],
            )
            .await
            .unwrap()
            .get(0);
        extra.push((
            "measurement_id",
            Box::leak(format!("'{mid}'").into_boxed_str()),
        ));
    }
    let cols: String = extra.iter().map(|(c, _)| format!(", {c}")).collect();
    let vals: String = extra.iter().map(|(_, v)| format!(", {v}")).collect();
    admin()
        .await
        .execute(
            &format!(
                "INSERT INTO alc_api.tenko_sessions (id, tenant_id, employee_id, tenko_type, tenko_method, status{cols}) \
                 VALUES ($1, $2, $3, $4, $5, $6{vals})"
            ),
            &[&id, &t, &emp, &tenko_type, &method, &status],
        )
        .await
        .unwrap();
    id
}

async fn schedule(t: Uuid, emp: Uuid, tenko_type: &str, instruction: Option<&str>) -> Uuid {
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.tenko_schedules (tenant_id, employee_id, tenko_type, responsible_manager_name, scheduled_at, instruction) \
             VALUES ($1, $2, $3, '運行 管理者', NOW(), $4) RETURNING id",
            &[&t, &emp, &tenko_type, &instruction],
        )
        .await
        .unwrap()
        .get(0)
}

/// 血圧の記録を `days` 日分 (東京の日付が異なる日。今日から 1 日ずつ遡る) 作る。自動点呼 (業務前) の開始が要る 10 日分の用意
async fn bp_history(t: Uuid, emp: Uuid, days: i32) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.measurements (tenant_id, employee_id, status, systolic, diastolic, medical_measured_at) \
             SELECT $1, $2, 'completed', 120, 80, NOW() - make_interval(days => d) FROM generate_series(1, $3) AS d",
            &[&t, &emp, &days],
        )
        .await
        .unwrap();
}

async fn baseline(t: Uuid, emp: Uuid) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.employee_health_baselines (tenant_id, employee_id, baseline_systolic, baseline_diastolic, \
                 baseline_temperature, systolic_tolerance, diastolic_tolerance, temperature_tolerance) \
             VALUES ($1, $2, 120, 80, 36.5, 10, 10, 0.5)",
            &[&t, &emp],
        )
        .await
        .unwrap();
}

async fn manager(t: Uuid, role: &str) -> Uuid {
    let id = employee(t, "判定 管理者").await;
    admin()
        .await
        .execute(
            &format!("UPDATE alc_api.employees SET role = ARRAY['{role}'] WHERE id = $1"),
            &[&id],
        )
        .await
        .unwrap();
    id
}

/// 点呼の本人確認の記録 (alc-migrations 221): (phase, method, device_id, face_photo_url) を時刻の順に
async fn identity_events(
    session: Uuid,
) -> Vec<(String, Option<String>, Option<String>, Option<String>)> {
    admin()
        .await
        .query(
            "SELECT phase, method, device_id, face_photo_url FROM alc_api.tenko_identity_events \
             WHERE session_id = $1 ORDER BY occurred_at, created_at",
            &[&session],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
}

/// 再開の記録 (alc-migrations 255): (kind, reason, resumed_by_user_id, resumed_by_name, identity_method, resume_to, is_dev) を時刻の順に
type ResumeEvent = (
    String,
    Option<String>,
    Option<Uuid>,
    Option<String>,
    Option<String>,
    String,
    bool,
);

async fn resume_events(session: Uuid) -> Vec<ResumeEvent> {
    admin()
        .await
        .query(
            "SELECT kind, reason, resumed_by_user_id, resumed_by_name, identity_method, resume_to, is_dev \
             FROM alc_api.tenko_resume_events WHERE session_id = $1 ORDER BY created_at",
            &[&session],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.get(0),
                r.get(1),
                r.get(2),
                r.get(3),
                r.get(4),
                r.get(5),
                r.get(6),
            )
        })
        .collect()
}

/// 運行管理者の再開の記録の期待値 (本番の軸)
fn manager_event(reason: &str, by: Option<&str>, name: &str, to: &str) -> ResumeEvent {
    (
        "manager".to_owned(),
        Some(reason.to_owned()),
        by.map(|u| u.parse().unwrap()),
        Some(name.to_owned()),
        None,
        to.to_owned(),
        false,
    )
}

async fn records(session: Uuid) -> Vec<(String, String, Value, String)> {
    admin()
        .await
        .query(
            "SELECT status, tenko_method, record_data, record_hash FROM alc_api.tenko_records WHERE session_id = $1 \
             ORDER BY recorded_at",
            &[&session],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
}

/// alc-tenko-worker へ渡した webhook (種類, 本文)。見た分は消す
fn events(app: &App) -> Vec<(String, Value)> {
    let mock = app.tenko.as_ref().expect("tenko の偽物");
    std::mem::take(&mut *mock.requests.lock().unwrap())
        .into_iter()
        .map(|r| {
            assert_eq!(r.path, "/internal/webhooks/fire");
            let v: Value = serde_json::from_str(&r.body).unwrap();
            (
                v["event_type"].as_str().unwrap().to_owned(),
                v["payload"].clone(),
            )
        })
        .collect()
}

/// 業務前の自動点呼を最後まで通す: 予定の消費 → 医療 (血圧必須) → 自己申告と安全判定 → 日常点検 → 携行品 → アルコール → 指示の確認。
/// 完了で記録 (record_data はセッションの JSON、hash はその SHA-256) を書き、webhook は完了 (tenko_completed) だけ積む
#[tokio::test]
async fn pre_operation_auto_flow_writes_record() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 一郎").await;
    baseline(t, emp).await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let item: Uuid = admin()
        .await
        .query_one(
            "INSERT INTO alc_api.carrying_items (tenant_id, item_name) VALUES ($1, '免許証') RETURNING id",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);

    let got = send_h(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        &[("X-Device-Id", "kiosk-1")],
        Some(json!({ "schedule_id": sch, "employee_id": emp, "identity_method": "vein", "identity_face_photo_url": "https://r2.invalid/face-start.jpg" })),
    )
    .await;
    assert_eq!(got.status, 201);
    let s = got.json();
    let id = s["id"].as_str().unwrap().to_owned();
    // 本人確認の記録 (自己点検表 ト①): 照合した端末・方法・顔写真
    assert_eq!(
        identity_events(id.parse().unwrap()).await,
        vec![(
            "start".to_owned(),
            Some("vein".to_owned()),
            Some("kiosk-1".to_owned()),
            Some("https://r2.invalid/face-start.jpg".to_owned())
        )]
    );
    // 値の置き場の測定を作ってセッションから指す (started・乗務員と端末はセッションと同じ)
    let mid: Uuid = s["measurement_id"].as_str().unwrap().parse().unwrap();
    let m = admin()
        .await
        .query_one(
            "SELECT status, employee_id, device_id FROM alc_api.measurements WHERE id = $1 AND tenant_id = $2",
            &[&mid, &t],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            m.get::<_, String>(0),
            m.get::<_, Uuid>(1),
            m.get::<_, Option<String>>(2)
        ),
        ("started".to_owned(), emp, Some("kiosk-1".to_owned()))
    );
    assert_eq!(
        (
            s["status"].clone(),
            s["tenko_method"].clone(),
            s["responsible_manager_name"].clone()
        ),
        (
            json!("medical_pending"),
            json!("自動点呼"),
            json!("運行 管理者")
        )
    );
    let consumed = admin()
        .await
        .query_one(
            "SELECT consumed, consumed_by_session_id::text FROM alc_api.tenko_schedules WHERE id = $1",
            &[&sch],
        )
        .await
        .unwrap();
    assert!(consumed.get::<_, bool>(0));
    assert_eq!(consumed.get::<_, Option<String>>(1), Some(id.clone()));
    // 消費済みの予定ではもう始められない
    let again = send(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "schedule_id": sch, "employee_id": emp })),
    )
    .await;
    assert_eq!(again.status, 404);

    let uri = |step: &str| format!("/api/tenko/sessions/{id}/{step}");
    // 体温は毎回測る: 体温の無い送信は段を進めず、測定にも書かない (要件 18。Refs ippoan/alc-app#724)
    let no_temp = send(
        &app,
        "PUT",
        &uri("medical"),
        t,
        Some(json!({ "systolic": 125, "diastolic": 82, "pulse": 70 })),
    )
    .await;
    assert_eq!(
        (no_temp.status, no_temp.json()["error"].clone()),
        (400, json!("temperature_required"))
    );
    let untouched = admin()
        .await
        .query_one(
            "SELECT s.status, m.systolic FROM alc_api.tenko_sessions s \
             JOIN alc_api.measurements m ON m.id = s.measurement_id WHERE s.id = $1::text::uuid",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            untouched.get::<_, String>(0),
            untouched.get::<_, Option<i32>>(1)
        ),
        ("medical_pending".to_owned(), None)
    );
    let med = send(
        &app,
        "PUT",
        &uri("medical"),
        t,
        Some(json!({ "temperature": 36.6, "systolic": 125, "diastolic": 82, "pulse": 70 })),
    )
    .await;
    let med = med.json();
    assert_eq!(med["status"], "self_declaration_pending");
    // 体温・血圧は測定にも同じ値で入る
    let v = admin()
        .await
        .query_one(
            "SELECT temperature, systolic, diastolic, pulse, medical_measured_at::text, medical_manual_input \
             FROM alc_api.measurements WHERE id = $1",
            &[&mid],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            v.get::<_, Option<f64>>(0),
            v.get::<_, Option<i32>>(1),
            v.get::<_, Option<i32>>(2),
            v.get::<_, Option<i32>>(3),
            v.get::<_, Option<bool>>(5),
        ),
        (Some(36.6), Some(125), Some(82), Some(70), None)
    );
    assert!(v.get::<_, Option<String>>(4).is_some());
    assert_eq!(med["measurement_id"], json!(mid));

    let decl = send(
        &app,
        "PUT",
        &uri("self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await;
    let decl = decl.json();
    assert_eq!(decl["status"], "daily_inspection_pending");
    assert_eq!(decl["safety_judgment"]["status"], "pass");
    assert_eq!(decl["safety_judgment"]["medical_diffs"]["systolic_diff"], 5);
    assert_eq!(
        decl["self_declaration"]["declared_at"],
        "2026-10-22T22:00:00Z"
    );

    let ok = json!({ "brakes": "ok", "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" });
    let insp = send(&app, "PUT", &uri("daily-inspection"), t, Some(ok)).await;
    assert_eq!(insp.json()["status"], "carrying_items_pending");

    let missing = Uuid::new_v4();
    let carry = send(
        &app,
        "PUT",
        &uri("carrying-items"),
        t,
        Some(json!({ "checks": [ { "item_id": item, "checked": true }, { "item_id": missing, "checked": false } ] })),
    )
    .await;
    // マスタに無い品目は外部キーで入らない (rust と同じく 500)
    assert_eq!(carry.status, 500);
    let carry = send(
        &app,
        "PUT",
        &uri("carrying-items"),
        t,
        Some(json!({ "checks": [ { "item_id": item, "checked": true } ] })),
    )
    .await;
    let c = carry.json();
    assert_eq!(c["status"], "identity_verified");
    assert_eq!(
        c["carrying_items_checked"]["items"],
        json!([{ "item_id": item, "item_name": "免許証", "checked": true }])
    );

    let alc = measure(&app, t, emp, &id, "normal").await;
    assert_eq!(alc["status"], "instruction_pending");
    assert!(records(id.parse().unwrap()).await.is_empty());

    // 業務前は車両番号が入るまで終えない (業務前 二十 ハ)
    let no_vehicle = send(&app, "PUT", &uri("instruction-confirm"), t, None).await;
    assert_eq!(
        (no_vehicle.status, no_vehicle.json()["error"].clone()),
        (400, json!("vehicle_required"))
    );
    assert!(records(id.parse().unwrap()).await.is_empty());
    let v = send(
        &app,
        "PUT",
        &uri("vehicle"),
        t,
        Some(json!({ "vehicle_number": "品川 100 あ 12-34" })),
    )
    .await;
    assert_eq!(v.status, 200);

    let done = send(&app, "PUT", &uri("instruction-confirm"), t, None).await;
    let done_json = done.json();
    assert_eq!(done_json["status"], "completed");
    let recs = records(id.parse().unwrap()).await;
    assert_eq!(recs.len(), 1);
    let (status, method, data, hash) = &recs[0];
    assert_eq!(
        (status.as_str(), method.as_str()),
        ("completed", "自動点呼")
    );
    // record_data は応答のセッションと同じ値、hash はその SHA-256
    assert_eq!(data, &done_json);
    assert_eq!(
        hash,
        &format!("{:x}", Sha256::digest(data.to_string().as_bytes()))
    );
    // 完了は tenko_completed を 1 件 (メールあり = mail の鍵なし。Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].0, "tenko_completed");
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[0].1["data"]["session_id"], json!(id));
    assert_eq!(ev[0].1["data"]["employee_name"], "点呼 一郎");
    assert_eq!(ev[0].1["data"]["tenko_method"], "自動点呼");
    assert_eq!(ev[0].1["data"]["completed_at"], done_json["completed_at"]);
}

/// 開発用の端末は予定なしでも `自動点呼` を名乗れば、その場で開発用の予定を作って自動点呼で始める。
/// 本番の端末が名乗っても予定は作らず、409 `schedule_required` (遠隔点呼にしない)
#[tokio::test]
async fn dev_device_starts_auto_without_schedule() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "開発 一郎").await;
    let body =
        json!({ "employee_id": emp, "tenko_type": "pre_operation", "tenko_method": "自動点呼" });
    let got = call_with(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(body.clone()),
    )
    .await;
    assert_eq!(got.status, 201);
    let s = got.json();
    assert_eq!(
        (
            s["status"].clone(),
            s["tenko_method"].clone(),
            s["responsible_manager_name"].clone(),
        ),
        (json!("medical_pending"), json!("自動点呼"), json!("開発用"))
    );
    let sid: Uuid = s["schedule_id"].as_str().unwrap().parse().unwrap();
    let row = admin()
        .await
        .query_one(
            "SELECT is_dev, consumed, consumed_by_session_id::text, instruction \
             FROM alc_api.tenko_schedules WHERE id = $1",
            &[&sid],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            row.get::<_, bool>(0),
            row.get::<_, bool>(1),
            row.get::<_, Option<String>>(2),
            row.get::<_, Option<String>>(3),
        ),
        (
            true,
            true,
            s["id"].as_str().map(str::to_owned),
            Some("開発用の点呼 (予定なしで開始)".to_owned())
        )
    );

    // 業務後は指示なしの予定
    let post = call_with(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(json!({ "employee_id": emp, "tenko_type": "post_operation", "tenko_method": "自動点呼" })),
    )
    .await
    .json();
    assert_eq!(
        (post["status"].clone(), post["tenko_method"].clone()),
        (json!("identity_verified"), json!("自動点呼"))
    );

    // 本番の端末は名乗っても予定を作らず 409 (遠隔点呼にもしない)
    let prod = send(&app, "POST", "/api/tenko/sessions/start", t, Some(body)).await;
    assert_eq!(
        (prod.status, prod.json()["error"].clone()),
        (409, json!("schedule_required"))
    );
}

/// 点呼の方法は開始の本文 `tenko_method` で明示し、予定の有無から推し量らない (ユーザー決定 2026-12-16)。
/// 自動点呼は予定必須 (409 `schedule_required`)、遠隔点呼は予定を結ばない (400 `schedule_not_allowed_for_remote`。
/// 予定は消費しない)、方法なし (古い画面) は予定ありで自動点呼・予定なしは 409。断るときは何も作らない
#[tokio::test]
async fn start_method_is_explicit() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "方法 明示").await;
    let sessions = || async move {
        admin()
            .await
            .query_one(
                "SELECT count(*) FROM alc_api.tenko_sessions WHERE tenant_id = $1",
                &[&t],
            )
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    let consumed = |sch: Uuid| async move {
        admin()
            .await
            .query_one(
                "SELECT consumed FROM alc_api.tenko_schedules WHERE id = $1",
                &[&sch],
            )
            .await
            .unwrap()
            .get::<_, bool>(0)
    };
    let start = |body: Value| {
        let app = &app;
        async move { send(app, "POST", "/api/tenko/sessions/start", t, Some(body)).await }
    };
    let sch = schedule(t, emp, "post_operation", None).await;

    // 断る 4 通り: 何も作らず、予定も消費しない
    for (body, status, error) in [
        (
            json!({ "employee_id": emp, "tenko_type": "post_operation", "tenko_method": "自動点呼" }),
            409,
            "schedule_required",
        ),
        (
            json!({ "employee_id": emp, "tenko_type": "post_operation" }),
            409,
            "schedule_required",
        ),
        (
            json!({ "schedule_id": sch, "employee_id": emp, "tenko_method": "遠隔点呼" }),
            400,
            "schedule_not_allowed_for_remote",
        ),
        (
            json!({ "schedule_id": sch, "employee_id": emp, "tenko_method": "通常点呼" }),
            400,
            "invalid_tenko_method",
        ),
    ] {
        let got = start(body).await;
        let j = got.json();
        assert_eq!((got.status, j["error"].clone()), (status, json!(error)));
        assert!(j["message"].as_str().is_some_and(|m| !m.is_empty()));
    }
    assert_eq!(sessions().await, 0);
    assert!(!consumed(sch).await);

    // 遠隔点呼: 予定が在っても結ばない・消費しない
    let remote = start(
        json!({ "employee_id": emp, "tenko_type": "post_operation", "tenko_method": "遠隔点呼" }),
    )
    .await;
    assert_eq!(remote.status, 201);
    assert_eq!(
        (
            remote.json()["tenko_method"].clone(),
            remote.json()["schedule_id"].clone()
        ),
        (json!("遠隔点呼"), Value::Null)
    );
    assert!(!consumed(sch).await);

    // 自動点呼を名乗って予定あり: 予定を消費して自動点呼
    let auto =
        start(json!({ "schedule_id": sch, "employee_id": emp, "tenko_method": "自動点呼" })).await;
    assert_eq!(auto.status, 201);
    assert_eq!(
        (
            auto.json()["tenko_method"].clone(),
            auto.json()["schedule_id"].clone()
        ),
        (json!("自動点呼"), json!(sch))
    );
    assert!(consumed(sch).await);

    // 方法なし (古い画面) で予定あり: 今までどおり自動点呼
    let sch2 = schedule(t, emp, "post_operation", None).await;
    let old = start(json!({ "schedule_id": sch2, "employee_id": emp })).await;
    assert_eq!(old.status, 201);
    assert_eq!(old.json()["tenko_method"], json!("自動点呼"));
    assert!(consumed(sch2).await);
    assert_eq!(sessions().await, 3);
}

/// 業務後の遠隔点呼 (方法を明示して予定を結ばない): アルコール → 運行報告 (指示が無ければ判定待ち)。報告は webhook を積む。
/// 予定の指示があれば指示の確認へ進み、記録はまだ書かない
#[tokio::test]
async fn post_operation_report_and_webhook() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 二郎").await;
    let got = send(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(
            json!({ "employee_id": emp, "tenko_type": "post_operation", "tenko_method": "遠隔点呼", "location": "本社" }),
        ),
    )
    .await;
    assert_eq!(got.status, 201);
    let s = got.json();
    assert_eq!(
        (
            s["status"].clone(),
            s["tenko_method"].clone(),
            s["schedule_id"].clone()
        ),
        (json!("identity_verified"), json!("遠隔点呼"), Value::Null)
    );
    let id = s["id"].as_str().unwrap().to_owned();
    let uri = |step: &str| format!("/api/tenko/sessions/{id}/{step}");
    // 業務後は医療・自己申告・日常点検を受けない
    assert_eq!(
        send(
            &app,
            "PUT",
            &uri("medical"),
            t,
            Some(json!({ "temperature": 36.5 }))
        )
        .await
        .json()["error"],
        "invalid_tenko_type"
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &uri("self-declaration"),
            t,
            Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false }))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        measure(&app, t, emp, &id, "normal").await["status"],
        "report_pending"
    );

    assert_eq!(
        send(
            &app,
            "PUT",
            &uri("report"),
            t,
            Some(json!({ "vehicle_road_status": " ", "driver_alternation": "なし" }))
        )
        .await
        .status,
        400
    );
    let report = json!({ "vehicle_road_status": "異常なし", "driver_alternation": "報告なし", "vehicle_road_audio_url": "https://audio.example.invalid/a.webm" });
    let r = send(&app, "PUT", &uri("report"), t, Some(report))
        .await
        .json();
    // 遠隔点呼は乗務員の側が終わっても閉じない: 判定待ちで、記録はまだ書かない
    assert_eq!(
        (r["status"].clone(), r["completed_at"].clone()),
        (json!("judgment_pending"), Value::Null)
    );
    assert_eq!(
        r["report_vehicle_road_audio_url"],
        "https://audio.example.invalid/a.webm"
    );
    assert!(records(id.parse().unwrap()).await.is_empty());
    // 運行報告の後に、判定待ちになった遠隔点呼の着信 (IT点呼 の着信と同じ形)
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0].0, "report_submitted");
    assert_eq!(ev[0].1["data"]["vehicle_road_status"], "異常なし");
    assert_eq!(ev[0].1["timestamp"], "2026-10-22T22:00:00Z");
    assert_eq!(ev[1].0, "remote_tenko_pending");
    assert_eq!(
        ev[1].1,
        json!({
            "event": "remote_tenko_pending",
            "timestamp": s["started_at"],
            "tenant_id": t,
            "data": {
                "session_id": id,
                "employee_id": emp,
                "employee_name": "点呼 二郎",
                "tenko_type": "post_operation",
                "started_at": s["started_at"],
                "location": "本社",
            }
        })
    );
    // 二度目は状態が違う (400。知らせも渡さない)
    assert_eq!(
        send(
            &app,
            "PUT",
            &uri("report"),
            t,
            Some(json!({ "vehicle_road_status": "a", "driver_alternation": "b" }))
        )
        .await
        .status,
        400
    );

    assert!(events(&app).is_empty());
    let gone = format!("/api/tenko/sessions/{}/report", Uuid::new_v4());
    assert_eq!(
        send(
            &app,
            "PUT",
            &gone,
            t,
            Some(json!({ "vehicle_road_status": "a", "driver_alternation": "b" }))
        )
        .await
        .status,
        404
    );
    // 予定に指示があれば指示の確認へ (記録はまだ)
    let sch = schedule(t, emp, "post_operation", Some("給油")).await;
    let s2 = sess(
        t,
        emp,
        "post_operation",
        "自動点呼",
        "report_pending",
        &[("schedule_id", &format!("'{sch}'"))],
    )
    .await;
    let r2 = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{s2}/report"),
        t,
        Some(json!({ "vehicle_road_status": "a", "driver_alternation": "b" })),
    )
    .await
    .json();
    assert_eq!(
        (r2["status"].clone(), r2["completed_at"].clone()),
        (json!("instruction_pending"), Value::Null)
    );
    assert!(records(s2).await.is_empty());
    let done = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{s2}/instruction-confirm"),
        t,
        None,
    )
    .await
    .json();
    assert_eq!(done["status"], "completed");
    let recs = records(s2).await;
    assert_eq!(
        recs[0].2["instruction_confirmed_at"],
        done["instruction_confirmed_at"]
    );
}

#[tokio::test]
async fn safety_judgment_interrupt_resume_and_cancel() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 四郎").await;
    baseline(t, emp).await;
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "self_declaration_pending",
        &[
            ("systolic", "150"),
            ("temperature", "36.4"),
            ("medical_measured_at", "NOW()"),
        ],
    )
    .await;
    let uri = |step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let s = send(
        &app,
        "PUT",
        &uri("self-declaration"),
        t,
        Some(json!({ "illness": true, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(s["status"], "interrupted");
    assert_eq!(
        s["safety_judgment"]["failed_items"],
        json!(["systolic", "illness"])
    );
    assert_eq!(s["interrupted_at"], "2026-10-22T22:00:00Z");
    assert_eq!(records(id).await.len(), 1);
    // 安全判定の不合格 (メール) と中断 (mail: false) の 2 件 (Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(
        (ev[0].0.as_str(), ev[0].1["data"]["failed_items"].clone()),
        ("safety_judgment_fail", json!(["systolic", "illness"]))
    );
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(
        (ev[1].0.as_str(), ev[1].1["data"]["failed_items"].clone()),
        ("tenko_interrupted", json!(["systolic", "illness"]))
    );
    assert_eq!(ev[1].1["mail"], json!(false));

    // 管理者の再開: 理由が必須・管理者ログインか運行管理者の鍵が要る (キオスクの鍵は 401)・中断中だけ
    assert_eq!(
        send_h(
            &app,
            "POST",
            &uri("resume"),
            t,
            &admin_headers(),
            Some(json!({ "reason": " " }))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "POST",
            &uri("resume"),
            t,
            Some(json!({ "reason": "確認済み" }))
        )
        .await
        .status,
        401
    );
    let r = send_h(
        &app,
        "POST",
        &uri("resume"),
        t,
        &admin_headers(),
        Some(json!({ "reason": "確認済み" })),
    )
    .await
    .json();
    // 親は中断のまま再開の欄だけ書く (続きはキオスクが作る子の点呼。Refs alc-app#676)
    assert_eq!(
        (
            r["status"].clone(),
            r["resumed_by_user_id"].clone(),
            r["resume_reason"].clone()
        ),
        (json!("interrupted"), json!(ADMIN_USER), json!("確認済み"))
    );
    // 再開のたびに 1 行 (氏名は省略時にログインのメール)。再開後の段は子が始める段 (自己申告の NG = 自己申告から)
    let one_event = vec![manager_event(
        "確認済み",
        Some(ADMIN_USER),
        "admin@example.invalid",
        "self_declaration_pending",
    )];
    assert_eq!(resume_events(id).await, one_event);
    // 再開済みの点呼をもう一度は 400
    assert_eq!(
        send_h(
            &app,
            "POST",
            &uri("resume"),
            t,
            &admin_headers(),
            Some(json!({ "reason": "x" }))
        )
        .await
        .status,
        400
    );
    // 断った再開は書かない
    assert_eq!(resume_events(id).await, one_event);
    let gone = format!("/api/tenko/sessions/{}/resume", Uuid::new_v4());
    assert_eq!(
        send_h(
            &app,
            "POST",
            &gone,
            t,
            &admin_headers(),
            Some(json!({ "reason": "x" }))
        )
        .await
        .status,
        404
    );
    // 中断していない点呼は再開しない
    let running = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "daily_inspection_pending",
        &[],
    )
    .await;
    assert_eq!(
        send_h(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{running}/resume"),
            t,
            &admin_headers(),
            Some(json!({ "reason": "x" }))
        )
        .await
        .status,
        400
    );
    // 日常点検の段で中断 (自己申告・判定は済み) → 子は日常点検から
    let s2 = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[
            ("medical_measured_at", "NOW()"),
            ("self_declaration", "'{}'"),
            ("safety_judgment", "'{\"status\": \"pass\"}'"),
        ],
    )
    .await;
    let r2 = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{s2}/resume"),
        t,
        &admin_headers(),
        Some(json!({ "reason": "x" })),
    )
    .await
    .json();
    assert_eq!(r2["status"], "interrupted");
    assert_eq!(resume_events(s2).await[0].5, "daily_inspection_pending");

    // 手動の中断 (記録を書いて閉じる。webhook を積む)。終端は弾く
    let iuri = format!("/api/tenko/sessions/{running}/interrupt");
    let i = send(&app, "POST", &iuri, t, Some(json!({ "reason": "体調" })))
        .await
        .json();
    assert_eq!(
        (i["status"].clone(), i["cancel_reason"].clone()),
        (json!("interrupted"), json!("体調"))
    );
    let rec = records(running).await;
    assert_eq!((rec.len(), rec[0].0.as_str()), (1, "interrupted"));
    assert_eq!(events(&app)[0].1["data"]["reason"], "体調");
    assert_eq!(
        send(&app, "POST", &iuri, t, Some(json!({}))).await.status,
        400
    );
    assert_eq!(
        send(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{}/interrupt", Uuid::new_v4()),
            t,
            Some(json!({}))
        )
        .await
        .status,
        404
    );

    // 再開済み (キオスクの続き待ち) の中断は取り消さない (409。中断の記録を上書きしない。Refs alc-app#676)
    let c = send(
        &app,
        "POST",
        &uri("cancel"),
        t,
        Some(json!({ "reason": "取りやめ" })),
    )
    .await;
    assert_eq!(
        (c.status, c.json()["error"].clone()),
        (409, json!("session_interrupted"))
    );
    assert_eq!(session_status(id).await, "interrupted");
    // 中断した時・運行管理者が再開した時の 2 行のまま
    assert_eq!(records(id).await.len(), 2);
    // 進行中の中止 (記録を書く)。完了・中止済みは弾く
    let live = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let luri = format!("/api/tenko/sessions/{live}/cancel");
    let c = send(
        &app,
        "POST",
        &luri,
        t,
        Some(json!({ "reason": "取りやめ" })),
    )
    .await
    .json();
    assert_eq!(
        (c["status"].clone(), c["cancel_reason"].clone()),
        (json!("cancelled"), json!("取りやめ"))
    );
    assert_eq!(records(live).await.len(), 1);
    assert_eq!(
        send(&app, "POST", &luri, t, Some(json!({}))).await.status,
        400
    );
    assert_eq!(
        send(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{}/cancel", Uuid::new_v4()),
            t,
            Some(json!({}))
        )
        .await
        .status,
        404
    );

    // 基準値が無ければ体調は見ずに通す (ログに残す)
    let emp2 = employee(t, "点呼 五郎").await;
    let s4 = sess(
        t,
        emp2,
        "pre_operation",
        "自動点呼",
        "self_declaration_pending",
        &[("systolic", "200")],
    )
    .await;
    let p = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{s4}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(
        (p["status"].clone(), p["safety_judgment"]["status"].clone()),
        (json!("daily_inspection_pending"), json!("pass"))
    );
    assert!(app.logs().contains(
        &"measurements: no health baseline, safety judgment defaults to pass".to_owned()
    ));
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/self-declaration", Uuid::new_v4()),
            t,
            Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false }))
        )
        .await
        .status,
        404
    );
}

/// 再開の欄 (時刻・理由・user_id・氏名) を 1 行で: (resumed_at があるか, resume_reason, resumed_by_user_id, resumed_by_name, resume_identity_method)
fn resume_cols(data: &Value) -> (bool, Value, Value, Value, Value) {
    (
        !data["resumed_at"].is_null(),
        data["resume_reason"].clone(),
        data["resumed_by_user_id"].clone(),
        data["resumed_by_name"].clone(),
        data["resume_identity_method"].clone(),
    )
}

/// 点呼記録の列の再開の欄 (resumed_at があるか, resume_reason) を記録の順に
async fn record_resume_columns(session: Uuid) -> Vec<(bool, Option<String>)> {
    admin()
        .await
        .query(
            "SELECT resumed_at IS NOT NULL, resume_reason FROM alc_api.tenko_records \
             WHERE session_id = $1 ORDER BY recorded_at",
            &[&session],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

/// 業務前 二十 ヨ: 運行管理者が再開したら、親の点呼の記録に「中断に至った判定結果 + 再開者・理由・時刻」の行を 1 行足す
/// (中断した時の行は残す。追記だけ)。続きの子の点呼の記録は親の再開の欄を写さない (子自身の判定と親の再開者が同じ行に
/// 並ばない)。子を運行管理者が再開すれば、子の記録に子自身の判定と再開者がそろう。書けなければ再開ごと戻す
#[tokio::test]
async fn manager_resume_appends_parent_record_with_judgment() {
    reject_triggers().await;
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "再開 記録").await;
    baseline(t, emp).await;
    let key = [("X-Device-Role", "device-tenko-manager")];
    let u = |id: Uuid, step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let parent = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "self_declaration_pending",
        &[
            ("systolic", "150"),
            ("temperature", "36.4"),
            ("medical_measured_at", "NOW()"),
        ],
    )
    .await;
    let s = send(
        &app,
        "PUT",
        &u(parent, "self-declaration"),
        t,
        Some(json!({ "illness": true, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(s["status"], "interrupted");
    let failed = json!(["systolic", "illness"]);
    assert_eq!(records(parent).await.len(), 1);

    // 運行管理者の再開: 親の記録が 2 行 (中断した時・再開した時)。再開した時の行に判定と再開者・理由・時刻がそろう
    let r = send_h(
        &app,
        "POST",
        &u(parent, "resume"),
        t,
        &key,
        Some(json!({ "reason": "確認済み", "resumed_by_name": "運行 太郎" })),
    )
    .await;
    assert_eq!(r.status, 200);
    let recs = records(parent).await;
    assert_eq!(recs.len(), 2);
    let (first, second) = (&recs[0].2, &recs[1].2);
    assert_eq!(
        (recs[0].0.as_str(), recs[1].0.as_str()),
        ("interrupted", "interrupted")
    );
    assert_eq!(
        resume_cols(first),
        (false, Value::Null, Value::Null, Value::Null, Value::Null)
    );
    assert_eq!(
        resume_cols(second),
        (
            true,
            json!("確認済み"),
            Value::Null,
            json!("運行 太郎"),
            Value::Null
        )
    );
    assert_eq!(first["safety_judgment"]["failed_items"], failed);
    assert_eq!(second["safety_judgment"]["failed_items"], failed);
    assert_eq!(first["interrupted_at"], second["interrupted_at"]);
    assert_ne!(recs[0].3, recs[1].3);
    assert_eq!(
        record_resume_columns(parent).await,
        vec![(false, None), (true, Some("確認済み".to_owned()))]
    );

    // キオスクが続きの子を作り、子が別の理由で中断: 子の記録 (record_data・列) に親の再開の欄は出ない。本人確認の方法は残る
    let got = send(
        &app,
        "POST",
        &u(parent, "self-resume"),
        t,
        Some(json!({ "reason": "キオスクから", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(got.status, 200);
    let child: Uuid = got.json()["id"].as_str().unwrap().parse().unwrap();
    let i = send(
        &app,
        "POST",
        &u(child, "interrupt"),
        t,
        Some(json!({ "reason": "再び体調" })),
    )
    .await;
    assert_eq!(i.json()["status"], "interrupted");
    let crecs = records(child).await;
    assert_eq!(crecs.len(), 1);
    assert_eq!(
        resume_cols(&crecs[0].2),
        (false, Value::Null, Value::Null, Value::Null, json!("vein"))
    );
    assert_eq!(crecs[0].2["cancel_reason"], "再び体調");
    assert_eq!(record_resume_columns(child).await, vec![(false, None)]);
    // セッションの列は親の再開を写したまま (運行管理者の再開の要否 = manager_resumed に使う)、親に結んである
    let row = admin()
        .await
        .query_one(
            "SELECT resumed_by_name, parent_session_id FROM alc_api.tenko_sessions WHERE id = $1",
            &[&child],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            row.get::<_, Option<String>>(0),
            row.get::<_, Option<Uuid>>(1)
        ),
        (Some("運行 太郎".to_owned()), Some(parent))
    );

    // 子を運行管理者が再開: 子の再開した時の記録に、子自身の中断の理由と再開者がそろう。親の記録は増えない
    let r = send_h(
        &app,
        "POST",
        &u(child, "resume"),
        t,
        &key,
        Some(json!({ "reason": "再確認", "resumed_by_name": "運行 次郎" })),
    )
    .await;
    assert_eq!(r.status, 200);
    let crecs = records(child).await;
    assert_eq!(crecs.len(), 2);
    assert_eq!(
        resume_cols(&crecs[1].2),
        (
            true,
            json!("再確認"),
            Value::Null,
            json!("運行 次郎"),
            Value::Null
        )
    );
    assert_eq!(crecs[1].2["cancel_reason"], "再び体調");
    assert_eq!(records(parent).await.len(), 2);

    // 記録が書けなければ再開ごと戻す (再開の欄・再開の記録・点呼の記録のどれも残らない)
    let rejected = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[("location", "'TEST-REJECT-RECORD'")],
    )
    .await;
    let r = send_h(
        &app,
        "POST",
        &u(rejected, "resume"),
        t,
        &key,
        Some(json!({ "reason": "確認済み", "resumed_by_name": "運行 太郎" })),
    )
    .await;
    assert_eq!(r.status, 500);
    assert!(app
        .logs()
        .iter()
        .any(|l| l.starts_with("measurements: session resume failed: db (")));
    let row = admin()
        .await
        .query_one(
            "SELECT resumed_by_name FROM alc_api.tenko_sessions WHERE id = $1",
            &[&rejected],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Option<String>>(0), None);
    assert!(resume_events(rejected).await.is_empty());
    assert!(records(rejected).await.is_empty());
}

/// 要件 10 の下限側: 切り替えていない点呼で、血圧の最低が下限を下回る・体温が下限を下回ると安全判定で中断する
#[tokio::test]
async fn safety_judgment_interrupts_below_lower_bounds() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "下限 一郎").await;
    baseline(t, emp).await;
    // 基準 120/80 ±10・36.5 ±0.5。最低 69 / 体温 35.9 は下限を下回る
    for (values, item) in [
        (
            [
                ("systolic", "120"),
                ("diastolic", "69"),
                ("temperature", "36.5"),
            ],
            "diastolic",
        ),
        (
            [
                ("systolic", "120"),
                ("diastolic", "80"),
                ("temperature", "35.9"),
            ],
            "temperature",
        ),
    ] {
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "self_declaration_pending",
            &values,
        )
        .await;
        let s = send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{id}/self-declaration"),
            t,
            Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
        )
        .await
        .json();
        assert_eq!(
            (
                s["status"].clone(),
                s["safety_judgment"]["failed_items"].clone()
            ),
            (json!("interrupted"), json!([item]))
        );
    }
}

/// 日常点検: 値は ok / ng だけ。NG は中止・記録・webhook。携行品のマスタが無ければ本人確認済みへ
#[tokio::test]
async fn daily_inspection_and_carrying_items() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 六郎").await;
    let all = |v: &str| json!({ "brakes": v, "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" });
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "daily_inspection_pending",
        &[],
    )
    .await;
    let uri = format!("/api/tenko/sessions/{id}/daily-inspection");
    assert_eq!(
        send(&app, "PUT", &uri, t, Some(all("bad"))).await.status,
        400
    );
    let ok = send(&app, "PUT", &uri, t, Some(all("ok"))).await.json();
    assert_eq!(ok["status"], "identity_verified");
    assert_eq!(
        send(&app, "PUT", &uri, t, Some(all("ok"))).await.status,
        400
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/daily-inspection", Uuid::new_v4()),
            t,
            Some(all("ok"))
        )
        .await
        .status,
        404
    );

    let ng = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "daily_inspection_pending",
        &[],
    )
    .await;
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{ng}/daily-inspection"),
        t,
        Some(all("ng")),
    )
    .await
    .json();
    assert_eq!(
        (s["status"].clone(), s["cancel_reason"].clone()),
        (json!("cancelled"), json!("日常点検異常"))
    );
    assert_eq!(s["daily_inspection"]["brakes"], "ng");
    assert_eq!(records(ng).await.len(), 1);
    let ev = events(&app);
    assert_eq!(
        (
            ev[0].0.as_str(),
            ev[0].1["data"]["inspection"]["brakes"].clone()
        ),
        ("inspection_ng", json!("ng"))
    );
    // 中止の取消は mail: false (同じ出来事のメールは inspection_ng。Refs alc-app#1088)
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[1].0, "tenko_cancelled");
    assert_eq!(ev[1].1["mail"], json!(false));
    assert_eq!(ev[1].1["data"]["cancel_reason"], "日常点検異常");

    // 携行品: 状態の検査と、マスタに無い (別のテナントの) 品目の名前は空
    let c = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "carrying_items_pending",
        &[],
    )
    .await;
    let other = tenant().await;
    let foreign: Uuid = admin()
        .await
        .query_one("INSERT INTO alc_api.carrying_items (tenant_id, item_name) VALUES ($1, '他社') RETURNING id", &[&other])
        .await
        .unwrap()
        .get(0);
    let got = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{c}/carrying-items"),
        t,
        Some(json!({ "checks": [ { "item_id": foreign, "checked": false } ] })),
    )
    .await
    .json();
    assert_eq!(got["carrying_items_checked"]["items"][0]["item_name"], "");
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{c}/carrying-items"),
            t,
            Some(json!({ "checks": [] }))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/carrying-items", Uuid::new_v4()),
            t,
            Some(json!({ "checks": [] }))
        )
        .await
        .status,
        404
    );
}

/// 遠隔点呼への切り替え・医療と指示の確認の検査
#[tokio::test]
async fn escalate_medical_and_instruction_guards() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 七郎").await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let uri = format!("/api/tenko/sessions/{id}/escalate-remote");
    assert_eq!(
        send(&app, "PUT", &uri, t, Some(json!({ "reason": "  " })))
            .await
            .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &uri,
            t,
            Some(json!({ "reason": "x".repeat(201) }))
        )
        .await
        .status,
        400
    );
    let e = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "reason": " 血圧計の故障 " })),
    )
    .await
    .json();
    assert_eq!(
        (
            e["tenko_method"].clone(),
            e["remote_escalation_reason"].clone(),
            e["status"].clone()
        ),
        (
            json!("遠隔点呼"),
            json!("血圧計の故障"),
            json!("medical_pending")
        )
    );
    // 遠隔点呼は血圧なしで医療を受ける
    let m = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(json!({ "temperature": 36.5, "medical_manual_input": true })),
    )
    .await
    .json();
    assert_eq!(
        (m["status"].clone(), m["medical_manual_input"].clone()),
        (json!("self_declaration_pending"), json!(true))
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{id}/medical"),
            t,
            Some(json!({}))
        )
        .await
        .json()["error"],
        "invalid_session_status"
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/medical", Uuid::new_v4()),
            t,
            Some(json!({}))
        )
        .await
        .json(),
        json!({ "error": "session_not_found" })
    );
    // 二重の切り替え・終了済み・無い
    assert_eq!(
        send(&app, "PUT", &uri, t, Some(json!({ "reason": "x" })))
            .await
            .status,
        400
    );
    let done = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{done}/escalate-remote"),
            t,
            Some(json!({ "reason": "x" }))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/escalate-remote", Uuid::new_v4()),
            t,
            Some(json!({ "reason": "x" }))
        )
        .await
        .status,
        404
    );
    // 指示の確認は指示待ちだけ
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{done}/instruction-confirm"),
            t,
            None
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{}/instruction-confirm", Uuid::new_v4()),
            t,
            None
        )
        .await
        .status,
        404
    );
    // 予定の乗務員が違うと 400、無い予定は 404
    let other = employee(t, "点呼 別人").await;
    let sch = schedule(t, other, "pre_operation", Some("安全運転")).await;
    assert_eq!(
        send(
            &app,
            "POST",
            "/api/tenko/sessions/start",
            t,
            Some(json!({ "schedule_id": sch, "employee_id": emp }))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send(
            &app,
            "POST",
            "/api/tenko/sessions/start",
            t,
            Some(json!({ "schedule_id": Uuid::new_v4(), "employee_id": emp }))
        )
        .await
        .status,
        404
    );
}

/// キオスクの自己再開: 理由が必須・終端は弾く・1 回まで・AuthUser が無ければ再開した人は空
#[tokio::test]
async fn self_resume_rules() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 八郎").await;
    // 運転者が自分で止めた中断 (運行管理者が再開していない)
    let id = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    let uri = format!("/api/tenko/sessions/{id}/self-resume");
    let ok_body = || json!({ "reason": "x", "identity": { "employee_id": emp, "method": "vein" } });
    assert_eq!(
        send(
            &app,
            "POST",
            &uri,
            t,
            Some(json!({ "reason": " ", "identity": { "employee_id": emp, "method": "vein" } }))
        )
        .await
        .json()["error"],
        "reason_required"
    );
    // 本人確認 (業務前 十三): 照合した社員と方法が無い・方法が違うと 400、別の人なら 403 (鍵だけでは再開させない)
    for body in [
        json!({ "reason": "x" }),
        json!({ "reason": "x", "identity": { "employee_id": emp, "method": "card" } }),
    ] {
        let got = send(&app, "POST", &uri, t, Some(body)).await;
        assert_eq!(
            (got.status, got.json()["error"].clone()),
            (400, json!("identity_required"))
        );
    }
    let other = employee(t, "点呼 別人").await;
    let got = send(
        &app,
        "POST",
        &uri,
        t,
        Some(json!({ "reason": "x", "identity": { "employee_id": other, "method": "vein" } })),
    )
    .await;
    assert_eq!(
        (got.status, got.json()["error"].clone()),
        (403, json!("identity_mismatch"))
    );
    // 運転者が自分で止めた点呼 (運行管理者が再開していない) は途中から続けさせない (2025/10/6 FAQ)
    let got = send(&app, "POST", &uri, t, Some(ok_body())).await;
    assert_eq!(
        (got.status, got.json()["error"].clone()),
        (400, json!("manager_resume_required"))
    );
    // 中断していない点呼 (古い作りで運行管理者が段へ戻した点呼を含む) は受けない
    let managed = [
        ("resumed_at", "NOW()"),
        ("resume_reason", "'確認'"),
        ("resumed_by_name", "'運行 太郎'"),
    ];
    let legacy = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &managed,
    )
    .await;
    assert_eq!(
        send(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{legacy}/self-resume"),
            t,
            Some(ok_body())
        )
        .await
        .json()["error"],
        "session_not_resumable"
    );
    // 子の点呼を始められない点呼 (業務前・業務後でない) も受けない
    let normal = sess(t, emp, "normal", "通常点呼", "interrupted", &managed).await;
    assert_eq!(
        send(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{normal}/self-resume"),
            t,
            Some(ok_body())
        )
        .await
        .json()["error"],
        "session_not_resumable"
    );
    let gone = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{}/self-resume", Uuid::new_v4()),
        t,
        Some(ok_body()),
    )
    .await;
    assert_eq!(
        (gone.status, gone.json()),
        (404, json!({ "error": "session_not_found" }))
    );
    // 何も作っていない
    let children: i64 = admin()
        .await
        .query_one(
            "SELECT count(*) FROM alc_api.tenko_sessions WHERE tenant_id = $1 AND parent_session_id IS NOT NULL",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(children, 0);
}

/// 測定の値と時刻 (temperature, systolic, medical_measured_at が `at` と同じか, bp_measured_at が `bp_at` と同じか (空 = NULL), result)
async fn measurement_values(
    mid: &Value,
    at: &str,
    bp_at: &str,
) -> (Option<f64>, Option<i32>, bool, bool, Option<String>) {
    let mid: Uuid = mid.as_str().unwrap().parse().unwrap();
    let r = admin()
        .await
        .query_one(
            "SELECT temperature, systolic, medical_measured_at IS NOT DISTINCT FROM NULLIF($2::text, '')::timestamptz, \
                 bp_measured_at IS NOT DISTINCT FROM NULLIF($3::text, '')::timestamptz, result \
             FROM alc_api.measurements WHERE id = $1",
            &[&mid, &at, &bp_at],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4))
}

/// 中断した点呼 (親) に結ぶ子の点呼 (alc-migrations 259。Refs alc-app#676): 子は中断した段から始め、前の段の結果を写し、
/// 本人確認は取り直す。親の点呼・測定は変えない。親 1 件に子 1 件。一覧・1 件取得に親と子の id
#[tokio::test]
async fn self_resume_creates_child_from_interrupted_stage() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 子郎").await;
    let resumed = [
        ("resumed_at", "'2026-10-22T21:55:00Z'"),
        ("resume_reason", "'確認'"),
        ("resumed_by_name", "'運行 太郎'"),
        (
            "resumed_by_user_id",
            "'0b9f5a52-6a1e-4c1b-9d2a-3f4e5d6c7b8a'",
        ),
    ];
    let with = |extra: &[(&'static str, &'static str)]| -> Vec<(&'static str, &'static str)> {
        resumed.iter().chain(extra.iter()).copied().collect()
    };
    let cont = |id: Uuid| format!("/api/tenko/sessions/{id}/self-resume");
    let body = || json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" }, "identity_face_photo_url": " https://r2.invalid/face-child.jpg " });

    // 1. 体温・血圧の許容外で中断 → 子は体温・血圧の測り直しから (値は写さない・新しい測定)
    let sched = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let sched_lit: &'static str = Box::leak(format!("'{sched}'").into_boxed_str());
    let vitals = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&[
            ("temperature", "37.9"),
            ("systolic", "170"),
            ("medical_measured_at", "'2026-10-22T21:50:00Z'"),
            (
                "safety_judgment",
                "'{\"status\": \"fail\", \"failed_items\": [\"systolic\"]}'",
            ),
            ("schedule_id", sched_lit),
            ("vehicle_number", "'札幌 100 あ 12-34'"),
            ("vehicle_number_source", "'schedule'"),
            ("responsible_manager_name", "'運行 管理者'"),
            ("interrupted_at", "'2026-10-22T21:51:00Z'"),
        ]),
    )
    .await;
    let before = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{vitals}"),
        t,
        None,
    )
    .await
    .json();
    let c = send_h(
        &app,
        "POST",
        &cont(vitals),
        t,
        &[("X-Device-Id", "kiosk-3")],
        Some(body()),
    )
    .await;
    assert_eq!(c.status, 200);
    let c = c.json();
    let child: Uuid = c["id"].as_str().unwrap().parse().unwrap();
    assert_ne!(child, vitals);
    assert_eq!(
        (
            c["status"].clone(),
            c["parent_session_id"].clone(),
            c["tenko_method"].clone(),
            c["schedule_id"].clone(),
            c["vehicle_number"].clone(),
            c["vehicle_number_source"].clone(),
            c["responsible_manager_name"].clone(),
        ),
        (
            json!("medical_pending"),
            json!(vitals),
            json!("自動点呼"),
            json!(sched),
            json!("札幌 100 あ 12-34"),
            json!("schedule"),
            json!("運行 管理者"),
        )
    );
    // 測り直すので値は写さない。判定・自己申告も無い (また許容外なら中断してよい)
    assert_eq!(
        (
            c["temperature"].clone(),
            c["systolic"].clone(),
            c["safety_judgment"].clone(),
            c["interrupted_at"].clone()
        ),
        (Value::Null, Value::Null, Value::Null, Value::Null)
    );
    assert_ne!(c["measurement_id"], before["measurement_id"]);
    // 再開の欄は親の写し (子の点呼の記録に再開を判断した運行管理者が載る)。本人確認は今回のもの
    assert_eq!(
        (
            c["resumed_by_name"].clone(),
            c["resume_reason"].clone(),
            c["resumed_by_user_id"].clone(),
            c["resume_identity_method"].clone(),
            c["identity_face_photo_url"].clone(),
        ),
        (
            json!("運行 太郎"),
            json!("確認"),
            json!(ADMIN_USER),
            json!("vein"),
            json!("https://r2.invalid/face-child.jpg"),
        )
    );
    assert!(c["identity_verified_at"].is_string());
    // 本人確認の記録は子に、再開の記録は親に (再開後の段は子の status)
    assert_eq!(
        identity_events(child).await,
        vec![(
            "resume".to_owned(),
            Some("vein".to_owned()),
            Some("kiosk-3".to_owned()),
            Some("https://r2.invalid/face-child.jpg".to_owned())
        )]
    );
    assert!(identity_events(vitals).await.is_empty());
    assert_eq!(
        resume_events(vitals).await,
        vec![(
            "self".to_owned(),
            Some("再開".to_owned()),
            None,
            None,
            Some("vein".to_owned()),
            "medical_pending".to_owned(),
            false,
        )]
    );
    assert!(resume_events(child).await.is_empty());
    // 親は何も変わらない (status・測定の値)。1 件取得は子の id を出す
    let after = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{vitals}"),
        t,
        None,
    )
    .await
    .json();
    assert_eq!(after["child_session_id"], json!(child));
    assert_eq!(after["parent_session_id"], Value::Null);
    // 段階は子の有無と同じ根拠で動く: 子を作る前は再開済み (キオスクの続き待ち)、作った後は子で続けた親
    assert_eq!(
        (before["phase"].clone(), after["phase"].clone()),
        (json!("resumed_waiting"), json!("continued"))
    );
    // 子の有無から決まる 2 欄 (child_session_id・phase) を子を作る前の値に戻すと、ほかは何も変わらない
    let mut a = after.clone();
    a["child_session_id"] = Value::Null;
    a["phase"] = before["phase"].clone();
    assert_eq!(a, before);
    let parent_values = (Some(37.9), Some(170), true, true, None);
    assert_eq!(
        measurement_values(&before["measurement_id"], "2026-10-22T21:50:00Z", "").await,
        parent_values
    );
    // 子の 1 件取得は親の id、一覧は両方
    let got = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{child}"),
        t,
        None,
    )
    .await
    .json();
    assert_eq!(
        (
            got["parent_session_id"].clone(),
            got["child_session_id"].clone()
        ),
        (json!(vitals), Value::Null)
    );
    let list = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions?employee_id={emp}"),
        t,
        None,
    )
    .await
    .json();
    let find = |id: Uuid| {
        list["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["id"] == json!(id))
            .unwrap()
            .clone()
    };
    assert_eq!(
        (
            find(vitals)["child_session_id"].clone(),
            find(child)["parent_session_id"].clone()
        ),
        (json!(child), json!(vitals))
    );
    // 親 1 件に子 1 件 (2 回目は受けない)
    let again = send(&app, "POST", &cont(vitals), t, Some(body())).await;
    assert_eq!(
        (again.status, again.json()["error"].clone()),
        (400, json!("session_not_resumable"))
    );

    // 2. 自己申告の NG で中断 → 自己申告から (体温・血圧は時刻ごと新しい測定へ写す。判定は写さない)
    let decl = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&[
            ("temperature", "36.5"),
            ("systolic", "121"),
            ("medical_measured_at", "'2026-10-22T21:50:00Z'"),
            ("bp_measured_at", "'2026-10-22T21:40:00Z'"),
            ("self_declaration", "'{\"illness\": true}'"),
            (
                "safety_judgment",
                "'{\"status\": \"fail\", \"failed_items\": [\"illness\"]}'",
            ),
        ]),
    )
    .await;
    let parent_decl = send(&app, "GET", &format!("/api/tenko/sessions/{decl}"), t, None)
        .await
        .json();
    let c = send(&app, "POST", &cont(decl), t, Some(body()))
        .await
        .json();
    assert_eq!(
        (
            c["status"].clone(),
            c["temperature"].clone(),
            c["systolic"].clone(),
            c["medical_measured_at"].clone(),
            c["self_declaration"].clone(),
            c["safety_judgment"].clone(),
        ),
        (
            json!("self_declaration_pending"),
            json!(36.5),
            json!(121),
            json!("2026-10-22T21:50:00Z"),
            Value::Null,
            Value::Null,
        )
    );
    assert_ne!(c["measurement_id"], parent_decl["measurement_id"]);
    assert_eq!(
        measurement_values(
            &c["measurement_id"],
            "2026-10-22T21:50:00Z",
            "2026-10-22T21:40:00Z"
        )
        .await,
        (Some(36.5), Some(121), true, true, None)
    );

    // 3. アルコールの段で中断 (携行品は済み) → アルコールから。自己申告・判定・日常点検・携行品 (確認の行も) を写す
    let item: Uuid = admin()
        .await
        .query_one(
            "INSERT INTO alc_api.carrying_items (tenant_id, item_name) VALUES ($1, '免許証') RETURNING id",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);
    let carried = [
        ("temperature", "36.5"),
        ("medical_measured_at", "'2026-10-22T21:50:00Z'"),
        ("self_declaration", "'{\"illness\": false}'"),
        (
            "safety_judgment",
            "'{\"status\": \"pass\", \"failed_items\": []}'",
        ),
        ("daily_inspection", "'{\"brakes\": \"ok\"}'"),
        ("carrying_items_checked", "'[true]'"),
    ];
    let alc = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&carried),
    )
    .await;
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.tenko_carrying_item_checks (session_id, item_id, item_name, checked, checked_at) \
             VALUES ($1, $2, '免許証', true, '2026-10-22T21:52:00Z')",
            &[&alc, &item],
        )
        .await
        .unwrap();
    let c = send(&app, "POST", &cont(alc), t, Some(body())).await.json();
    assert_eq!(
        (
            c["status"].clone(),
            c["self_declaration"].clone(),
            c["safety_judgment"]["status"].clone(),
            c["daily_inspection"].clone(),
            c["carrying_items_checked"].clone(),
            c["temperature"].clone(),
        ),
        (
            json!("identity_verified"),
            json!({ "illness": false }),
            json!("pass"),
            json!({ "brakes": "ok" }),
            json!([true]),
            json!(36.5),
        )
    );
    let checks: Vec<(Uuid, bool)> = admin()
        .await
        .query(
            "SELECT item_id, checked FROM alc_api.tenko_carrying_item_checks WHERE session_id = $1",
            &[&c["id"].as_str().unwrap().parse::<Uuid>().unwrap()],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(checks, vec![(item, true)]);
    // 携行品の段で中断 → 携行品から (マスタがあるので)。日常点検までを写す
    let mut before_carry = carried.to_vec();
    before_carry.pop();
    let carry = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&before_carry),
    )
    .await;
    let c = send(&app, "POST", &cont(carry), t, Some(body()))
        .await
        .json();
    assert_eq!(
        (c["status"].clone(), c["carrying_items_checked"].clone()),
        (json!("carrying_items_pending"), Value::Null)
    );
    // 写した体温が有効時間 (30 分) を過ぎていれば測り直しから
    let mut stale = carried.to_vec();
    stale[1] = ("medical_measured_at", "'2026-10-22T20:00:00Z'");
    let old = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&stale),
    )
    .await;
    let c = send(&app, "POST", &cont(old), t, Some(body())).await.json();
    assert_eq!(c["status"], "medical_pending");
    assert_eq!(resume_events(old).await[0].5, "medical_pending");

    // 4. 指示の確認の段で中断 (アルコール済み) → 指示の確認から。親の測定をそのまま指す (アルコールの値も)
    let mut measured = carried.to_vec();
    measured.push(("result", "'normal'"));
    let instr = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&measured),
    )
    .await;
    let p = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{instr}"),
        t,
        None,
    )
    .await
    .json();
    let c = send(&app, "POST", &cont(instr), t, Some(body()))
        .await
        .json();
    assert_eq!(
        (
            c["status"].clone(),
            c["measurement_id"].clone(),
            c["alcohol_result"].clone()
        ),
        (
            json!("instruction_pending"),
            p["measurement_id"].clone(),
            json!("normal")
        )
    );

    // 5. 業務後: アルコールの前 → アルコールから (新しい測定) / 後 → 運行報告から (親の測定)
    let post = sess(
        t,
        emp,
        "post_operation",
        "自動点呼",
        "interrupted",
        &with(&[]),
    )
    .await;
    let c = send(&app, "POST", &cont(post), t, Some(body()))
        .await
        .json();
    assert_eq!(c["status"], "identity_verified");
    assert!(c["measurement_id"].is_string());
    let post2 = sess(
        t,
        emp,
        "post_operation",
        "自動点呼",
        "interrupted",
        &with(&[("result", "'normal'")]),
    )
    .await;
    let p = send(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{post2}"),
        t,
        None,
    )
    .await
    .json();
    let c = send(&app, "POST", &cont(post2), t, Some(body()))
        .await
        .json();
    assert_eq!(
        (c["status"].clone(), c["measurement_id"].clone()),
        (json!("report_pending"), p["measurement_id"].clone())
    );

    // 6. 子が測り直してまた許容外なら、子がまた中断する (運行管理者の再開は子の点呼に対して)
    baseline(t, emp).await;
    let got = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{child}/medical"),
        t,
        Some(json!({ "temperature": 36.6, "systolic": 175, "diastolic": 80 })),
    )
    .await
    .json();
    assert_eq!(
        (got["status"].clone(), got["systolic"].clone()),
        (json!("interrupted"), json!(175))
    );
    // 親の測定は変わらない
    assert_eq!(
        measurement_values(&before["measurement_id"], "2026-10-22T21:50:00Z", "").await,
        parent_values
    );
}

/// 親の点呼は同じテナントの点呼だけを指せる (alc-migrations 259 の複合の外部キー)。自分自身も指せない
#[tokio::test]
async fn parent_session_must_be_same_tenant() {
    let t = tenant().await;
    let other = tenant().await;
    let emp = employee(t, "点呼 親").await;
    let emp2 = employee(other, "点呼 他社").await;
    let parent = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    let db = admin().await;
    let insert = "INSERT INTO alc_api.tenko_sessions (tenant_id, employee_id, tenko_type, tenko_method, status, parent_session_id) \
                  VALUES ($1, $2, 'pre_operation', '自動点呼', 'medical_pending', $3)";
    let err = db
        .execute(insert, &[&other, &emp2, &parent])
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("23503"));
    // 同じテナントなら指せる。2 件目は部分 UNIQUE で断る
    db.execute(insert, &[&t, &emp, &parent]).await.unwrap();
    let err = db.execute(insert, &[&t, &emp, &parent]).await.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("23505"));
    let err = db
        .execute(
            "UPDATE alc_api.tenko_sessions SET parent_session_id = id WHERE id = $1",
            &[&parent],
        )
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("23514"));
}

/// 運行管理者の判定 (rust の device_dev_axis_test の点呼の検査を含む)
#[tokio::test]
async fn manager_judgment_rules() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "点呼 九郎").await;
    let judge = manager(t, "manager").await;
    let driver_only = manager(t, "driver").await;
    let auto = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    let it = sess(t, emp, "pre_operation", "IT点呼", "completed", &[]).await;
    let remote = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let key = [("X-Device-Role", "device-tenko-manager")];
    let dev_key = [
        ("X-Device-Role", "device-tenko-manager"),
        ("X-Device-Dev", "1"),
    ];
    let body = |j: &str, by: Uuid, m: Option<&str>| json!({ "judgment": j, "judged_by_employee_id": by, "reason": "確認", "method": m, "alternative_measure": "交代" });
    let u = |id: Uuid| format!("/api/tenko/sessions/{id}/judgment");

    // 管理者ログインでも運行管理者の鍵でもない → 401。判定の値・判定した人の検査
    assert_eq!(
        send(&app, "POST", &u(auto), t, Some(body("ok", judge, None)))
            .await
            .status,
        401
    );
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &admin_headers(),
            Some(body("maybe", judge, None))
        )
        .await
        .status,
        400
    );
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &admin_headers(),
            Some(body("ok", Uuid::new_v4(), None))
        )
        .await
        .status,
        403
    );
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &admin_headers(),
            Some(body("ok", driver_only, None))
        )
        .await
        .status,
        403
    );
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(Uuid::new_v4()),
            t,
            &admin_headers(),
            Some(body("ok", judge, None))
        )
        .await
        .status,
        404
    );
    // 管理者は点呼の方法で絞らない (自動点呼に確認の方法は付けない)
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &admin_headers(),
            Some(body("ok", judge, Some("it")))
        )
        .await
        .status,
        400
    );
    let a = send_h(
        &app,
        "POST",
        &u(auto),
        t,
        &admin_headers(),
        Some(body("ng", judge, None)),
    )
    .await
    .json();
    assert_eq!(
        (
            a["manager_judgment"].clone(),
            a["manager_judgment_by"].clone()
        ),
        (json!("ng"), json!(judge))
    );
    // dev でない運行管理者の鍵は IT点呼 だけ。IT点呼 は確認の方法が要る (入っていれば押し直しで省ける)
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &key,
            Some(body("ok", judge, None))
        )
        .await
        .status,
        403
    );
    assert_eq!(
        send_h(&app, "POST", &u(it), t, &key, Some(body("ok", judge, None)))
            .await
            .status,
        400
    );
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(it),
            t,
            &key,
            Some(body("ok", judge, Some("phone")))
        )
        .await
        .status,
        400
    );
    let k = send_h(
        &app,
        "POST",
        &u(it),
        t,
        &key,
        Some(body("ok", judge, Some("in_person"))),
    )
    .await
    .json();
    assert_eq!(k["manager_judgment_method"], "in_person");
    let again = send_h(&app, "POST", &u(it), t, &key, Some(body("ng", judge, None)))
        .await
        .json();
    assert_eq!(
        (
            again["manager_judgment"].clone(),
            again["manager_judgment_method"].clone()
        ),
        (json!("ng"), json!("in_person"))
    );
    // 遠隔点呼は dev でない運行管理者の鍵でも判定できる (席の点呼受付で通話して判定する)。確認の方法は付けない
    let r = send_h(
        &app,
        "POST",
        &u(remote),
        t,
        &key,
        Some(body("ok", judge, None)),
    )
    .await;
    assert_eq!(r.status, 200);
    let r = r.json();
    assert_eq!(
        (r["manager_judgment"].clone(), r["status"].clone()),
        (json!("ok"), json!("completed"))
    );
    // dev の運行管理者の鍵は dev のセッションだけ見え、点呼の方法で絞らない
    let dev_auto = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[("is_dev", "true")],
    )
    .await;
    assert_eq!(
        send_h(
            &app,
            "POST",
            &u(auto),
            t,
            &dev_key,
            Some(body("ok", judge, None))
        )
        .await
        .status,
        404
    );
    let d = send_h(
        &app,
        "POST",
        &u(dev_auto),
        t,
        &dev_key,
        Some(body("ok", judge, None)),
    )
    .await
    .json();
    assert_eq!(d["manager_judgment"], "ok");
}

/// 一覧の絞り込みと頁、dev の軸
#[tokio::test]
async fn list_filters_and_paging() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let emp = employee(t, "一覧 一郎").await;
    let emp2 = employee(t, "一覧 二郎").await;
    let a = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[
            ("started_at", "'2026-10-01T00:00:00Z'"),
            ("created_at", "'2026-10-01T00:00:00Z'"),
        ],
    )
    .await;
    let b = sess(
        t,
        emp2,
        "post_operation",
        "IT点呼",
        "completed",
        &[
            ("started_at", "'2026-10-02T00:00:00Z'"),
            ("created_at", "'2026-10-02T00:00:00Z'"),
            ("manager_judgment", "'ok'"),
        ],
    )
    .await;
    let c = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "interrupted",
        &[
            ("started_at", "'2026-10-03T00:00:00Z'"),
            ("created_at", "'2026-10-03T00:00:00Z'"),
        ],
    )
    .await;
    sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[("is_dev", "true")],
    )
    .await;
    let oe = employee(other, "他社").await;
    sess(other, oe, "pre_operation", "自動点呼", "completed", &[]).await;

    let ids = |v: &Value| -> Vec<String> {
        v["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = send(&app, "GET", "/api/tenko/sessions", t, None)
        .await
        .json();
    assert_eq!(
        (
            ids(&all),
            all["total"].clone(),
            all["page"].clone(),
            all["per_page"].clone()
        ),
        (
            vec![c.to_string(), b.to_string(), a.to_string()],
            json!(3),
            json!(1),
            json!(50)
        )
    );
    for (q, want) in [
        (format!("employee_id={emp}"), vec![c, a]),
        ("status=completed".to_owned(), vec![b, a]),
        ("tenko_type=post_operation".to_owned(), vec![b]),
        (
            "tenko_method=%E9%81%A0%E9%9A%94%E7%82%B9%E5%91%BC".to_owned(),
            vec![c],
        ),
        ("judgment_pending=true".to_owned(), vec![c, a]),
        ("judgment_pending=false".to_owned(), vec![c, b, a]),
        (
            "date_from=2026-10-02T00:00:00Z&date_to=2026-10-02T12:00:00Z".to_owned(),
            vec![b],
        ),
    ] {
        let got = send(&app, "GET", &format!("/api/tenko/sessions?{q}"), t, None)
            .await
            .json();
        assert_eq!(
            ids(&got),
            want.iter().map(Uuid::to_string).collect::<Vec<_>>(),
            "{q}"
        );
    }
    let page = send(
        &app,
        "GET",
        "/api/tenko/sessions?page=2&per_page=2",
        t,
        None,
    )
    .await
    .json();
    assert_eq!(
        (ids(&page), page["total"].clone()),
        (vec![a.to_string()], json!(3))
    );
    let dev = send_h(
        &app,
        "GET",
        "/api/tenko/sessions",
        t,
        &[("X-Device-Dev", "1")],
        None,
    )
    .await
    .json();
    assert_eq!(dev["total"], 1);
    assert_eq!(
        send(
            &app,
            "GET",
            &format!("/api/tenko/sessions/{a}"),
            other,
            None
        )
        .await
        .status,
        404
    );
    assert_eq!(
        support::call(&app, "GET", "/api/tenko/sessions", None, None)
            .await
            .status,
        401
    );
    list_filters_by_office_and_device().await;
}

/// 一覧の営業所・端末の絞り込みと応答の `device_id`。1 台の端末が 2 つの営業所に所属しても、どちらの営業所でも出る
/// ([`list_filters_and_paging`] から呼ぶ。CI の本数は変えない)
async fn list_filters_by_office_and_device() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let emp = employee(t, "営業所 一郎").await;
    let a = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[
            ("device_id", "'kiosk-shared'"),
            ("created_at", "'2026-10-01T00:00:00Z'"),
        ],
    )
    .await;
    let b = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[
            ("device_id", "'kiosk-solo'"),
            ("created_at", "'2026-10-02T00:00:00Z'"),
        ],
    )
    .await;
    // 測定の無いセッション (端末は null)
    let c = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "interrupted",
        &[("created_at", "'2026-10-03T00:00:00Z'")],
    )
    .await;
    let db = admin().await;
    let office = |tenant: Uuid, name: &'static str| {
        let db = &db;
        async move {
            db.query_one(
                "INSERT INTO alc_api.tenko_offices (tenant_id, name) VALUES ($1, $2) RETURNING id",
                &[&tenant, &name],
            )
            .await
            .unwrap()
            .get::<_, Uuid>(0)
        }
    };
    let attach = |tenant: Uuid, device: &'static str, office: Uuid| {
        let db = &db;
        async move {
            db.execute(
                "INSERT INTO alc_api.tenko_office_devices (tenant_id, device_id, office_id) VALUES ($1, $2, $3)",
                &[&tenant, &device, &office],
            )
            .await
            .unwrap();
        }
    };
    let hq1 = office(t, "本社営業所 1").await;
    let hq2 = office(t, "本社営業所 2").await;
    let branch = office(t, "支店").await;
    let empty = office(t, "端末なし").await;
    attach(t, "kiosk-shared", hq1).await;
    attach(t, "kiosk-shared", hq2).await;
    attach(t, "kiosk-solo", branch).await;
    // 他社の営業所に同じ名前の端末が在っても混ざらない
    let other_office = office(other, "他社").await;
    attach(other, "kiosk-solo", other_office).await;

    let ids = |v: &Value| -> Vec<String> {
        v["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = send(&app, "GET", "/api/tenko/sessions", t, None)
        .await
        .json();
    assert_eq!(
        (ids(&all), all["total"].clone()),
        (vec![c.to_string(), b.to_string(), a.to_string()], json!(3))
    );
    let devices: Vec<Value> = all["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["device_id"].clone())
        .collect();
    assert_eq!(
        devices,
        vec![Value::Null, json!("kiosk-solo"), json!("kiosk-shared")]
    );
    // 一覧の要素はセッションの欄を平らに持つ
    assert_eq!(all["sessions"][2]["tenko_method"], "自動点呼");
    for (q, want) in [
        (format!("office_id={hq1}"), vec![a]),
        (format!("office_id={hq2}"), vec![a]),
        (format!("office_id={branch}"), vec![b]),
        (format!("office_id={empty}"), vec![]),
        (format!("office_id={other_office}"), vec![]),
        ("device_id=kiosk-solo".to_owned(), vec![b]),
        ("device_id=kiosk-shared".to_owned(), vec![a]),
        (format!("device_id=kiosk-solo&office_id={hq1}"), vec![]),
    ] {
        let got = send(&app, "GET", &format!("/api/tenko/sessions?{q}"), t, None)
            .await
            .json();
        assert_eq!(
            (ids(&got), got["total"].clone()),
            (
                want.iter().map(Uuid::to_string).collect::<Vec<_>>(),
                json!(want.len())
            ),
            "{q}"
        );
    }
}

/// 一覧と 1 件取得の `bp_measured_at` (点呼に写した測定台の血圧の時刻)。測定台の血圧を写した点呼は時刻が入り、
/// 点呼の場で測った (NULL) ・測定の無い点呼は null。体温の時刻に落とさない (画面が null を「点呼時に測定」と読む)。
/// 1 件取得は `medical_pending` 以外でも出す。他社の一覧には出ない
#[tokio::test]
async fn sessions_show_stand_bp_measured_at() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let emp = employee(t, "血圧 時刻").await;
    let stand = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "completed",
        &[
            ("systolic", "128"),
            ("diastolic", "82"),
            ("medical_measured_at", "'2026-10-01T00:10:00Z'"),
            ("bp_measured_at", "'2026-10-01T00:00:00Z'"),
            ("created_at", "'2026-10-01T00:00:00Z'"),
        ],
    )
    .await;
    let at_tenko = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "completed",
        &[
            ("systolic", "130"),
            ("diastolic", "84"),
            ("medical_measured_at", "'2026-10-02T00:10:00Z'"),
            ("created_at", "'2026-10-02T00:00:00Z'"),
        ],
    )
    .await;
    let none = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "interrupted",
        &[("created_at", "'2026-10-03T00:00:00Z'")],
    )
    .await;

    let all = send(&app, "GET", "/api/tenko/sessions", t, None)
        .await
        .json();
    let listed: Vec<(Value, Value)> = all["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["id"].clone(), s["bp_measured_at"].clone()))
        .collect();
    assert_eq!(
        listed,
        vec![
            (json!(none.to_string()), Value::Null),
            (json!(at_tenko.to_string()), Value::Null),
            (json!(stand.to_string()), json!("2026-10-01T00:00:00Z")),
        ]
    );
    for (id, want) in [
        (stand, json!("2026-10-01T00:00:00Z")),
        (at_tenko, Value::Null),
        (none, Value::Null),
    ] {
        let g = send(&app, "GET", &format!("/api/tenko/sessions/{id}"), t, None)
            .await
            .json();
        assert_eq!(
            (
                g["id"].clone(),
                g.as_object().unwrap().contains_key("bp_measured_at"),
                g["bp_measured_at"].clone()
            ),
            (json!(id.to_string()), true, want)
        );
    }
    // 他社の要求には出ない (一覧は空、1 件取得は 404)
    let o = send(&app, "GET", "/api/tenko/sessions", other, None)
        .await
        .json();
    assert_eq!(o["total"], json!(0));
    assert_eq!(
        send(
            &app,
            "GET",
            &format!("/api/tenko/sessions/{stand}"),
            other,
            None
        )
        .await
        .status,
        404
    );
}

/// 記録が書けなければ点呼を閉じない (段の更新ごと戻して 500 `record_failed`)。機器故障 `measurement_recording_failed` を残す。
/// アルコール検知は測定の保存と中止を残し、機器故障だけ足す
#[tokio::test]
async fn record_failure_does_not_close() {
    reject_triggers().await;
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "記録 失敗").await;
    let reject = ("location", "'TEST-REJECT-RECORD'");
    let failures = |id: Uuid| async move {
        admin()
            .await
            .query(
                "SELECT failure_type, description FROM alc_api.equipment_failures WHERE session_id = $1",
                &[&id],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect::<Vec<_>>()
    };
    let want_failure = vec![(
        "measurement_recording_failed".to_owned(),
        "点呼の記録を保存できませんでした".to_owned(),
    )];
    let record_failed = json!({ "error": "record_failed", "message": "点呼の記録を保存できませんでした。もう一度お試しください" });

    // 取り消し
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[reject],
    )
    .await;
    let c = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/cancel"),
        t,
        Some(json!({})),
    )
    .await;
    assert_eq!((c.status, c.json()), (500, record_failed.clone()));
    assert_eq!(session_status(id).await, "medical_pending");
    assert!(records(id).await.is_empty());
    assert_eq!(failures(id).await, want_failure);

    // 指示の確認 (完了)
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "instruction_pending",
        &[reject, ("vehicle_number", "'品川 100 あ 12-34'")],
    )
    .await;
    let d = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/instruction-confirm"),
        t,
        None,
    )
    .await;
    assert_eq!((d.status, d.json()), (500, record_failed.clone()));
    assert_eq!(session_status(id).await, "instruction_pending");
    assert_eq!(failures(id).await, want_failure);

    // 手動の中断 (中断した点呼はもう続かないので記録を書いて閉じる)
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "daily_inspection_pending",
        &[reject],
    )
    .await;
    let i = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/interrupt"),
        t,
        Some(json!({ "reason": "体調" })),
    )
    .await;
    assert_eq!((i.status, i.json()), (500, record_failed.clone()));
    assert_eq!(session_status(id).await, "daily_inspection_pending");
    assert_eq!(failures(id).await, want_failure);
    // 閉じなかった口は段のイベントを渡さず、記録した機器故障だけ渡す (取り消し・指示の確認・中断の 3 件。Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 3, "{ev:?}");
    for (kind, p) in &ev {
        assert_eq!(kind, "equipment_failure");
        assert_eq!(p.get("mail"), None);
        assert_eq!(p["data"]["failure_type"], "measurement_recording_failed");
        assert_eq!(p["data"]["description"], "点呼の記録を保存できませんでした");
        assert_eq!(p["data"]["employee_name"], "記録 失敗");
        assert_eq!(p["data"]["device_name"], Value::Null);
        assert!(p["data"]["failure_id"].is_string());
        assert!(p["data"]["detected_at"].is_string());
    }
    assert_eq!(ev[2].1["data"]["session_id"], json!(id));

    // 中断で終了 (業務前 二十 タの記録が書けなければ終えない。確認待ちに残る)
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[reject],
    )
    .await;
    let ci = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/close-interrupted"),
        t,
        &admin_headers(),
        Some(close_body()),
    )
    .await;
    assert_eq!((ci.status, ci.json()), (500, record_failed.clone()));
    let open: bool = admin()
        .await
        .query_one(
            "SELECT interrupt_closed_at IS NULL FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert!(open);
    assert_eq!(failures(id).await, want_failure);

    // 運行報告 (業務後の完了)・安全判定の中断・日常点検 NG も同じ
    let ng = json!({ "brakes": "ng", "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" });
    for (tenko_type, status, step, method, body) in [
        (
            "post_operation",
            "report_pending",
            "report",
            "PUT",
            json!({ "vehicle_road_status": "a", "driver_alternation": "b" }),
        ),
        (
            "pre_operation",
            "self_declaration_pending",
            "self-declaration",
            "PUT",
            json!({ "illness": true, "fatigue": false, "sleep_deprivation": false }),
        ),
        (
            "pre_operation",
            "daily_inspection_pending",
            "daily-inspection",
            "PUT",
            ng.clone(),
        ),
    ] {
        let id = sess(t, emp, tenko_type, "自動点呼", status, &[reject]).await;
        let got = send(
            &app,
            method,
            &format!("/api/tenko/sessions/{id}/{step}"),
            t,
            Some(body),
        )
        .await;
        assert_eq!(
            (got.status, got.json()),
            (500, record_failed.clone()),
            "{step}"
        );
        assert_eq!(session_status(id).await, status, "{step}");
        assert_eq!(failures(id).await, want_failure, "{step}");
    }

    // アルコール検知: 中止は残し、機器故障を足す
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "identity_verified",
        &[reject],
    )
    .await;
    let alc = measure(&app, t, emp, &id.to_string(), "over").await;
    assert_eq!(alc["status"], "cancelled");
    assert!(records(id).await.is_empty());
    assert_eq!(failures(id).await, want_failure);
    // 中断で終了・運行報告・安全判定・日常点検 NG の 4 件の故障と、検知 (検知・取消・故障)
    let kinds: Vec<String> = events(&app).into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        kinds,
        vec![
            "equipment_failure",
            "equipment_failure",
            "equipment_failure",
            "equipment_failure",
            "alcohol_detected",
            "tenko_cancelled",
            "equipment_failure",
        ]
    );

    assert!(app
        .logs()
        .iter()
        .any(|l| l.starts_with("measurements: tenko record failed: body (")));
    assert_logs_clean(&app, &[id.to_string(), t.to_string()]);
}

/// DB の失敗は 500。理由付きの口 (医療・自己再開) は `{"error":"internal_error"}`、ほかは空
#[tokio::test]
async fn db_failures_are_500() {
    let app = build_tenko(broken_client().await, MockService::with(202, false));
    let t = Uuid::new_v4();
    let id = Uuid::new_v4();
    let s = |step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let cases: Vec<(&str, String, Option<Value>, &str)> = vec![
        ("GET", "/api/tenko/sessions".into(), None, "session list"),
        (
            "GET",
            format!("/api/tenko/sessions/{id}"),
            None,
            "session get",
        ),
        (
            "POST",
            "/api/tenko/sessions/start".into(),
            Some(json!({ "employee_id": id, "tenko_method": "遠隔点呼" })),
            "session start",
        ),
        (
            "PUT",
            s("escalate-remote"),
            Some(json!({ "reason": "x" })),
            "session escalate",
        ),
        ("PUT", s("instruction-confirm"), None, "session instruction"),
        (
            "PUT",
            s("report"),
            Some(json!({ "vehicle_road_status": "a", "driver_alternation": "b" })),
            "session report",
        ),
        ("POST", s("cancel"), Some(json!({})), "session cancel"),
        (
            "PUT",
            s("self-declaration"),
            Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
            "session self-declaration",
        ),
        (
            "PUT",
            s("daily-inspection"),
            Some(
                json!({ "brakes": "ok", "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" }),
            ),
            "session daily-inspection",
        ),
        (
            "PUT",
            s("carrying-items"),
            Some(json!({ "checks": [] })),
            "session carrying-items",
        ),
        ("POST", s("interrupt"), Some(json!({})), "session interrupt"),
    ];
    for (method, uri, body, stage) in cases {
        let got = call_with(&app, method, &uri, Some(t), &[], body).await;
        assert_eq!((got.status, got.body.is_empty()), (500, true), "{stage}");
        assert!(
            app.logs()
                .iter()
                .any(|l| l.starts_with(&format!("measurements: {stage} failed: db ("))),
            "{stage}"
        );
    }
    let r = call_with(
        &app,
        "POST",
        &s("resume"),
        Some(t),
        &admin_headers(),
        Some(json!({ "reason": "x" })),
    )
    .await;
    assert_eq!(r.status, 500);
    let j = call_with(
        &app,
        "POST",
        &s("judgment"),
        Some(t),
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": id })),
    )
    .await;
    assert_eq!(j.status, 500);
    for (uri, body) in [
        (s("medical"), json!({ "temperature": 36.5 })),
        (
            s("self-resume"),
            json!({ "reason": "x", "identity": { "employee_id": id, "method": "vein" } }),
        ),
    ] {
        let got = call_with(
            &app,
            if uri.ends_with("medical") {
                "PUT"
            } else {
                "POST"
            },
            &uri,
            Some(t),
            &[],
            Some(body),
        )
        .await;
        assert_eq!(
            (got.status, got.json()),
            (500, json!({ "error": "internal_error" }))
        );
    }
    assert_logs_clean(&app, &[id.to_string(), t.to_string()]);
}

/// 記録の書き込みで落とす trigger (location が `TEST-REJECT-RECORD` の記録だけ) と、段の更新で落とす trigger
/// (location が `TEST-REJECT-ALCOHOL` のセッションだけ)
async fn reject_triggers() {
    static DONE: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    DONE.get_or_init(|| async {
        admin()
            .await
            .batch_execute(
            "CREATE OR REPLACE FUNCTION alc_api.tenko_test_reject_record() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.location = 'TEST-REJECT-RECORD' THEN RAISE EXCEPTION 'test reject'; END IF; RETURN NEW; END $$; \
             DROP TRIGGER IF EXISTS tenko_test_reject_record ON alc_api.tenko_records; \
             CREATE TRIGGER tenko_test_reject_record BEFORE INSERT ON alc_api.tenko_records \
             FOR EACH ROW EXECUTE FUNCTION alc_api.tenko_test_reject_record(); \
             CREATE OR REPLACE FUNCTION alc_api.tenko_test_reject_alcohol() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.location = 'TEST-REJECT-ALCOHOL' AND NEW.measurement_id IS DISTINCT FROM OLD.measurement_id THEN \
             RAISE EXCEPTION 'test reject'; END IF; RETURN NEW; END $$; \
             DROP TRIGGER IF EXISTS tenko_test_reject_alcohol ON alc_api.tenko_sessions; \
             CREATE TRIGGER tenko_test_reject_alcohol BEFORE UPDATE ON alc_api.tenko_sessions \
             FOR EACH ROW EXECUTE FUNCTION alc_api.tenko_test_reject_alcohol();",
            )
            .await
            .unwrap();
    })
    .await;
}

async fn session_status(id: Uuid) -> String {
    admin()
        .await
        .query_one(
            "SELECT status FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0)
}

/// 遠隔点呼で始めた業務前の指示事項 (alc-migrations 300。Refs ippoan/alc-app#1317): 登録した文か既定文を開始で点呼へ写し、
/// 判定で書く記録に残す。予定は消費しない。始まった後に登録を変えても変わらない。業務後・自動点呼・ほかのテナントには写さない
#[tokio::test]
async fn remote_pre_operation_records_registered_instruction() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "指示 太郎").await;
    let judge = manager(t, "manager").await;
    let register = |tenant: Uuid, text: Option<&'static str>| async move {
        admin()
            .await
            .execute(
                "INSERT INTO alc_api.tenko_settings (tenant_id, remote_instruction) VALUES ($1, $2) \
                 ON CONFLICT (tenant_id) DO UPDATE SET remote_instruction = $2",
                &[&tenant, &text],
            )
            .await
            .unwrap();
    };
    let start = |body: Value| send(&app, "POST", "/api/tenko/sessions/start", t, Some(body));
    let remote = |tenko_type: &str| json!({ "employee_id": emp, "tenko_type": tenko_type, "tenko_method": "遠隔点呼" });
    let default = json!(measurements::tenko::flow::REMOTE_INSTRUCTION_DEFAULT);

    // ほかのテナントの登録は見えない。設定の行が無い・文が空なら既定文
    register(tenant().await, Some("よその会社の文")).await;
    assert_eq!(
        start(remote("pre_operation")).await.json()["instruction"],
        default
    );
    register(t, Some("  ")).await;
    assert_eq!(
        start(remote("pre_operation")).await.json()["instruction"],
        default
    );

    // 登録した文を写す。予定が在っても結ばない・消費しない・予定の文は使わない
    let sch = schedule(t, emp, "pre_operation", Some("予定の指示")).await;
    register(t, Some("雪道に注意")).await;
    let s = start(remote("pre_operation")).await;
    assert_eq!(s.status, 201);
    let s = s.json();
    assert_eq!(
        (&s["instruction"], &s["tenko_method"], &s["schedule_id"]),
        (&json!("雪道に注意"), &json!("遠隔点呼"), &Value::Null)
    );
    // 業務後は写さない
    assert_eq!(
        start(remote("post_operation")).await.json()["instruction"],
        Value::Null
    );

    // 始まった後に登録を変えても、確認した文と記録の文は開始のときのまま
    register(t, Some("別の文")).await;
    let id: Uuid = s["id"].as_str().unwrap().parse().unwrap();
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_sessions SET status = 'instruction_pending', vehicle_number = '帯広 100 か 37-28' WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    let confirmed = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/instruction-confirm"),
        t,
        None,
    )
    .await;
    assert_eq!(
        (
            confirmed.json()["status"].clone(),
            confirmed.json()["instruction"].clone()
        ),
        (json!("judgment_pending"), json!("雪道に注意"))
    );
    let judged = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge })),
    )
    .await;
    assert_eq!(judged.status, 200);
    let recorded = |id: Uuid| async move {
        let r = admin()
            .await
            .query_one(
                "SELECT instruction, instruction_confirmed_at IS NOT NULL, tenko_method, record_data->>'instruction' \
                 FROM alc_api.tenko_records WHERE session_id = $1",
                &[&id],
            )
            .await
            .unwrap();
        (
            r.get::<_, Option<String>>(0),
            r.get::<_, bool>(1),
            r.get::<_, String>(2),
            r.get::<_, Option<String>>(3),
        )
    };
    assert_eq!(
        recorded(id).await,
        (
            Some("雪道に注意".into()),
            true,
            "遠隔点呼".into(),
            Some("雪道に注意".into())
        )
    );
    let consumed: bool = admin()
        .await
        .query_one(
            "SELECT consumed FROM alc_api.tenko_schedules WHERE id = $1",
            &[&sch],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!consumed);

    // 自動点呼には写さず、記録は今までどおり予定の文 (遠隔点呼へ切り替わっても同じ)
    bp_history(t, emp, 10).await;
    let auto = start(json!({ "employee_id": emp, "schedule_id": sch, "tenko_method": "自動点呼" }))
        .await
        .json();
    assert_eq!(
        (&auto["tenko_method"], &auto["instruction"]),
        (&json!("自動点呼"), &Value::Null)
    );
    let aid: Uuid = auto["id"].as_str().unwrap().parse().unwrap();
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_sessions SET status = 'judgment_pending', tenko_method = '遠隔点呼' WHERE id = $1",
            &[&aid],
        )
        .await
        .unwrap();
    let judged = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{aid}/judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge })),
    )
    .await;
    assert_eq!(judged.status, 200);
    assert_eq!(
        recorded(aid).await,
        (Some("予定の指示".into()), false, "遠隔点呼".into(), None)
    );
}

/// 乗務員ごとの指示事項 (alc-migrations 300): 共通の文の後ろに登録の順で足し、期間は日本時間の今日で見る。「1 回だけ」は
/// 完了の記録で使い終わる (取り消し・開発用の端末では使い終わらない)。写した後に入れた「1 回だけ」は残る。子の点呼にも引き継ぐ
#[tokio::test]
async fn remote_instruction_adds_employee_entries() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "個別 太郎").await;
    let judge = manager(t, "manager").await;
    let add = |e: Uuid, text: &'static str, mode: &'static str, days: Option<(i32, i32)>| async move {
        let (from, to) = days.unzip();
        admin()
            .await
            .execute(
                "INSERT INTO alc_api.tenko_employee_instructions (tenant_id, employee_id, instruction, mode, starts_on, ends_on) \
                 VALUES ($1, $2, $3, $4, (NOW() AT TIME ZONE 'Asia/Tokyo')::date + $5::int, \
                         (NOW() AT TIME ZONE 'Asia/Tokyo')::date + $6::int)",
                &[&t, &e, &text, &mode, &from, &to],
            )
            .await
            .unwrap();
    };
    let start = |h: &'static [(&'static str, &'static str)]| {
        let app = &app;
        async move {
            let got = send_h(
                app,
                "POST",
                "/api/tenko/sessions/start",
                t,
                h,
                Some(json!({ "employee_id": emp, "tenko_type": "pre_operation", "tenko_method": "遠隔点呼" })),
            )
            .await;
            assert_eq!(got.status, 201);
            let s = got.json();
            let id: Uuid = s["id"].as_str().unwrap().parse().unwrap();
            (id, s["instruction"].as_str().unwrap().to_owned())
        }
    };
    let status = |id: Uuid, status: &'static str| async move {
        admin()
            .await
            .execute(
                "UPDATE alc_api.tenko_sessions SET status = $2 WHERE id = $1",
                &[&id, &status],
            )
            .await
            .unwrap();
    };
    let judge_ok = |id: Uuid, h: Vec<(&'static str, &'static str)>| {
        let app = &app;
        async move {
            status(id, "judgment_pending").await;
            let got = send_h(
                app,
                "POST",
                &format!("/api/tenko/sessions/{id}/judgment"),
                t,
                &h,
                Some(json!({ "judgment": "ok", "judged_by_employee_id": judge })),
            )
            .await;
            assert_eq!(got.status, 200);
        }
    };

    // 個別だけなら既定文は足さない。期間の外 (昨日まで・明日から)・ほかの乗務員の文は出ない
    add(emp, "一回だけ", "once", None).await;
    add(emp, "期間の中", "period", Some((0, 0))).await;
    add(emp, "昨日まで", "period", Some((-3, -1))).await;
    add(emp, "明日から", "period", Some((1, 3))).await;
    add(emp, "消すまで", "until_deleted", None).await;
    add(employee(t, "別の 乗務員").await, "ほかの人", "once", None).await;
    assert_eq!(start(&[]).await.1, "一回だけ\n期間の中\n消すまで");

    // 共通の文が先
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.tenko_settings (tenant_id, remote_instruction) VALUES ($1, '共通')",
            &[&t],
        )
        .await
        .unwrap();
    let all = "共通\n一回だけ\n期間の中\n消すまで";
    let (first, text) = start(&[]).await;
    assert_eq!(text, all);

    // 取り消した点呼・開発用の端末の点呼では使い終わらない
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{first}/cancel"),
        t,
        Some(json!({ "reason": "取り消し" })),
    )
    .await;
    assert_eq!(got.status, 200);
    let dev: &'static [(&str, &str)] = &[("X-Device-Dev", "1")];
    let (dev_id, text) = start(dev).await;
    assert_eq!(text, all);
    let dev_admin = admin_headers()
        .into_iter()
        .chain(dev.iter().copied())
        .collect();
    judge_ok(dev_id, dev_admin).await;

    // 中断した点呼を再開した子にも、同じ文と「1 回だけ」の id を引き継ぐ。子の完了で使い終わる。写した後に足した「1 回だけ」は残る
    let (parent, text) = start(&[]).await;
    assert_eq!(text, all);
    add(emp, "後から", "once", None).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_sessions SET status = 'interrupted', interrupted_at = NOW(), resumed_at = NOW(), \
                 resume_reason = '確認済み', resumed_by_name = '運行 管理者' WHERE id = $1",
            &[&parent],
        )
        .await
        .unwrap();
    let child = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{parent}/self-resume"),
        t,
        Some(json!({ "reason": "続きから再開", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(child.status, 200);
    let child = child.json();
    assert_eq!(child["instruction"], all);
    let child_id: Uuid = child["id"].as_str().unwrap().parse().unwrap();
    assert_ne!(child_id, parent);
    judge_ok(child_id, admin_headers()).await;
    let used: Vec<(String, Option<Uuid>)> = admin()
        .await
        .query(
            "SELECT instruction, used_session_id FROM alc_api.tenko_employee_instructions \
             WHERE tenant_id = $1 AND used_at IS NOT NULL",
            &[&t],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(used, [("一回だけ".to_owned(), Some(child_id))]);
    assert_eq!(start(&[]).await.1, "共通\n期間の中\n消すまで\n後から");
}

/// 遠隔点呼は乗務員の側が終わると判定待ち。判定で閉じて記録を書き (判定が record_data と hash に入る)、記録の後は押し直せない
#[tokio::test]
async fn judgment_closes_pending_and_writes_record() {
    reject_triggers().await;
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "遠隔 太郎").await;
    let judge = manager(t, "manager").await;
    let u = |id: Uuid| format!("/api/tenko/sessions/{id}/judgment");
    let body = |j: &str, m: Option<&str>| json!({ "judgment": j, "judged_by_employee_id": judge, "reason": "通話で確認", "method": m, "alternative_measure": "交代" });

    // 業務前の遠隔点呼: 車両番号が無いと指示の確認を断る (記録事項 (3)。自動点呼と同じ)
    let pre = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "instruction_pending",
        &[],
    )
    .await;
    let no_vehicle = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{pre}/instruction-confirm"),
        t,
        None,
    )
    .await;
    assert_eq!(
        (no_vehicle.status, no_vehicle.json()["error"].clone()),
        (400, json!("vehicle_required"))
    );
    send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{pre}/vehicle"),
        t,
        Some(json!({ "vehicle_number": "品川 100 あ 12-34" })),
    )
    .await;
    // 車両番号が入れば、指示の確認で判定待ち (記録はまだ)
    let c = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{pre}/instruction-confirm"),
        t,
        None,
    )
    .await
    .json();
    assert_eq!(
        (c["status"].clone(), c["completed_at"].clone()),
        (json!("judgment_pending"), Value::Null)
    );
    assert!(c["instruction_confirmed_at"].is_string());
    assert!(records(pre).await.is_empty());
    // 判定待ちになった遠隔点呼の着信を 1 回渡す
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].0, "remote_tenko_pending");
    assert_eq!(
        (
            ev[0].1["data"]["session_id"].clone(),
            ev[0].1["data"]["employee_name"].clone(),
            ev[0].1["data"]["tenko_type"].clone()
        ),
        (json!(pre), json!("遠隔 太郎"), json!("pre_operation"))
    );

    // 判定待ちは乗務員の側から中断・自己再開できない (取り消しは遠隔点呼なら下の
    // remote_judgment_pending_can_be_cancelled_by_driver)
    for (method, step, b) in [("POST", "interrupt", json!({}))] {
        let got = send(
            &app,
            method,
            &format!("/api/tenko/sessions/{pre}/{step}"),
            t,
            Some(b),
        )
        .await;
        assert_eq!(got.status, 400, "{step}");
    }
    let r = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{pre}/self-resume"),
        t,
        Some(json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("session_not_resumable"))
    );

    // NG でも閉じる (中止にはしない)。記録の record_data に判定が入り、hash はその SHA-256
    let j = send_h(
        &app,
        "POST",
        &u(pre),
        t,
        &admin_headers(),
        Some(body("ng", None)),
    )
    .await;
    assert_eq!(j.status, 200);
    let j = j.json();
    assert_eq!(
        (j["status"].clone(), j["manager_judgment"].clone()),
        (json!("completed"), json!("ng"))
    );
    assert!(j["completed_at"].is_string());
    let recs = records(pre).await;
    assert_eq!(recs.len(), 1);
    let (status, method, data, hash) = &recs[0];
    assert_eq!(
        (status.as_str(), method.as_str()),
        ("completed", "遠隔点呼")
    );
    assert_eq!(data["manager_judgment"], "ng");
    assert_eq!(data["manager_judgment_by"], json!(judge));
    assert_eq!(
        hash,
        &format!("{:x}", Sha256::digest(data.to_string().as_bytes()))
    );
    // 判定の結果を知らせる (NG も。判定した人の名前・理由・代替措置つき)。判定待ちを閉じたので完了も (Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0].0, "tenko_judged");
    assert_eq!(ev[1].0, "tenko_completed");
    assert_eq!(ev[1].1["data"]["tenko_method"], "遠隔点呼");
    assert_eq!(ev[1].1["data"]["session_id"], json!(pre));
    assert_eq!(
        ev[0].1,
        json!({
            "event": "tenko_judged",
            "timestamp": "2026-10-22T22:00:00Z",
            "tenant_id": t,
            "data": {
                "session_id": pre,
                "employee_id": emp,
                "employee_name": "遠隔 太郎",
                "tenko_type": "pre_operation",
                "tenko_method": "遠隔点呼",
                "judgment": "ng",
                "judged_by_name": "判定 管理者",
                "judgment_method": null,
                "reason": "通話で確認",
                "alternative_measure": "交代",
            }
        })
    );
    // 記録の後は押し直せない
    let again = send_h(
        &app,
        "POST",
        &u(pre),
        t,
        &admin_headers(),
        Some(body("ok", None)),
    )
    .await;
    assert_eq!(
        (again.status, again.json()),
        (409, json!({ "error": "already_recorded" }))
    );
    assert_eq!(records(pre).await.len(), 1);
    assert!(events(&app).is_empty());

    // IT点呼の判定待ちは運行管理者の鍵で、確認の方法を付けて閉じる
    let key = [("X-Device-Role", "device-tenko-manager")];
    let it = sess(t, emp, "pre_operation", "IT点呼", "judgment_pending", &[]).await;
    assert_eq!(
        send_h(&app, "POST", &u(it), t, &key, Some(body("ok", None)))
            .await
            .status,
        400
    );
    let k = send_h(&app, "POST", &u(it), t, &key, Some(body("ok", Some("it"))))
        .await
        .json();
    assert_eq!(
        (k["status"].clone(), k["manager_judgment_method"].clone()),
        (json!("completed"), json!("it"))
    );
    assert_eq!(records(it).await[0].1, "IT点呼");
    // 400 は知らせず、閉じた判定だけ 1 回 (OK・確認の方法つき) と完了
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[1].0, "tenko_completed");
    assert_eq!(ev[1].1["data"]["tenko_method"], "IT点呼");
    let d = &ev[0].1["data"];
    assert_eq!(
        (
            ev[0].0.as_str(),
            d["tenko_method"].clone(),
            d["judgment"].clone(),
            d["judgment_method"].clone(),
            d["judged_by_name"].clone()
        ),
        (
            "tenko_judged",
            json!("IT点呼"),
            json!("ok"),
            json!("it"),
            json!("判定 管理者")
        )
    );
    // 1 件: 閉じたセッションは判定付きで読める。無い id なら 404
    let one = send(&app, "GET", &format!("/api/tenko/sessions/{it}"), t, None).await;
    assert_eq!(
        (one.status, one.json()["manager_judgment"].clone()),
        (200, json!("ok"))
    );
    let gone = format!("/api/tenko/sessions/{}", Uuid::new_v4());
    assert_eq!(send(&app, "GET", &gone, t, None).await.status, 404);

    // 自動点呼は判定を待たない: 業務後の運行報告 (予定の指示なし) で完了して記録を書く
    let auto = sess(t, emp, "post_operation", "自動点呼", "report_pending", &[]).await;
    let ar = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{auto}/report"),
        t,
        Some(json!({ "vehicle_road_status": "異常なし", "driver_alternation": "なし" })),
    )
    .await
    .json();
    assert_eq!(ar["status"], "completed");
    assert_eq!(records(auto).await.len(), 1);
    let ev = events(&app);
    let kinds: Vec<&str> = ev.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(kinds, vec!["report_submitted", "tenko_completed"]);

    // 記録が書けなければ判定ごと戻す (判定待ちのまま残り、押し直せる)
    let broken = sess(
        t,
        emp,
        "post_operation",
        "遠隔点呼",
        "judgment_pending",
        &[("location", "'TEST-REJECT-RECORD'")],
    )
    .await;
    let f = send_h(
        &app,
        "POST",
        &u(broken),
        t,
        &admin_headers(),
        Some(body("ok", None)),
    )
    .await;
    assert_eq!(f.status, 500);
    assert_eq!(session_status(broken).await, "judgment_pending");
    assert!(app
        .logs()
        .iter()
        .any(|l| l.starts_with("measurements: session judgment failed: db (")));
    assert!(events(&app).is_empty());
    assert_logs_clean(&app, &[t.to_string(), judge.to_string()]);
}

/// 測定の完了の保存 (`tenko_session_id`) でアルコールの段を進める: 値は測定の行から取り、再送は進め直さない
#[tokio::test]
async fn alcohol_step_rides_on_the_measurement_save() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "測定 一郎").await;
    let other = employee(t, "測定 二郎").await;
    let sid = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "identity_verified",
        &[],
    )
    .await;
    let m = support::start_measurement(&app, t, emp).await;
    let mut done = support::completed_body("normal", "2026-10-22T21:59:00Z", false, None, None);
    done["face_photo_url"] = json!("r2://alc-media/x.jpg");
    done["tenko_session_id"] = json!(sid);

    // 通常点呼の新しいセッションと一緒には付けられない
    let mut both = done.clone();
    both["record_as_tenko"] = json!(true);
    assert_eq!(
        support::put_measurement(&app, t, &m, &both).await.status,
        400
    );

    // 完了していない保存では進めない (今のセッションを返す)
    let mid = support::put_measurement_ok(
        &app,
        t,
        &m,
        &json!({ "temperature": 36.4, "tenko_session_id": sid }),
    )
    .await;
    assert_eq!(
        (
            mid["tenko_session"]["status"].clone(),
            mid["tenko_session_id"].clone()
        ),
        (json!("identity_verified"), json!(sid))
    );

    let r = support::put_measurement_ok(&app, t, &m, &done).await;
    assert_eq!(r["status"], "completed");
    let s = &r["tenko_session"];
    assert_eq!(
        (
            s["status"].clone(),
            s["measurement_id"].clone(),
            s["alcohol_result"].clone(),
            s["alcohol_value"].clone(),
            s["alcohol_face_photo_url"].clone(),
            s["alcohol_tested_at"].clone(),
        ),
        (
            json!("instruction_pending"),
            json!(m),
            json!("normal"),
            json!(0.0),
            json!("r2://alc-media/x.jpg"),
            json!("2026-10-22T21:59:00Z"),
        )
    );
    // 再送は進め直さない (同じセッションをそのまま返す)
    let again = support::put_measurement_ok(&app, t, &m, &done).await;
    assert_eq!(again["tenko_session"]["status"], "instruction_pending");
    assert_eq!(again["tenko_session"]["updated_at"], s["updated_at"]);
    assert!(events(&app).is_empty());

    // 合わないセッションは保存ごと 409 (測定は書かない)
    let m2 = support::start_measurement(&app, t, other).await;
    let fresh = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "identity_verified",
        &[],
    )
    .await;
    let medical = sess(
        t,
        other,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[],
    )
    .await;
    for bad in [fresh, medical, Uuid::new_v4()] {
        let mut b = done.clone();
        b["tenko_session_id"] = json!(bad);
        assert_eq!(support::put_measurement(&app, t, &m2, &b).await.status, 409);
    }
    assert_eq!(support::measurement_status(&m2).await, "started");
    // 測定が無ければ 404 (セッションは見ない)
    assert_eq!(
        support::put_measurement(&app, t, &Uuid::new_v4().to_string(), &done)
            .await
            .status,
        404
    );

    // 結果が点呼にならない (error) なら本人確認済みのまま (測り直せる)
    let m3 = support::start_measurement(&app, t, emp).await;
    let mut err = done.clone();
    err["result_type"] = json!("error");
    err["tenko_session_id"] = json!(fresh);
    let e = support::put_measurement_ok(&app, t, &m3, &err).await;
    assert_eq!(e["tenko_session"]["status"], "identity_verified");
    assert_eq!(session_status(fresh).await, "identity_verified");

    // 種別が業務前・業務後でなければ進めない
    let normal = sess(t, emp, "normal", "自動点呼", "identity_verified", &[]).await;
    let m4 = support::start_measurement(&app, t, emp).await;
    let mut n = done.clone();
    n["tenko_session_id"] = json!(normal);
    let nr = support::put_measurement_ok(&app, t, &m4, &n).await;
    assert_eq!(nr["tenko_session"]["status"], "identity_verified");
}

/// 業務後で検知: 中止で閉じて記録を書き、アルコール検知の webhook を測定の値で渡す。dev の要求は渡さない
#[tokio::test]
async fn alcohol_detected_from_the_measurement() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "検知 三郎").await;
    let sid = sess(
        t,
        emp,
        "post_operation",
        "遠隔点呼",
        "identity_verified",
        &[],
    )
    .await;
    let m = support::start_measurement(&app, t, emp).await;
    let mut body = support::completed_body("over", "2026-10-22T21:58:00Z", false, None, None);
    body["alcohol_value"] = json!(0.25);
    body["tenko_session_id"] = json!(sid);
    // キオスクのアルコールの保存は体温を送らない (alc-app の completedMeasurementFields)
    body.as_object_mut().unwrap().remove("temperature");
    let r = support::put_measurement_ok(&app, t, &m, &body).await;
    let s = &r["tenko_session"];
    assert_eq!(
        (s["status"].clone(), s["cancel_reason"].clone()),
        (json!("cancelled"), json!("アルコール検知"))
    );
    assert_eq!(s["completed_at"], "2026-10-22T22:00:00Z");
    let recs = records(sid).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].0, "cancelled");
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0].0, "alcohol_detected");
    assert_eq!(
        (
            ev[0].1["tenant_id"].clone(),
            ev[0].1["data"]["alcohol_value"].clone(),
            ev[0].1["data"]["alcohol_result"].clone(),
            ev[0].1["data"]["employee_name"].clone(),
        ),
        (json!(t), json!(0.25), json!("over"), json!("検知 三郎"))
    );
    // 中止の取消も渡すが、同じ出来事のメールは alcohol_detected が出すので mail: false (Refs alc-app#1088)
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[1].0, "tenko_cancelled");
    assert_eq!(
        ev[1].1,
        json!({
            "event": "tenko_cancelled",
            "timestamp": "2026-10-22T22:00:00Z",
            "tenant_id": t,
            "data": {
                "session_id": sid,
                "employee_id": emp,
                "employee_name": "検知 三郎",
                "tenko_type": "post_operation",
                "responsible_manager_name": s["responsible_manager_name"],
                "cancel_reason": "アルコール検知",
            },
            "mail": false,
        })
    );
    let mock = app.tenko.as_ref().unwrap();
    assert!(mock.requests().is_empty());

    // dev端末の要求は dev のセッションを進め、webhook は渡さない
    let dev_sid = sess(
        t,
        emp,
        "post_operation",
        "遠隔点呼",
        "identity_verified",
        &[("is_dev", "true")],
    )
    .await;
    let start = call_with(
        &app,
        "POST",
        "/api/measurements/start",
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(json!({ "employee_id": emp })),
    )
    .await
    .json();
    let dm = start["id"].as_str().unwrap().to_owned();
    let mut dbody = body.clone();
    dbody["tenko_session_id"] = json!(dev_sid);
    let d = call_with(
        &app,
        "PUT",
        &format!("/api/measurements/{dm}"),
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(dbody),
    )
    .await;
    assert_eq!(d.json()["tenko_session"]["status"], "cancelled");
    assert!(events(&app).is_empty());
    // dev の測定から本番のセッションは見えない
    let prod = sess(
        t,
        emp,
        "post_operation",
        "遠隔点呼",
        "identity_verified",
        &[],
    )
    .await;
    let start = call_with(
        &app,
        "POST",
        "/api/measurements/start",
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(json!({ "employee_id": emp })),
    )
    .await
    .json();
    let mut pbody = body.clone();
    pbody["tenko_session_id"] = json!(prod);
    let p = call_with(
        &app,
        "PUT",
        &format!("/api/measurements/{}", start["id"].as_str().unwrap()),
        Some(t),
        &[("X-Device-Dev", "1")],
        Some(pbody),
    )
    .await;
    assert_eq!(p.status, 409);
}

/// 機器が `normal` と返しても値が 0 より上なら検知: 自動点呼・遠隔点呼、業務前・業務後とも中止で閉じ、記録と webhook を作る
/// (2026-12-14: FC-1200 が 0.19 mg/L を normal と返し、点呼が完了で閉じた)。測定の判定は保存で `over` に書き換わり、
/// セッションの `alcohol_result`・webhook もそれを写す。値が 0 なら今までどおり `normal` で進む
#[tokio::test]
async fn normal_result_with_alcohol_value_is_detected() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "微量 四郎").await;
    // (種別, 点呼方法, 値, 期待する状態, 中止理由)
    let cases = [
        (
            "pre_operation",
            "自動点呼",
            0.19,
            "cancelled",
            json!("アルコール検知"),
        ),
        (
            "post_operation",
            "自動点呼",
            0.19,
            "cancelled",
            json!("アルコール検知"),
        ),
        (
            "pre_operation",
            "遠隔点呼",
            0.19,
            "cancelled",
            json!("アルコール検知"),
        ),
        (
            "post_operation",
            "遠隔点呼",
            0.01,
            "cancelled",
            json!("アルコール検知"),
        ),
        (
            "pre_operation",
            "自動点呼",
            0.0,
            "instruction_pending",
            Value::Null,
        ),
        (
            "post_operation",
            "遠隔点呼",
            0.0,
            "report_pending",
            Value::Null,
        ),
    ];
    let mut got = vec![];
    let mut want = vec![];
    for (tenko_type, method, value, status, reason) in cases {
        let sid = sess(t, emp, tenko_type, method, "identity_verified", &[]).await;
        let m = support::start_measurement(&app, t, emp).await;
        let mut body = support::completed_body("normal", "2026-12-14T00:00:00Z", false, None, None);
        body["alcohol_value"] = json!(value);
        body["tenko_session_id"] = json!(sid);
        let r = support::put_measurement_ok(&app, t, &m, &body).await;
        let s = &r["tenko_session"];
        let detected = status == "cancelled";
        let ev: Vec<_> = events(&app)
            .into_iter()
            .map(|(kind, p)| {
                (
                    kind,
                    p["data"]["alcohol_result"].clone(),
                    p["data"]["alcohol_value"].clone(),
                )
            })
            .collect();
        got.push((
            s["status"].clone(),
            s["cancel_reason"].clone(),
            s["alcohol_result"].clone(),
            records(sid).await.len(),
            ev,
        ));
        want.push((
            json!(status),
            reason,
            json!(if detected { "over" } else { "normal" }),
            usize::from(detected),
            if detected {
                // 中止の取消も渡す (mail: false。同じ出来事のメールは alcohol_detected。Refs alc-app#1088)
                vec![
                    ("alcohol_detected".to_owned(), json!("over"), json!(value)),
                    ("tenko_cancelled".to_owned(), Value::Null, Value::Null),
                ]
            } else {
                vec![]
            },
        ));
    }
    assert_eq!(got, want);
}

/// 段を進めるのに失敗しても測定の保存は残す。webhook の渡し先が無い・断る・届かないときはログ 1 行
#[tokio::test]
async fn alcohol_failures_keep_the_measurement() {
    reject_triggers().await;
    let t = tenant().await;
    let emp = employee(t, "失敗 四郎").await;
    let body = |sid: Uuid| {
        let mut b = support::completed_body("fail", "2026-10-22T21:57:00Z", false, None, None);
        b["tenko_session_id"] = json!(sid);
        b
    };

    // 段の更新が落ちる → 区切りだけ戻す (測定は完了、セッションは本人確認済みのまま)
    let app = app().await;
    let sid = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "identity_verified",
        &[("location", "'TEST-REJECT-ALCOHOL'")],
    )
    .await;
    let m = support::start_measurement(&app, t, emp).await;
    let r = support::put_measurement_ok(&app, t, &m, &body(sid)).await;
    assert_eq!(r["status"], "completed");
    assert_eq!(r["tenko_session"]["status"], "identity_verified");
    assert_eq!(session_status(sid).await, "identity_verified");
    assert!(app
        .logs()
        .iter()
        .any(|l| l.starts_with("measurements: tenko alcohol failed: body (")));
    assert!(events(&app).is_empty());

    // 渡し先が断る・届かない・binding が無い
    for (mock, line) in [
        (
            Some(MockService::with(500, false)),
            "measurements: tenko webhook alcohol_detected refused: status 500",
        ),
        (
            Some(MockService::with(202, true)),
            "measurements: tenko webhook alcohol_detected unreachable: fetch",
        ),
        (None, "measurements: tenko webhook skipped: no binding"),
    ] {
        let app = match mock {
            Some(mock) => build_tenko(support::rt_client().await, mock),
            None => support::build(support::rt_client().await),
        };
        let sid = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "identity_verified",
            &[],
        )
        .await;
        let m = support::start_measurement(&app, t, emp).await;
        let r = support::put_measurement_ok(&app, t, &m, &body(sid)).await;
        assert_eq!(r["tenko_session"]["status"], "cancelled");
        assert!(app.logs().contains(&line.to_owned()), "{line}");
        assert_logs_clean(&app, &[t.to_string(), sid.to_string()]);
    }
}

/// 遠隔点呼の判定待ち (運行管理者を通話で呼んでいる間) は、運行管理者が出ないとき乗務員が取り消せる。
/// 取り消すと記録を書く (2026-11-01 ユーザー決定)。IT点呼 の判定待ちは乗務員の鍵では取り消せない (運行管理者は下の
/// it_judgment_pending_can_be_cancelled_by_manager)
#[tokio::test]
async fn remote_judgment_pending_can_be_cancelled_by_driver() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "遠隔 二郎").await;
    let pre = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{pre}/cancel"),
        t,
        Some(json!({ "reason": "運行管理者が通話に出なかったため乗務員が中止" })),
    )
    .await;
    assert_eq!(got.status, 200);
    let s = got.json();
    assert_eq!(
        (s["status"].clone(), s["cancel_reason"].clone()),
        (
            json!("cancelled"),
            json!("運行管理者が通話に出なかったため乗務員が中止")
        )
    );
    let recs = records(pre).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].0, "cancelled");

    let it = sess(t, emp, "normal", "IT点呼", "judgment_pending", &[]).await;
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{it}/cancel"),
        t,
        Some(json!({ "reason": "x" })),
    )
    .await;
    assert_eq!(got.status, 400);
    assert_eq!(session_status(it).await, "judgment_pending");
    assert!(records(it).await.is_empty());
}

/// IT点呼 の判定待ちは運行管理者 (席の鍵か管理者ログイン) なら取り消せる: 記録 1 件・取消のイベント 1 回 (メールあり)。
/// 理由は空文字・NULL でも取消。取り消した点呼は判定待ちの一覧から消え、後から判定できない (400)。別テナントは 404。
/// 取り消した遠隔点呼も一覧から消える。中止 (アルコール検知・日常点検異常) は一覧に残り、後から判定できる
/// 予定から切り替わった対面点呼 (通常点呼) の判定待ちも同じ。(Refs ippoan/alc-app#1340)
#[tokio::test]
async fn it_judgment_pending_can_be_cancelled_by_manager() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "取消 四郎").await;
    let judge = manager(t, "manager").await;
    let seat = [("X-Device-Role", "device-tenko-manager")];
    let admin_h = admin_headers();
    let u = |id: Uuid, step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let verdict =
        || Some(json!({ "judgment": "ok", "judged_by_employee_id": judge, "method": "it" }));

    // 載る側: 判定待ちのままの 1 件と、中止 2 件
    let waiting = sess(t, emp, "normal", "IT点呼", "judgment_pending", &[]).await;
    let detected = sess(
        t,
        emp,
        "normal",
        "IT点呼",
        "cancelled",
        &[("cancel_reason", "'アルコール検知'")],
    )
    .await;
    let inspection = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "cancelled",
        &[("cancel_reason", "'日常点検異常'")],
    )
    .await;
    // 載らない側: 取り消した遠隔点呼
    sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "cancelled",
        &[("cancel_reason", "'通話に出なかった'")],
    )
    .await;

    for (h, reason) in [
        (&seat[..], json!("通話に出なかった")),
        (&admin_h[..], json!("通話に出なかった")),
        (&seat[..], json!("")),
        (&admin_h[..], Value::Null),
    ] {
        let it = sess(t, emp, "normal", "IT点呼", "judgment_pending", &[]).await;
        let body = || Some(json!({ "reason": reason }));
        // 別テナントの運行管理者には見えない
        let other = tenant().await;
        let got = send_h(&app, "POST", &u(it, "cancel"), other, h, body()).await;
        assert_eq!(got.status, 404);
        assert_eq!(session_status(it).await, "judgment_pending");

        let got = send_h(&app, "POST", &u(it, "cancel"), t, h, body()).await;
        assert_eq!(got.status, 200);
        let s = got.json();
        assert_eq!(
            (s["status"].clone(), s["cancel_reason"].clone()),
            (json!("cancelled"), reason.clone())
        );
        let recs = records(it).await;
        assert_eq!(recs.len(), 1);
        assert_eq!(
            (recs[0].0.as_str(), recs[0].1.as_str()),
            ("cancelled", "IT点呼")
        );
        assert_eq!(recs[0].2["cancel_reason"], reason);
        let ev = events(&app);
        assert_eq!(ev.len(), 1);
        assert_eq!(ev[0].0, "tenko_cancelled");
        assert_eq!(ev[0].1.get("mail"), None);
        assert_eq!(ev[0].1["data"]["cancel_reason"], reason);

        // 2 度目の取消・後からの判定は受けない (記録も知らせも増えない)
        let again = send_h(&app, "POST", &u(it, "cancel"), t, h, body()).await;
        assert_eq!(again.status, 400);
        let judged = send_h(&app, "POST", &u(it, "judgment"), t, h, verdict()).await;
        assert_eq!(judged.status, 400);
        assert_eq!(records(it).await.len(), 1);
        assert!(events(&app).is_empty());
    }

    let pending = send(
        &app,
        "GET",
        "/api/tenko/sessions?judgment_pending=true",
        t,
        None,
    )
    .await
    .json();
    let mut ids: Vec<&str> = pending["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    let mut want = [waiting, detected, inspection].map(|id| id.to_string());
    want.sort_unstable();
    assert_eq!(ids, want);
    assert_eq!(pending["total"], 3);
    // 絞らない一覧には取消も出る
    let all = send(&app, "GET", "/api/tenko/sessions", t, None).await;
    assert_eq!(all.json()["total"], 8);

    // 予定から切り替わった対面点呼も同じ: 乗務員の鍵は 400、運行管理者は取り消せて、後からの判定は 400・一覧から消える
    for h in [&seat[..], &admin_h[..]] {
        let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
        let in_person = sess(
            t,
            emp,
            "pre_operation",
            "通常点呼",
            "judgment_pending",
            &[("schedule_id", &format!("'{sch}'"))],
        )
        .await;
        let body = || Some(json!({ "reason": "対面に来なかった" }));
        let driver = send(&app, "POST", &u(in_person, "cancel"), t, body()).await;
        assert_eq!(driver.status, 400);
        assert_eq!(session_status(in_person).await, "judgment_pending");
        assert!(records(in_person).await.is_empty());

        let got = send_h(&app, "POST", &u(in_person, "cancel"), t, h, body()).await;
        assert_eq!(
            (got.status, got.json()["status"].clone()),
            (200, json!("cancelled"))
        );
        let recs = records(in_person).await;
        assert_eq!(recs.len(), 1);
        assert_eq!(
            (recs[0].0.as_str(), recs[0].1.as_str()),
            ("cancelled", "通常点呼")
        );
        let ev = events(&app);
        assert_eq!(ev.len(), 1);
        assert_eq!(ev[0].0, "tenko_cancelled");
        assert_eq!(ev[0].1.get("mail"), None);

        let in_person_verdict = Some(
            json!({ "judgment": "ok", "judged_by_employee_id": judge, "method": "in_person" }),
        );
        let judged = send_h(
            &app,
            "POST",
            &u(in_person, "judgment"),
            t,
            h,
            in_person_verdict,
        )
        .await;
        assert_eq!(judged.status, 400);
        assert_eq!(records(in_person).await.len(), 1);
        assert!(events(&app).is_empty());
    }
    let after = send(
        &app,
        "GET",
        "/api/tenko/sessions?judgment_pending=true",
        t,
        None,
    )
    .await;
    assert_eq!(after.json()["total"], 3);

    // 中止への後からの判定は今までどおり
    let got = send_h(&app, "POST", &u(detected, "judgment"), t, &seat, verdict()).await;
    assert_eq!(
        (got.status, got.json()["manager_judgment"].clone()),
        (200, json!("ok"))
    );
}

/// 運行管理者の点呼の一覧から送る取り消し・中断・再開 (運行管理者の鍵)。本番の席の鍵も開発用の席の鍵も、どの点呼方法
/// (遠隔・自動・IT点呼) でも通る (2026-12-14 ユーザー決定。範囲を絞るのは判定だけ)。再開を送った人の列は席の鍵では NULL のまま
#[tokio::test]
async fn manager_key_cancel_interrupt_resume_scope() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "席 三郎").await;
    let key = [("X-Device-Role", "device-tenko-manager")];
    let dev_key = [
        ("X-Device-Role", "device-tenko-manager"),
        ("X-Device-Dev", "1"),
    ];
    let u = |id: Uuid, step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let reason = || Some(json!({ "reason": "席から", "resumed_by_name": "席 管理者" }));

    // 本番の席の鍵: 遠隔点呼・自動点呼も中断 → 再開まで通る。再開済みの中断の取り消しは 409 (中断は取り消さない)、
    // 中断していない点呼の取り消しは通る
    for method in ["遠隔点呼", "自動点呼"] {
        let s = sess(t, emp, "pre_operation", method, "medical_pending", &[]).await;
        let i = send_h(&app, "POST", &u(s, "interrupt"), t, &key, reason()).await;
        assert_eq!(
            (i.status, i.json()["status"].clone()),
            (200, json!("interrupted")),
            "{method}"
        );
        let r = send_h(&app, "POST", &u(s, "resume"), t, &key, reason()).await;
        // 親は中断のまま (続きはキオスクの子の点呼)。再開後の段は子が始める段
        assert_eq!(
            (r.status, r.json()["status"].clone()),
            (200, json!("interrupted")),
            "{method}"
        );
        assert_eq!(resume_events(s).await[0].5, "medical_pending", "{method}");
        let c = send_h(&app, "POST", &u(s, "cancel"), t, &key, reason()).await;
        assert_eq!(
            (c.status, c.json()["error"].clone()),
            (409, json!("session_interrupted")),
            "{method}"
        );
        assert_eq!(session_status(s).await, "interrupted", "{method}");
        let live = sess(t, emp, "pre_operation", method, "medical_pending", &[]).await;
        let c = send_h(&app, "POST", &u(live, "cancel"), t, &key, reason()).await;
        assert_eq!(
            (c.status, c.json()["status"].clone()),
            (200, json!("cancelled")),
            "{method}"
        );
        assert_eq!(session_status(live).await, "cancelled", "{method}");
    }

    // 本番の席の鍵: IT点呼 は中断 → 再開まで通る (子の点呼は始められないので、再開は記録だけで中断のまま)。
    // 再開済みの中断は取り消さない (409)
    let it = sess(t, emp, "normal", "IT点呼", "self_declaration_pending", &[]).await;
    let i = send_h(&app, "POST", &u(it, "interrupt"), t, &key, reason())
        .await
        .json();
    assert_eq!(i["status"], "interrupted");
    let r = send_h(&app, "POST", &u(it, "resume"), t, &key, reason())
        .await
        .json();
    assert_eq!(
        (
            r["status"].clone(),
            r["resumed_by_user_id"].clone(),
            r["resumed_by_name"].clone()
        ),
        (json!("interrupted"), Value::Null, json!("席 管理者"))
    );
    assert_eq!(resume_events(it).await[0].5, "interrupted");
    let c = send_h(&app, "POST", &u(it, "cancel"), t, &key, reason()).await;
    assert_eq!(c.status, 409);
    assert_eq!(session_status(it).await, "interrupted");

    // 開発用の席の鍵: どの点呼にも触れる (前の版で残った dev 軸の遠隔点呼を一覧から取り消す)
    let dev = [("is_dev", "true")];
    let remote = sess(t, emp, "pre_operation", "遠隔点呼", "medical_pending", &dev).await;
    let c = send_h(&app, "POST", &u(remote, "cancel"), t, &dev_key, reason())
        .await
        .json();
    assert_eq!(c["status"], "cancelled");
    let auto = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &dev).await;
    let i = send_h(&app, "POST", &u(auto, "interrupt"), t, &dev_key, reason())
        .await
        .json();
    assert_eq!(i["status"], "interrupted");
    let r = send_h(&app, "POST", &u(auto, "resume"), t, &dev_key, reason())
        .await
        .json();
    assert_eq!(r["status"], "interrupted");
    // 開発用の端末の再開は開発用の軸の記録 (席の鍵なので再開した利用者は NULL)
    let mut want = manager_event("席から", None, "席 管理者", "medical_pending");
    want.6 = true;
    assert_eq!(resume_events(auto).await, vec![want]);
}

/// 中断した点呼の中断した段 `interrupted_stage` (運行管理者の確認待ちの枠に出す。Refs alc-app#676): 一覧と 1 件の両方で、
/// `interrupted` の点呼だけ続きを始める段 (`child_start` の status)。中断でない点呼は null。DB に列は無い (応答で作る)
#[tokio::test]
async fn interrupted_stage_in_list_and_get() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "段 一郎").await;
    // 業務前: 体温・血圧は済み、自己申告の前で中断
    let pre = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[("temperature", "36.5"), ("medical_measured_at", "NOW()")],
    )
    .await;
    // 業務後: アルコールの前で中断
    let post = sess(t, emp, "post_operation", "自動点呼", "interrupted", &[]).await;
    // 中断でない点呼
    let open = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let want = [
        (pre, json!("self_declaration_pending")),
        (post, json!("identity_verified")),
        (open, Value::Null),
    ];

    let list = send_h(
        &app,
        "GET",
        &format!("/api/tenko/sessions?employee_id={emp}"),
        t,
        &admin_headers(),
        None,
    )
    .await
    .json();
    let rows = list["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for (id, stage) in &want {
        let row = rows
            .iter()
            .find(|r| r["id"] == json!(id))
            .expect("一覧に在る");
        assert_eq!(&row["interrupted_stage"], stage, "list {id}");
        let one = send_h(
            &app,
            "GET",
            &format!("/api/tenko/sessions/{id}"),
            t,
            &admin_headers(),
            None,
        )
        .await
        .json();
        assert_eq!(&one["interrupted_stage"], stage, "get {id}");
    }
    // 点呼の記録の元 (TenkoSession) には入らない: 各段の応答の型には欄が無い
    let c = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{pre}/close-interrupted"),
        t,
        &admin_headers(),
        Some(close_body()),
    )
    .await
    .json();
    assert!(c.get("interrupted_stage").is_none());
}

/// 中断で終了 (`POST …/close-interrupted`。alc-migrations 262): 管理者ログインで終えると status は `interrupted` のまま 4 欄と
/// 代替措置が埋まり、点呼の記録が 1 行増えて record_data に理由・代替措置・終えた人 (業務前 二十 タ) が入る。2 回目・再開済み・子の点呼あり・中断でない点呼は 400 `session_not_closable`、終えた後は `resume`・`self-resume` を受けない
#[tokio::test]
async fn close_interrupted_by_admin_and_guards() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "終了 一郎").await;
    let u = |id: Uuid, step: &str| format!("/api/tenko/sessions/{id}/{step}");
    let not_closable = |g: Got| {
        assert_eq!(
            (g.status, g.json()["error"].clone()),
            (400, json!("session_not_closable"))
        );
    };

    // ① 管理者ログイン: 氏名は省略時にログインの表示 (名前が無ければメール)、理由は前後の空白を落とす
    let id = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    let got = send_h(
        &app,
        "POST",
        &u(id, "close-interrupted"),
        t,
        &admin_headers(),
        Some(json!({ "reason": " 本日は乗務しない ", "alternative_measure": " 代わりの乗務員を手配した " })),
    )
    .await;
    assert_eq!(got.status, 200);
    let j = got.json();
    let tata = |j: &Value| {
        (
            j["status"].clone(),
            j["interrupt_closed_by_user_id"].clone(),
            j["interrupt_closed_by_name"].clone(),
            j["interrupt_close_reason"].clone(),
            j["alternative_measure"].clone(),
        )
    };
    let want = (
        json!("interrupted"),
        json!(ADMIN_USER),
        json!("admin@example.invalid"),
        json!("本日は乗務しない"),
        json!("代わりの乗務員を手配した"),
    );
    assert_eq!(tata(&j), want);
    assert!(j["interrupt_closed_at"].is_string());
    assert_eq!(session_status(id).await, "interrupted");
    // 点呼の記録が 1 行増え (直に作った中断なので中断時の行は無い)、record_data に同じ値が入る
    let recs = records(id).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].0, "interrupted");
    assert_eq!(tata(&recs[0].2), want);
    assert!(recs[0].2["interrupt_closed_at"].is_string());

    // ② 2 回目は 400
    not_closable(
        send_h(
            &app,
            "POST",
            &u(id, "close-interrupted"),
            t,
            &admin_headers(),
            Some(close_body()),
        )
        .await,
    );
    // ④ 終えた後は運行管理者の再開も、キオスクの自己再開も受けない
    let r = send_h(
        &app,
        "POST",
        &u(id, "resume"),
        t,
        &admin_headers(),
        Some(json!({ "reason": "確認" })),
    )
    .await;
    assert_eq!(r.status, 400);
    let r = send(
        &app,
        "POST",
        &u(id, "self-resume"),
        t,
        Some(json!({ "reason": "キオスクから", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("session_not_resumable"))
    );
    let row = admin()
        .await
        .query_one(
            "SELECT resumed_at IS NULL, (SELECT COUNT(*) FROM alc_api.tenko_sessions c WHERE c.parent_session_id = $1) \
             FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!((row.get::<_, bool>(0), row.get::<_, i64>(1)), (true, 0));

    // ③ 運行管理者が再開済みの点呼は 400
    let resumed = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[("resumed_at", "NOW()"), ("resumed_by_name", "'運行 太郎'")],
    )
    .await;
    not_closable(
        send_h(
            &app,
            "POST",
            &u(resumed, "close-interrupted"),
            t,
            &admin_headers(),
            Some(close_body()),
        )
        .await,
    );
    // 子の点呼 (再開の続き) が在る点呼は 400
    let parent = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    let link = format!("'{parent}'");
    sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("parent_session_id", link.as_str())],
    )
    .await;
    not_closable(
        send_h(
            &app,
            "POST",
            &u(parent, "close-interrupted"),
            t,
            &admin_headers(),
            Some(close_body()),
        )
        .await,
    );
    // 中断でない点呼は 400、無い点呼は 404
    let open = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    not_closable(
        send_h(
            &app,
            "POST",
            &u(open, "close-interrupted"),
            t,
            &admin_headers(),
            Some(close_body()),
        )
        .await,
    );
    let missing = send_h(
        &app,
        "POST",
        &u(Uuid::new_v4(), "close-interrupted"),
        t,
        &admin_headers(),
        Some(close_body()),
    )
    .await;
    assert_eq!(missing.status, 404);
    // 応答の 4 欄は他の口の TenkoSession にも出る (終えていない点呼は null)
    let g = send_h(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{parent}"),
        t,
        &admin_headers(),
        None,
    )
    .await
    .json();
    assert_eq!(g["interrupt_closed_at"], Value::Null);
}

/// 中断で終了の認可と必須の 3 つ (業務前 二十 タ): キオスクの鍵 (ログインも席の鍵も無い) は 401。理由か代替措置が無い・空白だけは
/// 400 `reason_and_alternative_required`、運行管理者の鍵で氏名が無い・空白だけは 400 `closed_by_name_required` (resume と同じ。
/// 席の鍵でも本人確認した運行管理者の名前が画面から来る)。どれも閉じず記録も増えない。3 つそろえば鍵で終えられ、利用者は NULL
#[tokio::test]
async fn close_interrupted_auth_and_required() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "終了 二郎").await;
    let key = [("X-Device-Role", "device-tenko-manager")];
    let uri = |id: Uuid| format!("/api/tenko/sessions/{id}/close-interrupted");
    let untouched = |id: Uuid| async move {
        let row = admin()
            .await
            .query_one(
                "SELECT interrupt_closed_at IS NULL, interrupt_close_reason IS NULL, alternative_measure IS NULL \
                 FROM alc_api.tenko_sessions WHERE id = $1",
                &[&id],
            )
            .await
            .unwrap();
        assert_eq!(
            (
                row.get::<_, bool>(0),
                row.get::<_, bool>(1),
                row.get::<_, bool>(2)
            ),
            (true, true, true)
        );
        assert!(records(id).await.is_empty());
    };
    let full = json!({ "reason": "体調不良", "alternative_measure": "代わりの乗務員を手配した", "closed_by_name": " 席 管理者 " });

    // ⑤ キオスクの鍵は 401 (終わらない)
    let id = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    let r = send(&app, "POST", &uri(id), t, Some(full.clone())).await;
    assert_eq!(r.status, 401);
    untouched(id).await;

    // ⑥ 欠けた本文は 400 (名前で見分ける)。管理者ログインでも理由・代替措置は省けない
    let id = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    for (headers, body, error) in [
        (
            &key[..],
            json!({ "alternative_measure": "手配", "closed_by_name": "席 管理者" }),
            "reason_and_alternative_required",
        ),
        (
            &key[..],
            json!({ "reason": "体調不良", "alternative_measure": "  ", "closed_by_name": "席 管理者" }),
            "reason_and_alternative_required",
        ),
        (
            &key[..],
            json!({ "reason": "体調不良", "alternative_measure": "手配" }),
            "closed_by_name_required",
        ),
        (
            &key[..],
            json!({ "reason": "体調不良", "alternative_measure": "手配", "closed_by_name": "  " }),
            "closed_by_name_required",
        ),
    ] {
        let r = send_h(&app, "POST", &uri(id), t, headers, Some(body)).await;
        assert_eq!((r.status, r.json()["error"].clone()), (400, json!(error)));
    }
    let r = send_h(
        &app,
        "POST",
        &uri(id),
        t,
        &admin_headers(),
        Some(json!({ "reason": " " })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("reason_and_alternative_required"))
    );
    untouched(id).await;

    // ⑦ 3 つそろえば運行管理者の鍵で終えられる (利用者は NULL、氏名は前後の空白を落とす)
    let r = send_h(&app, "POST", &uri(id), t, &key, Some(full)).await;
    assert_eq!(r.status, 200);
    let j = r.json();
    assert_eq!(
        (
            j["status"].clone(),
            j["interrupt_closed_by_user_id"].clone(),
            j["interrupt_closed_by_name"].clone(),
            j["interrupt_close_reason"].clone(),
            j["alternative_measure"].clone(),
        ),
        (
            json!("interrupted"),
            Value::Null,
            json!("席 管理者"),
            json!("体調不良"),
            json!("代わりの乗務員を手配した")
        )
    );
    assert!(j["interrupt_closed_at"].is_string());
    assert_eq!(records(id).await.len(), 1);
    // webhook は渡さない
    assert!(events(&app).is_empty());
}

/// 中断した時の記録がある点呼を中断で終了すると、同じ点呼に 2 行 (中断時・終了時) 並ぶ (再開と同じ形)。終了時の行に
/// 中断に至った安全判定 (ヨ) と理由・代替措置・終えた人 (タ) がそろう
#[tokio::test]
async fn close_interrupted_appends_second_record() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "終了 三郎").await;
    baseline(t, emp).await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 })),
    )
    .await
    .json();
    assert_eq!(m["status"], "interrupted");
    assert_eq!(records(id).await.len(), 1);
    events(&app);
    let r = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/close-interrupted"),
        t,
        &[("X-Device-Role", "device-tenko-manager")],
        Some(json!({ "reason": "体温が高い", "alternative_measure": "代わりの乗務員を手配した", "closed_by_name": "運行 花子" })),
    )
    .await;
    assert_eq!(r.status, 200);
    let recs = records(id).await;
    assert_eq!(recs.len(), 2);
    // 中断時の行は終了の欄が空のまま、終了時の行にヨとタがそろう
    assert_eq!(recs[0].2["interrupt_closed_at"], Value::Null);
    let last = &recs[1].2;
    assert_eq!(
        (
            last["safety_judgment"]["failed_items"].clone(),
            last["interrupt_close_reason"].clone(),
            last["alternative_measure"].clone(),
            last["interrupt_closed_by_name"].clone(),
        ),
        (
            json!(["temperature"]),
            json!("体温が高い"),
            json!("代わりの乗務員を手配した"),
            json!("運行 花子")
        )
    );
    assert!(last["interrupt_closed_at"].is_string());
    assert!(events(&app).is_empty());
}

/// 業務前 八: 体温・血圧の測定の有効時間 (社員の基準値。体温は無ければ 30 分、血圧は無ければ当日中)。過ぎた値は受けず、
/// 再開・自己再開・アルコールの段の直前へ進める段は、アルコール未測定で体温か血圧 (それぞれの時刻で) が過ぎていれば
/// 体温・血圧の測り直しへ戻す
#[tokio::test]
async fn medical_validity_window() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "有効 一郎").await;
    // 要求の今は 2026-10-22T22:00:00Z。30 分前より古い値は過ぎている
    let old = "'2026-10-22T21:00:00Z'";
    let fresh = "'2026-10-22T21:50:00Z'";
    let medical = |at: &str| json!({ "temperature": 36.5, "systolic": 120, "diastolic": 80, "medical_measured_at": at });

    // PUT …/medical: 既定の 30 分
    let m = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let uri = format!("/api/tenko/sessions/{m}/medical");
    let got = send(&app, "PUT", &uri, t, Some(medical("2026-10-22T21:00:00Z"))).await;
    assert_eq!(got.status, 400);
    assert_eq!(
        got.json(),
        json!({ "error": "measurement_expired", "message": "測定から有効時間 (30 分) を過ぎています。もう一度測定してください" })
    );
    assert_eq!(session_status(m).await, "medical_pending");
    let ok = send(&app, "PUT", &uri, t, Some(medical("2026-10-22T21:40:00Z"))).await;
    assert_eq!(
        (ok.status, ok.json()["status"].clone()),
        (200, json!("self_declaration_pending"))
    );

    // 社員の基準値の有効時間 (90 分) が使われる
    let emp90 = employee(t, "有効 二郎").await;
    baseline(t, emp90).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.employee_health_baselines SET measurement_validity_minutes = 90 WHERE employee_id = $1",
            &[&emp90],
        )
        .await
        .unwrap();
    let m90 = sess(
        t,
        emp90,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[],
    )
    .await;
    let uri90 = format!("/api/tenko/sessions/{m90}/medical");
    let got = send(
        &app,
        "PUT",
        &uri90,
        t,
        Some(medical("2026-10-22T20:00:00Z")),
    )
    .await;
    assert_eq!(got.status, 400);
    assert!(got.json()["message"].as_str().unwrap().contains("(90 分)"));
    assert_eq!(
        send(
            &app,
            "PUT",
            &uri90,
            t,
            Some(medical("2026-10-22T21:00:00Z"))
        )
        .await
        .status,
        200
    );

    // 運行管理者が再開した点呼の続き (子の点呼。Refs alc-app#676): 写した体温が過ぎていれば測り直し、新しければ
    // 中断した段から。アルコール測定済みなら戻さない。記録の再開先は測り直しへ戻した後の子の status
    let selfr = |id: Uuid| format!("/api/tenko/sessions/{id}/self-resume");
    let body =
        Some(json!({ "reason": "電池切れ", "identity": { "employee_id": emp, "method": "vein" } }));
    let resumed = [("resumed_at", "NOW()"), ("resumed_by_name", "'運行 太郎'")];
    let with = |extra: &[(&'static str, &'static str)]| -> Vec<(&'static str, &'static str)> {
        resumed.iter().chain(extra.iter()).copied().collect()
    };
    for (extra, want) in [
        (("medical_measured_at", old), "medical_pending"),
        (("medical_measured_at", fresh), "self_declaration_pending"),
    ] {
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "interrupted",
            &with(&[extra]),
        )
        .await;
        let r = send(&app, "POST", &selfr(id), t, body.clone()).await;
        assert_eq!(r.json()["status"], want);
        assert_eq!(resume_events(id).await[0].5, want);
        // 親は中断のまま
        assert_eq!(session_status(id).await, "interrupted");
    }
    // 血圧は血圧の時刻で見る (alc-migrations 222): 体温が新しくても、写した血圧が前日 (日本時間) なら測り直し。
    // 同じ日なら中断した段から (体温の 30 分を過ぎた 20:00Z でも血圧は当日中で有効)
    for (bp_at, want) in [
        ("'2026-10-22T14:00:00Z'", "medical_pending"),
        ("'2026-10-22T20:00:00Z'", "self_declaration_pending"),
    ] {
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "interrupted",
            &with(&[
                ("medical_measured_at", fresh),
                ("systolic", "120"),
                ("diastolic", "80"),
                ("bp_measured_at", bp_at),
            ]),
        )
        .await;
        let r = send(&app, "POST", &selfr(id), t, body.clone()).await;
        assert_eq!(r.json()["status"], want, "{bp_at}");
    }
    let measured = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &with(&[
            ("medical_measured_at", old),
            ("self_declaration", "'{}'"),
            ("safety_judgment", "'{\"status\": \"pass\"}'"),
            ("daily_inspection", "'{}'"),
            ("result", "'pass'"),
        ]),
    )
    .await;
    let r = send(&app, "POST", &selfr(measured), t, body).await;
    assert_eq!(r.json()["status"], "instruction_pending");

    // 携行品の確認の後 (アルコールの段の直前)
    let carry = |id: Uuid| format!("/api/tenko/sessions/{id}/carrying-items");
    for (extra, want) in [
        (("medical_measured_at", old), "medical_pending"),
        (("medical_measured_at", fresh), "identity_verified"),
    ] {
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "carrying_items_pending",
            &[extra],
        )
        .await;
        let r = send(&app, "PUT", &carry(id), t, Some(json!({ "checks": [] }))).await;
        assert_eq!(r.json()["status"], want);
    }

    // 携行品が無いテナントでは日常点検の後が直前。携行品の確認が残るときはまだ見ない
    let none = tenant().await;
    let e2 = employee(none, "有効 三郎").await;
    let all_ok = json!({ "brakes": "ok", "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" });
    for (extra, want) in [
        (("medical_measured_at", old), "medical_pending"),
        (("medical_measured_at", fresh), "identity_verified"),
    ] {
        let id = sess(
            none,
            e2,
            "pre_operation",
            "自動点呼",
            "daily_inspection_pending",
            &[extra],
        )
        .await;
        let r = send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{id}/daily-inspection"),
            none,
            Some(all_ok.clone()),
        )
        .await;
        assert_eq!(r.json()["status"], want);
    }
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.carrying_items (tenant_id, item_name) VALUES ($1, '免許証')",
            &[&none],
        )
        .await
        .unwrap();
    let id = sess(
        none,
        e2,
        "pre_operation",
        "自動点呼",
        "daily_inspection_pending",
        &[("medical_measured_at", old)],
    )
    .await;
    let r = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/daily-inspection"),
        none,
        Some(all_ok),
    )
    .await;
    assert_eq!(r.json()["status"], "carrying_items_pending");
}

/// 業務前 二十 ヨ・タ と 十三: 再開した運行管理者の氏名、代替措置、管理者が再開済みのセッションの自己再開
#[tokio::test]
async fn resume_name_alternative_measure_and_self_resume_after_manager() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "再開 一郎").await;
    let key = [("X-Device-Role", "device-tenko-manager")];
    let resume = |id: Uuid| format!("/api/tenko/sessions/{id}/resume");

    // 運行管理者の鍵からは氏名が必須 (空白だけも 400)。ログインの利用者は省略時にその利用者の表示 (名前が無ければメール)
    let id = sess(t, emp, "pre_operation", "IT点呼", "interrupted", &[]).await;
    for b in [
        json!({ "reason": "確認" }),
        json!({ "reason": "確認", "resumed_by_name": "  " }),
    ] {
        let r = send_h(&app, "POST", &resume(id), t, &key, Some(b)).await;
        assert_eq!(
            (r.status, r.json()["error"].clone()),
            (400, json!("resumed_by_name_required"))
        );
    }
    assert_eq!(session_status(id).await, "interrupted");
    let r = send_h(
        &app,
        "POST",
        &resume(id),
        t,
        &admin_headers(),
        Some(json!({ "reason": "確認" })),
    )
    .await
    .json();
    assert_eq!(r["resumed_by_name"], "admin@example.invalid");
    let id2 = sess(t, emp, "pre_operation", "IT点呼", "interrupted", &[]).await;
    let r = send_h(
        &app,
        "POST",
        &resume(id2),
        t,
        &admin_headers(),
        Some(json!({ "reason": "確認", "resumed_by_name": " 運行 太郎 " })),
    )
    .await
    .json();
    assert_eq!(r["resumed_by_name"], "運行 太郎");

    // キオスクの自己再開 (子の点呼): 親の再開の時刻・理由・管理者を写し、親は変えない
    let before = admin()
        .await
        .query_one(
            "SELECT resumed_at::text, resume_reason, resumed_by_user_id, updated_at::text FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id2],
        )
        .await
        .unwrap();
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id2}/self-resume"),
        t,
        Some(json!({ "reason": "キオスクから", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(got.status, 200);
    let j = got.json();
    let child: Uuid = j["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(
        (
            j["resume_reason"].clone(),
            j["resumed_by_user_id"].clone(),
            j["resumed_by_name"].clone(),
            j["status"].clone(),
            j["parent_session_id"].clone(),
        ),
        (
            json!("確認"),
            json!(before.get::<_, Option<Uuid>>(2).map(|u| u.to_string())),
            json!("運行 太郎"),
            json!("medical_pending"),
            json!(id2),
        )
    );
    let after = admin()
        .await
        .query_one(
            "SELECT resumed_at::text, updated_at::text, status FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id2],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            after.get::<_, String>(0),
            after.get::<_, String>(1),
            after.get::<_, String>(2)
        ),
        (
            before.get::<_, String>(0),
            before.get::<_, String>(3),
            "interrupted".to_owned()
        )
    );
    // 再開の記録は親に、運行管理者の再開とキオスクの自己再開で 1 行ずつ (自己再開は本人確認の方法を写し、利用者・氏名は空)
    let manager_row = manager_event("確認", Some(ADMIN_USER), "運行 太郎", "medical_pending");
    let self_row: ResumeEvent = (
        "self".to_owned(),
        Some("キオスクから".to_owned()),
        None,
        None,
        Some("vein".to_owned()),
        "medical_pending".to_owned(),
        false,
    );
    assert_eq!(
        resume_events(id2).await,
        vec![manager_row.clone(), self_row.clone()]
    );
    // 子をもう一度中断して再開すると、子の点呼に行が付き、親の再開の記録は残る
    let i = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{child}/interrupt"),
        t,
        Some(json!({ "reason": "再び体調" })),
    )
    .await;
    assert_eq!(i.json()["status"], "interrupted");
    // 子は親の再開の欄を写しているが、子の中断はまだ運行管理者が再開していない (キオスクからは続けられない)
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{child}/self-resume"),
        t,
        Some(json!({ "reason": "キオスクから", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await;
    assert_eq!(
        (got.status, got.json()["error"].clone()),
        (400, json!("manager_resume_required"))
    );
    let r = send_h(
        &app,
        "POST",
        &resume(child),
        t,
        &key,
        Some(json!({ "reason": "再確認", "resumed_by_name": "運行 次郎" })),
    )
    .await;
    assert_eq!(r.status, 200);
    assert_eq!(
        resume_events(child).await,
        vec![manager_event(
            "再確認",
            None,
            "運行 次郎",
            "medical_pending"
        )]
    );
    assert_eq!(resume_events(id2).await, vec![manager_row, self_row]);

    // 代替措置: 取り消しの本文に付き、記録 (record_data) にも入る。無ければ NULL
    let c1 = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let c = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{c1}/cancel"),
        t,
        Some(json!({ "reason": "体調不良", "alternative_measure": " 別の乗務員に交代 " })),
    )
    .await
    .json();
    assert_eq!(c["alternative_measure"], "別の乗務員に交代");
    assert_eq!(
        records(c1).await[0].2["alternative_measure"],
        "別の乗務員に交代"
    );
    let c2 = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let c = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{c2}/cancel"),
        t,
        Some(json!({ "reason": "体調不良" })),
    )
    .await
    .json();
    assert_eq!(c["alternative_measure"], Value::Null);

    // 判定: 従事できない (ng) 判定の代替措置は判定待ちを閉じるときにも、記録済みへの押し直しにも入る。ok では保存しない
    let judge = manager(t, "manager").await;
    let j = |id: Uuid| format!("/api/tenko/sessions/{id}/judgment");
    let jb = |v: &str, alt: Option<&str>| json!({ "judgment": v, "judged_by_employee_id": judge, "reason": "確認", "alternative_measure": alt });
    let pending = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let r = send_h(
        &app,
        "POST",
        &j(pending),
        t,
        &admin_headers(),
        Some(jb("ng", Some("運行を見合わせる"))),
    )
    .await
    .json();
    assert_eq!(r["alternative_measure"], "運行を見合わせる");
    assert_eq!(
        records(pending).await[0].2["alternative_measure"],
        "運行を見合わせる"
    );
    let ok_pending = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let r = send_h(
        &app,
        "POST",
        &j(ok_pending),
        t,
        &admin_headers(),
        Some(jb("ok", Some("不要"))),
    )
    .await
    .json();
    assert_eq!(r["alternative_measure"], Value::Null);
    let done = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    let r = send_h(
        &app,
        "POST",
        &j(done),
        t,
        &admin_headers(),
        Some(jb("ng", Some("交代"))),
    )
    .await
    .json();
    assert_eq!(r["alternative_measure"], "交代");

    // 従事できない (ng) は理由と代替措置が必須 (業務前 二十 タ)。空白だけも 400
    for bad in [
        json!({ "judgment": "ng", "judged_by_employee_id": judge, "reason": "確認" }),
        json!({ "judgment": "ng", "judged_by_employee_id": judge, "reason": "確認", "alternative_measure": "  " }),
        json!({ "judgment": "ng", "judged_by_employee_id": judge, "reason": " ", "alternative_measure": "交代" }),
        json!({ "judgment": "ng", "judged_by_employee_id": judge, "alternative_measure": "交代" }),
    ] {
        assert_eq!(
            send_h(&app, "POST", &j(done), t, &admin_headers(), Some(bad))
                .await
                .status,
            400
        );
    }

    // 先に閉じた記録 (取り消し) への判定は、記録に紐づく判定の表へ 1 回ごとに追記する (alc-migrations 220)。
    // 判定待ちを閉じたときも同じ表に 1 行入る。記録の無いセッションには何も足さない
    let judged = |sid: Uuid| async move {
        admin()
            .await
            .query(
                "SELECT j.judgment, j.reason, j.alternative_measure, j.judged_by_name \
                 FROM alc_api.tenko_record_judgments j JOIN alc_api.tenko_records r ON r.id = j.record_id \
                 WHERE r.session_id = $1 ORDER BY j.created_at",
                &[&sid],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r.get::<_, String>(0),
                    r.get::<_, Option<String>>(1),
                    r.get::<_, Option<String>>(2),
                    r.get::<_, String>(3),
                )
            })
            .collect::<Vec<_>>()
    };
    let name = "判定 管理者".to_owned();
    send_h(
        &app,
        "POST",
        &j(c1),
        t,
        &admin_headers(),
        Some(jb("ng", Some(" 運行中止 "))),
    )
    .await;
    send_h(
        &app,
        "POST",
        &j(c1),
        t,
        &admin_headers(),
        Some(jb("ok", Some("不要"))),
    )
    .await;
    assert_eq!(
        judged(c1).await,
        vec![
            (
                "ng".to_owned(),
                Some("確認".to_owned()),
                Some("運行中止".to_owned()),
                name.clone()
            ),
            ("ok".to_owned(), Some("確認".to_owned()), None, name.clone()),
        ]
    );
    assert_eq!(
        judged(pending).await,
        vec![(
            "ng".to_owned(),
            Some("確認".to_owned()),
            Some("運行を見合わせる".to_owned()),
            name.clone()
        )]
    );
    assert!(judged(done).await.is_empty());
}

/// 業務前 二十 ハ: 車両番号。開始で予定の値を写し、`PUT …/vehicle` は車検証の登録番号 > 予定の値 > 手入力
#[tokio::test]
async fn vehicle_number_sources() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "車両 一郎").await;
    bp_history(t, emp, 10).await;

    // 開始: 予定に車両番号があれば写して source = schedule。無ければ NULL
    let with = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_schedules SET vehicle_number = ' 品川 100 あ 12-34 ' WHERE id = $1",
            &[&with],
        )
        .await
        .unwrap();
    let started = send(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "schedule_id": with, "employee_id": emp })),
    )
    .await
    .json();
    assert_eq!(
        (
            started["vehicle_number"].clone(),
            started["vehicle_number_source"].clone()
        ),
        (json!("品川 100 あ 12-34"), json!("schedule"))
    );
    let without = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let plain = send(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "schedule_id": without, "employee_id": emp })),
    )
    .await
    .json();
    assert_eq!(plain["vehicle_number"], Value::Null);
    let sid = started["id"].as_str().unwrap().to_owned();
    let uri = format!("/api/tenko/sessions/{sid}/vehicle");

    // どちらも無い / 空白だけ → 400
    for b in [
        json!({}),
        json!({ "carins_cert_no": " ", "vehicle_number": "" }),
    ] {
        let r = send(&app, "PUT", &uri, t, Some(b)).await;
        assert_eq!(
            (r.status, r.json()["error"].clone()),
            (400, json!("vehicle_required"))
        );
    }
    // 車検証に一致しない番号だけ → 400 (入力の車両番号が無い)
    let r = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "carins_cert_no": "999999999999" })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("vehicle_required"))
    );
    // 予定と同じ値 → schedule、違う値 → manual
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "品川 100 あ 12-34" })),
    )
    .await
    .json();
    assert_eq!(j["vehicle_number_source"], "schedule");
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "横浜 200 い 56-78" })),
    )
    .await
    .json();
    assert_eq!(
        (
            j["vehicle_number"].clone(),
            j["vehicle_number_source"].clone()
        ),
        (json!("横浜 200 い 56-78"), json!("manual"))
    );
    // 打たなかった登録の応答は vehicle_number_typed = null
    assert_eq!(j["vehicle_number_typed"], Value::Null);

    // 乗務員が打った値 (vehicle_number_typed): 候補の車番で登録しても打った値を別に残す (trim)。列と応答に入る
    let typed_col = |id: String| async move {
        admin()
            .await
            .query_one(
                "SELECT vehicle_number, vehicle_number_typed FROM alc_api.tenko_sessions WHERE id = $1",
                &[&Uuid::parse_str(&id).unwrap()],
            )
            .await
            .map(|r| (r.get::<_, Option<String>>(0), r.get::<_, Option<String>>(1)))
            .unwrap()
    };
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "帯広 100 か 37-28", "vehicle_number_typed": " 3728 " })),
    )
    .await
    .json();
    assert_eq!(
        (
            j["vehicle_number"].clone(),
            j["vehicle_number_typed"].clone()
        ),
        (json!("帯広 100 か 37-28"), json!("3728"))
    );
    assert_eq!(
        typed_col(sid.clone()).await,
        (Some("帯広 100 か 37-28".into()), Some("3728".into()))
    );
    // 打った値だけでは登録しない (400。列は変わらない)
    let r = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number_typed": "9999" })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("vehicle_required"))
    );
    assert_eq!(typed_col(sid.clone()).await.1, Some("3728".into()));
    // 空白だけは NULL
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "帯広 100 か 37-28", "vehicle_number_typed": "  " })),
    )
    .await
    .json();
    assert_eq!(j["vehicle_number_typed"], Value::Null);
    assert_eq!(typed_col(sid.clone()).await.1, None);
    // 送らない登録は前の値を残さず NULL に戻す (毎回上書き)
    send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "帯広 100 か 37-28", "vehicle_number_typed": "3728" })),
    )
    .await;
    assert_eq!(typed_col(sid.clone()).await.1, Some("3728".into()));
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "vehicle_number": "横浜 200 い 56-78" })),
    )
    .await
    .json();
    assert_eq!(j["vehicle_number_typed"], Value::Null);
    assert_eq!(typed_col(sid.clone()).await.1, None);
    // 点呼の記録 (record_data) にも key vehicle_number_typed で入る (取り消しで記録を書く)
    let rec = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{rec}/vehicle"),
        t,
        Some(json!({ "vehicle_number": "帯広 100 か 37-28", "vehicle_number_typed": "3728" })),
    )
    .await;
    let r = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{rec}/cancel"),
        t,
        Some(json!({ "reason": "体調不良" })),
    )
    .await;
    assert_eq!(r.status, 200);
    let data = records(rec).await[0].2.clone();
    assert_eq!(
        (
            data["vehicle_number"].clone(),
            data["vehicle_number_typed"].clone()
        ),
        (json!("帯広 100 か 37-28"), json!("3728"))
    );

    // 予定の無い点呼の手入力は manual
    let remote = sess(t, emp, "pre_operation", "遠隔点呼", "medical_pending", &[]).await;
    let ruri = format!("/api/tenko/sessions/{remote}/vehicle");
    let j = send(
        &app,
        "PUT",
        &ruri,
        t,
        Some(json!({ "vehicle_number": "札幌 300 う 90-12" })),
    )
    .await
    .json();
    assert_eq!(j["vehicle_number_source"], "manual");

    // 車検証に一致 → 登録番号 (EntryNoCarNo。CarNo は車台番号)・carins の列も埋める。入力の車両番号があっても車検証が優先
    support::car_inspection(t, "000000000077", "TESTCARID00077", "301231", "01").await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.car_inspection SET \"EntryNoCarNo\" = '品川 500 え 11-11', \"CarNo\" = 'ABC12-345678' WHERE tenant_id = $1 AND \"ElectCertMgNo\" = '000000000077'",
            &[&t],
        )
        .await
        .unwrap();
    let j = send(
        &app,
        "PUT",
        &uri,
        t,
        Some(json!({ "carins_cert_no": "000000000077", "vehicle_number": "無視される" })),
    )
    .await
    .json();
    assert_eq!(
        (
            j["vehicle_number"].clone(),
            j["vehicle_number_source"].clone(),
            j["carins_cert_no"].clone(),
            j["carins_matched_by"].clone(),
            j["carins_expires_on"].clone()
        ),
        (
            json!("品川 500 え 11-11"),
            json!("carins"),
            json!("000000000077"),
            json!("cert_no"),
            json!("2030-12-31")
        )
    );
    // 別のテナントの車検証は一致しない (入力の車両番号に落ちる)
    let other = tenant().await;
    let oe = employee(other, "車両 二郎").await;
    let os = sess(
        other,
        oe,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[],
    )
    .await;
    let j = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{os}/vehicle"),
        other,
        Some(json!({ "carins_cert_no": "000000000077", "vehicle_number": "手入力" })),
    )
    .await
    .json();
    assert_eq!(
        (
            j["vehicle_number_source"].clone(),
            j["carins_cert_no"].clone()
        ),
        (json!("manual"), Value::Null)
    );

    // 終わった点呼・無い点呼
    let done = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    let r = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{done}/vehicle"),
        t,
        Some(json!({ "vehicle_number": "x" })),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("session_not_editable"))
    );
    let gone = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{}/vehicle", Uuid::new_v4()),
        t,
        Some(json!({ "vehicle_number": "x" })),
    )
    .await;
    assert_eq!(
        (gone.status, gone.json()),
        (404, json!({ "error": "session_not_found" }))
    );
}

/// 業務前の自動点呼は血圧の記録が 10 日分そろっているときだけ。足りなければ予定は消費して遠隔点呼へ切り替える
/// (escalate-remote と同じ列)。dev 端末・業務後・遠隔点呼は切り替えない。同じ日の複数件は 1 日
#[tokio::test]
async fn auto_pre_operation_needs_ten_days_of_bp() {
    let app = app().await;
    let t = tenant().await;
    let start = |sch: Uuid, emp: Uuid, h: Vec<(&'static str, &'static str)>| {
        let app = &app;
        async move {
            send_h(
                app,
                "POST",
                "/api/tenko/sessions/start",
                t,
                &h,
                Some(json!({ "schedule_id": sch, "employee_id": emp })),
            )
            .await
        }
    };
    let consumed = |sch: Uuid| async move {
        admin()
            .await
            .query_one(
                "SELECT consumed FROM alc_api.tenko_schedules WHERE id = $1",
                &[&sch],
            )
            .await
            .unwrap()
            .get::<_, bool>(0)
    };

    // 9 日分: 201 で対面点呼 (通常点呼。遠隔点呼にはしないので escalated_to_remote_at は空) に切り替わり、予定は消費される。状態は medical_pending のまま
    let emp = employee(t, "血圧 九日").await;
    bp_history(t, emp, 9).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let got = start(sch, emp, vec![]).await;
    assert_eq!(got.status, 201);
    let s = got.json();
    assert_eq!(
        (
            s["tenko_method"].clone(),
            s["status"].clone(),
            s["remote_escalation_reason"].clone(),
            s["escalated_to_remote_at"].is_null(),
        ),
        (
            json!("通常点呼"),
            json!("medical_pending"),
            json!("血圧の記録が 10 日分に満たない (いま 9 日分) ため対面点呼"),
            true
        )
    );
    assert!(consumed(sch).await);

    // 10 日分: 自動点呼のまま
    let emp = employee(t, "血圧 十日").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let s = start(sch, emp, vec![]).await.json();
    assert_eq!(
        (
            s["tenko_method"].clone(),
            s["remote_escalation_reason"].clone()
        ),
        (json!("自動点呼"), Value::Null)
    );

    // 同じ日の重複は 1 日: 9 日 + 同じ日の 5 件 = 9 日分
    let emp = employee(t, "血圧 重複").await;
    bp_history(t, emp, 9).await;
    bp_history(t, emp, 1).await;
    bp_history(t, emp, 1).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let s = start(sch, emp, vec![]).await.json();
    assert_eq!(s["tenko_method"], json!("通常点呼"));
    assert_eq!(
        s["remote_escalation_reason"],
        json!("血圧の記録が 10 日分に満たない (いま 9 日分) ため対面点呼")
    );

    // dev 端末は 0 日分でも自動点呼のまま (予定は dev の軸に置く。本番の軸の予定は dev の接続から見えない)
    let emp = employee(t, "血圧 開発").await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_schedules SET is_dev = TRUE WHERE id = $1",
            &[&sch],
        )
        .await
        .unwrap();
    let got = start(sch, emp, vec![("X-Device-Dev", "1")]).await;
    assert_eq!(got.status, 201);
    assert_eq!(got.json()["tenko_method"], json!("自動点呼"));

    // 業務後の予定 (0 日分) は自動点呼のまま、遠隔点呼 (予定を結ばない) も影響しない
    let emp = employee(t, "血圧 業務後").await;
    let sch = schedule(t, emp, "post_operation", None).await;
    let s = start(sch, emp, vec![]).await.json();
    assert_eq!(
        (
            s["tenko_method"].clone(),
            s["remote_escalation_reason"].clone()
        ),
        (json!("自動点呼"), Value::Null)
    );
    let remote = send(
        &app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "employee_id": emp, "tenko_type": "pre_operation", "tenko_method": "遠隔点呼" })),
    )
    .await;
    assert_eq!(remote.status, 201);
    assert_eq!(remote.json()["remote_escalation_reason"], Value::Null);
}

/// 血圧が 9 日分で対面点呼へ切り替わった (予定つきの) セッションを、自動点呼と同じ段で判定待ちまで通す。
/// 医療 → 自己申告 → 日常点検 → (携行品なし) → アルコール → 指示の確認で判定待ち。(セッション id, 判定の本文の部品) を返す
async fn walk_switched_to_pending(app: &App, t: Uuid, name: &str) -> String {
    let emp = employee(t, name).await;
    baseline(t, emp).await;
    bp_history(t, emp, 9).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let s = send(
        app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "schedule_id": sch, "employee_id": emp })),
    )
    .await
    .json();
    assert_eq!(s["tenko_method"], "通常点呼");
    assert_eq!(s["schedule_id"], json!(sch));
    let id = s["id"].as_str().unwrap().to_owned();
    let uri = |step: &str| format!("/api/tenko/sessions/{id}/{step}");

    let med = send(
        app,
        "PUT",
        &uri("medical"),
        t,
        Some(json!({ "temperature": 36.6, "systolic": 125, "diastolic": 82, "pulse": 70 })),
    )
    .await
    .json();
    assert_eq!(med["status"], "self_declaration_pending");
    let decl = send(
        app,
        "PUT",
        &uri("self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(decl["status"], "daily_inspection_pending");
    assert_eq!(decl["safety_judgment"]["status"], "pass");
    let ok = json!({ "brakes": "ok", "tires": "ok", "lights": "ok", "steering": "ok", "wipers": "ok", "mirrors": "ok", "horn": "ok", "seatbelts": "ok" });
    // 携行品が無いテナントなので、日常点検の後はアルコールの段へ進む
    let insp = send(app, "PUT", &uri("daily-inspection"), t, Some(ok)).await;
    assert_eq!(insp.json()["status"], "identity_verified");
    let alc = measure(app, t, emp, &id, "normal").await;
    assert_eq!(alc["status"], "instruction_pending");
    let v = send(
        app,
        "PUT",
        &uri("vehicle"),
        t,
        Some(json!({ "vehicle_number": "品川 100 あ 12-34" })),
    )
    .await;
    assert_eq!(v.status, 200);
    let done = send(app, "PUT", &uri("instruction-confirm"), t, None).await;
    assert_eq!(done.json()["status"], "judgment_pending");
    assert!(records(id.parse().unwrap()).await.is_empty());
    id
}

/// 切り替えた対面点呼の判定: 同じ営業所 (既定) の運行管理者なら通常点呼のまま完了して記録を書く。
/// 確認の方法は対面に決まり (`it` や不明な範囲は 400)、乗務員は判定待ちを取り消せない
#[tokio::test]
async fn switched_in_person_session_walks_to_judgment() {
    let app = app().await;
    let t = tenant().await;
    let judge = manager(t, "manager").await;
    let id = walk_switched_to_pending(&app, t, "切替 一郎").await;
    let uri = |step: &str| format!("/api/tenko/sessions/{id}/{step}");

    let cancel = send(
        &app,
        "POST",
        &uri("cancel"),
        t,
        Some(json!({ "reason": "やめる" })),
    )
    .await;
    assert_eq!(cancel.status, 400);
    let it = send_h(
        &app,
        "POST",
        &uri("judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge, "method": "it" })),
    )
    .await;
    assert_eq!(it.status, 400);

    // 車両 (車検証に無い番号) も運行管理者も所属が未設定 → 決められない (同じ営業所として通常点呼で記録する)
    let scope = send_h(
        &app,
        "GET",
        &format!("{}?judge={judge}", uri("in-person-scope")),
        t,
        &admin_headers(),
        None,
    )
    .await;
    assert_eq!(scope.status, 200);
    assert_eq!(
        scope.json(),
        json!({ "scope": "unknown", "vehicle_number": "品川 100 あ 12-34", "vehicle_offices": [], "vehicle_source": null, "judge_offices": [] })
    );

    let judged = send_h(
        &app,
        "POST",
        &uri("judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge, "reason": "確認" })),
    )
    .await;
    assert_eq!(judged.status, 200);
    let j = judged.json();
    assert_eq!(
        (
            j["status"].clone(),
            j["tenko_method"].clone(),
            j["manager_judgment_method"].clone()
        ),
        (json!("completed"), json!("通常点呼"), json!("in_person"))
    );
    let recs = records(id.parse().unwrap()).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(
        (recs[0].0.as_str(), recs[0].1.as_str()),
        ("completed", "通常点呼")
    );
}

/// 点呼の営業所を 1 つ作り、車両 (登録番号) と運行管理者を所属させる
async fn office(
    t: Uuid,
    name: &str,
    company: Option<&str>,
    vehicles: &[&str],
    managers: &[Uuid],
) -> Uuid {
    let db = admin().await;
    let id: Uuid = db
        .query_one(
            "INSERT INTO alc_api.tenko_offices (tenant_id, name, company_name) VALUES ($1, $2, $3) RETURNING id",
            &[&t, &name, &company],
        )
        .await
        .unwrap()
        .get(0);
    for v in vehicles {
        db.execute(
            "INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number, office_id) VALUES ($1, $2, $3)",
            &[&t, v, &id],
        )
        .await
        .unwrap();
    }
    for m in managers {
        db.execute(
            "INSERT INTO alc_api.tenko_office_managers (tenant_id, office_id, employee_id) VALUES ($1, $2, $3)",
            &[&t, &id, m],
        )
        .await
        .unwrap();
    }
    id
}

/// セッションの車両番号を書く (`PUT …/vehicle` の代わり)
async fn set_vehicle(id: &str, number: &str) {
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_sessions SET vehicle_number = $1 WHERE id = $2",
            &[&number, &id.parse::<Uuid>().unwrap()],
        )
        .await
        .unwrap();
}

/// 車両と同じ営業所の運行管理者 (兼務を含む) が判定したら通常点呼のまま。車両番号の空白の違いは照合で無視する。
/// 判定の前に見せる口 (`in-person-scope`) の権限・切り替えていないセッション・無いセッション
#[tokio::test]
async fn switched_in_person_same_office_by_affiliation() {
    let app = app().await;
    let t = tenant().await;
    let judge = manager(t, "manager").await;
    office(t, "本社営業所", None, &["品川100あ1234"], &[judge]).await;
    office(t, "別の営業所", None, &[], &[judge]).await;
    let id = walk_switched_to_pending(&app, t, "切替 三郎").await;
    set_vehicle(&id, "品川 100 あ　1234").await;
    let scope_uri = |s: &str| format!("/api/tenko/sessions/{s}/in-person-scope?judge={judge}");

    let scope = send_h(&app, "GET", &scope_uri(&id), t, &admin_headers(), None).await;
    assert_eq!(scope.status, 200);
    let j = scope.json();
    assert_eq!(j["scope"], "same_office");
    assert_eq!(j["vehicle_number"], "品川 100 あ　1234");
    assert_eq!(j["vehicle_offices"][0]["name"], "本社営業所");
    assert_eq!(j["vehicle_source"], "manual");
    assert_eq!(j["judge_offices"].as_array().unwrap().len(), 2);
    // 運行管理者の鍵でも見られる。キオスクの鍵・鍵なしは 401
    let key = [("X-Device-Role", "device-tenko-manager")];
    assert_eq!(
        send_h(&app, "GET", &scope_uri(&id), t, &key, None)
            .await
            .status,
        200
    );
    assert_eq!(
        send(&app, "GET", &scope_uri(&id), t, None).await.status,
        401
    );
    // 無いセッションは 404、切り替えていないセッションは 400
    assert_eq!(
        send_h(
            &app,
            "GET",
            &scope_uri(&Uuid::new_v4().to_string()),
            t,
            &admin_headers(),
            None
        )
        .await
        .status,
        404
    );
    let emp = employee(t, "切替 なし").await;
    let plain = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    assert_eq!(
        send_h(
            &app,
            "GET",
            &scope_uri(&plain.to_string()),
            t,
            &admin_headers(),
            None
        )
        .await
        .status,
        400
    );

    let judged = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge })),
    )
    .await;
    assert_eq!(judged.status, 200);
    assert_eq!(judged.json()["tenko_method"], "通常点呼");
}

/// 車検証を 1 枚作り、使用の本拠の位置・使用者・登録番号を書く
async fn car_inspection_base(
    t: Uuid,
    cert_no: &str,
    car_no: &str,
    use_base: &str,
    user_name: &str,
) {
    support::car_inspection(t, cert_no, &format!("CAR-{cert_no}"), "301231", "01").await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.car_inspection SET \"EntryNoCarNo\" = $1, \"UseheadqrterChar\" = $2, \"UsernameHighLevelChar\" = $3 \
             WHERE tenant_id = $4 AND \"ElectCertMgNo\" = $5",
            &[&car_no, &use_base, &user_name, &t, &cert_no],
        )
        .await
        .unwrap();
}

/// 車検証の使用の本拠・使用者の組を営業所に対応づける
async fn carins_base(t: Uuid, office: Uuid, use_base: &str, user_name: &str) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.tenko_office_carins_bases (tenant_id, office_id, use_base, user_name) VALUES ($1, $2, $3, $4)",
            &[&t, &office, &use_base, &user_name],
        )
        .await
        .unwrap();
}

/// 手で選んだ所属が無ければ、車両の車検証 (登録番号で一致する最新の 1 枚) の使用の本拠・使用者の組から営業所を決める
/// (半角・全角の空白の違いは無視する)。
/// 手で選んだ所属があればそちらが優先する。別のテナントの車検証・対応は見えない
#[tokio::test]
async fn switched_in_person_vehicle_office_from_carins() {
    let app = app().await;
    let t = tenant().await;
    let judge = manager(t, "manager").await;
    let nagasaki = office(t, "長崎営業所", None, &[], &[judge]).await;
    let saga = office(t, "佐賀営業所", None, &[], &[]).await;
    car_inspection_base(
        t,
        "CERT-CARINS-1",
        "佐賀 100 あ 7601",
        " 長崎県 長崎市 ",
        "一歩　運輸",
    )
    .await;
    carins_base(t, nagasaki, "長崎県長崎市", "一歩運輸").await;
    // 別のテナントの同じ登録番号の車検証は見えない
    let other = tenant().await;
    car_inspection_base(
        other,
        "CERT-CARINS-2",
        "佐賀100あ7601",
        "佐賀県佐賀市",
        "一歩運輸",
    )
    .await;
    let id = walk_switched_to_pending(&app, t, "切替 四郎").await;
    set_vehicle(&id, "佐賀100あ7601").await;
    let scope_uri = format!("/api/tenko/sessions/{id}/in-person-scope?judge={judge}");

    let j = send_h(&app, "GET", &scope_uri, t, &admin_headers(), None)
        .await
        .json();
    assert_eq!(
        (
            j["scope"].clone(),
            j["vehicle_source"].clone(),
            j["vehicle_offices"][0]["name"].clone()
        ),
        (json!("same_office"), json!("carins"), json!("長崎営業所"))
    );

    // 手で別の営業所に所属させると、車検証より優先する → 別の営業所 = 遠隔点呼とみなす
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number, office_id) VALUES ($1, '佐賀 100 あ 7601', $2)",
            &[&t, &saga],
        )
        .await
        .unwrap();
    let j = send_h(&app, "GET", &scope_uri, t, &admin_headers(), None)
        .await
        .json();
    assert_eq!(
        (
            j["scope"].clone(),
            j["vehicle_source"].clone(),
            j["vehicle_offices"][0]["name"].clone()
        ),
        (json!("other_office"), json!("manual"), json!("佐賀営業所"))
    );
    let judged = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/judgment"),
        t,
        &admin_headers(),
        Some(json!({ "judgment": "ok", "judged_by_employee_id": judge })),
    )
    .await;
    assert_eq!(judged.json()["tenko_method"], "遠隔点呼");
}

/// 車両の営業所と運行管理者の所属営業所が違う (別の営業所・グループ企業) ときは、告示 266 号 第四条 2 項により
/// 遠隔点呼とみなし、判定で点呼方法を遠隔点呼に書き換えて記録する。画面が送る古い `in_person_scope` は見ない
#[tokio::test]
async fn switched_in_person_other_office_is_recorded_as_remote() {
    let app = app().await;
    let t = tenant().await;
    let judge = manager(t, "manager").await;
    office(t, "帯広営業所", None, &["帯広100か5678"], &[]).await;
    office(t, "グループ営業所", Some("グループ運輸"), &[], &[judge]).await;
    let id = walk_switched_to_pending(&app, t, "切替 二郎").await;
    set_vehicle(&id, "帯広100か5678").await;
    let scope = send_h(
        &app,
        "GET",
        &format!("/api/tenko/sessions/{id}/in-person-scope?judge={judge}"),
        t,
        &admin_headers(),
        None,
    )
    .await
    .json();
    assert_eq!(scope["scope"], "other_office");
    assert_eq!(scope["judge_offices"][0]["company_name"], "グループ運輸");
    let judged = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/judgment"),
        t,
        &admin_headers(),
        Some(json!({
            "judgment": "ok",
            "judged_by_employee_id": judge,
            "method": "in_person",
            "in_person_scope": "same_office"
        })),
    )
    .await;
    assert_eq!(judged.status, 200);
    let j = judged.json();
    assert_eq!(
        (
            j["status"].clone(),
            j["tenko_method"].clone(),
            j["manager_judgment_method"].clone()
        ),
        (json!("completed"), json!("遠隔点呼"), json!("in_person"))
    );
    let recs = records(id.parse().unwrap()).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(
        (recs[0].0.as_str(), recs[0].1.as_str()),
        ("completed", "遠隔点呼")
    );
}

/// キオスクの車両番号の候補 (登録番号の一連指定番号の先頭で照合。車台番号 CarNo では出さない): 打った数字で始まる車両を、車検証 (車両 ID ごとに最新の 1 枚) と車両マスタから引き、
/// 営業所への紐づけ (手の所属、無ければ車検証の使用の本拠・使用者の対応) を付ける。端末の営業所の車両が先、
/// 次に打った数字で終わる車両。全角の数字・空白の違いは無視する。別のテナントの車両は出ない
#[tokio::test]
async fn vehicle_candidates_for_kiosk() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "候補 一郎").await;
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "identity_verified",
        &[],
    )
    .await;
    let db = admin().await;
    let office = |name: &'static str| {
        let db = &db;
        async move {
            db.query_one(
                "INSERT INTO alc_api.tenko_offices (tenant_id, name) VALUES ($1, $2) RETURNING id",
                &[&t, &name],
            )
            .await
            .unwrap()
            .get::<_, Uuid>(0)
        }
    };
    let saga = office("佐賀営業所").await;
    let nagasaki = office("長崎営業所").await;
    support::car_inspection(t, "CERT-CAND-1", "CAR-CAND-1", "301231", "01").await;
    db.execute(
        "UPDATE alc_api.car_inspection SET \"EntryNoCarNo\" = '佐賀　１００　あ　７６０１', \"CarNo\" = 'BKR66E7601001', \"UseheadqrterChar\" = '＊＊＊', \
             \"UsernameHighLevelChar\" = '一歩運輸' WHERE tenant_id = $1 AND \"ElectCertMgNo\" = 'CERT-CAND-1'",
        &[&t],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO alc_api.tenko_office_carins_bases (tenant_id, office_id, use_base, user_name) VALUES \
             ($1, $2, '＊＊＊', '一歩運輸'), ($1, $2, '＊＊＊', '一歩　運輸')",
        &[&t, &saga],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number, office_id) VALUES \
             ($1, '長崎 100 か 7601', $2), ($1, '福岡 100 さ 1760', NULL), ($1, '熊本 100 た 1234', NULL)",
        &[&t, &nagasaki],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO alc_api.tenko_office_devices (tenant_id, device_id, office_id) VALUES ($1, 'kiosk-nagasaki', $2)",
        &[&t, &nagasaki],
    )
    .await
    .unwrap();
    let other = tenant().await;
    db.execute(
        "INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number) VALUES ($1, '他社 100 あ 7601')",
        &[&other],
    )
    .await
    .unwrap();
    let uri = |q: &str| format!("/api/tenko/sessions/{id}/vehicle-candidates?q={q}");
    let numbers = |v: &Value| -> Vec<String> {
        v["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["vehicle_number"].as_str().unwrap().to_owned())
            .collect()
    };

    // 端末の営業所 (長崎) の車両が先。次に 7601 で終わる車両、最後に途中に含む車両
    let device = [("X-Device-Id", "kiosk-nagasaki")];
    let j = send_h(&app, "GET", &uri("7601"), t, &device, None)
        .await
        .json();
    assert_eq!(
        numbers(&j),
        ["長崎 100 か 7601", "佐賀　１００　あ　７６０１"]
    );
    assert_eq!(
        (
            j["candidates"][0]["office_name"].clone(),
            j["candidates"][0]["linked"].clone(),
            j["candidates"][0]["device_office"].clone(),
            j["candidates"][0]["carins_cert_no"].clone()
        ),
        (json!("長崎営業所"), json!(true), json!(true), json!(null))
    );
    assert_eq!(
        (
            j["candidates"][1]["office_name"].clone(),
            j["candidates"][1]["device_office"].clone(),
            j["candidates"][1]["carins_cert_no"].clone()
        ),
        (json!("佐賀営業所"), json!(false), json!("CERT-CAND-1"))
    );
    // 端末の名乗りが無ければ営業所で並べない。紐づいていない車両は linked が false
    let j = send(&app, "GET", &uri("76"), t, None).await.json();
    let mut got = numbers(&j);
    got.sort();
    let mut want = vec!["佐賀　１００　あ　７６０１", "長崎 100 か 7601"];
    want.sort();
    assert_eq!(got, want);
    assert!(j["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["device_office"] == false && c["linked"] == true));
    // 一連指定番号の先頭で照合する (分類番号の 100 や途中の数字では出さない)。紐づいていない車両は linked が false
    let j = send(&app, "GET", &uri("17"), t, None).await.json();
    assert_eq!(numbers(&j), ["福岡 100 さ 1760"]);
    assert_eq!(j["candidates"][0]["linked"], false);
    assert_eq!(
        send(&app, "GET", &uri("100"), t, None).await.json(),
        json!({ "candidates": [] })
    );
    // 車台番号 (CarNo) の数字では出さない
    assert_eq!(
        send(&app, "GET", &uri("66"), t, None).await.json(),
        json!({ "candidates": [] })
    );
    // 当たらなければ空、数字でなければ 400、無いセッションは 404
    assert_eq!(
        send(&app, "GET", &uri("999"), t, None).await.json(),
        json!({ "candidates": [] })
    );
    for bad in ["", "7a", "123456789"] {
        assert_eq!(send(&app, "GET", &uri(bad), t, None).await.status, 400);
    }
    assert_eq!(
        send(
            &app,
            "GET",
            &format!(
                "/api/tenko/sessions/{}/vehicle-candidates?q=1",
                Uuid::new_v4()
            ),
            t,
            None
        )
        .await
        .status,
        404
    );
}

/// 端末の営業所の車両の登録番号 (`GET /tenko/device-vehicles`): 営業所は候補と同じ解決 (手で選んだ所属、無ければ
/// 車検証の使用の本拠・使用者の組)。端末 (`X-Device-Id`) が所属する営業所の車両だけを、前後の空白を除き重複なく
/// 登録番号順に返す。他の営業所・紐づかない車両・別のテナントの車両は出ない。端末の名乗りが無い・不正・所属なしは空
#[tokio::test]
async fn device_vehicles_by_device_office() {
    let app = app().await;
    let t = tenant().await;
    // 手で選んだ所属の車両 (前後に空白) と、他の営業所の車両
    let saga = office(t, "佐賀営業所", None, &[" 佐賀 100 か 2 "], &[]).await;
    let nagasaki = office(t, "長崎営業所", None, &["長崎 100 さ 3"], &[]).await;
    // 車検証の組で佐賀に紐づく車両 (同じ登録番号の車検証が 2 枚でも 1 件)。組が対応しない車両は出ない
    carins_base(t, saga, "佐賀県", "一歩運輸").await;
    car_inspection_base(t, "DV-1", "佐賀 100 あ 1", "佐賀県", "一歩運輸").await;
    car_inspection_base(t, "DV-2", "佐賀 100 あ 1", "佐賀県", "一歩　運輸").await;
    car_inspection_base(t, "DV-3", "福岡 100 た 4", "福岡県", "一歩運輸").await;
    // 手で選んだ所属は車検証の組より優先する (組は佐賀でも所属は長崎)
    car_inspection_base(t, "DV-4", "長崎 100 な 5", "佐賀県", "一歩運輸").await;
    let db = admin().await;
    db.execute(
        "INSERT INTO alc_api.maintenance_vehicles (tenant_id, registration_number, office_id) VALUES ($1, '長崎 100 な 5', $2)",
        &[&t, &nagasaki],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO alc_api.tenko_office_devices (tenant_id, device_id, office_id) VALUES ($1, 'kiosk-saga', $2), ($1, 'kiosk-both', $2), ($1, 'kiosk-both', $3)",
        &[&t, &saga, &nagasaki],
    )
    .await
    .unwrap();
    // 別のテナントの同じ端末名・同じ組の車両は見えない
    let other = tenant().await;
    office(other, "他社の営業所", None, &["他社 100 あ 9"], &[]).await;
    db.execute(
        "INSERT INTO alc_api.tenko_office_devices (tenant_id, device_id, office_id) \
             SELECT $1, 'kiosk-saga', id FROM alc_api.tenko_offices WHERE tenant_id = $1",
        &[&other],
    )
    .await
    .unwrap();

    let get = |device: Option<&'static str>| {
        let app = &app;
        async move {
            let headers: Vec<(&str, &str)> =
                device.map(|d| ("X-Device-Id", d)).into_iter().collect();
            let got = send_h(app, "GET", "/api/tenko/device-vehicles", t, &headers, None).await;
            assert_eq!(got.status, 200);
            got.json()
        }
    };
    assert_eq!(
        get(Some("kiosk-saga")).await,
        json!({ "registration_numbers": ["佐賀 100 あ 1", "佐賀 100 か 2"] })
    );
    // 複数の営業所に所属する端末は全部の営業所の車両
    assert_eq!(
        get(Some("kiosk-both")).await,
        json!({ "registration_numbers": ["佐賀 100 あ 1", "佐賀 100 か 2", "長崎 100 さ 3", "長崎 100 な 5"] })
    );
    // 端末なし・不正な名乗り・どの営業所にも所属しない端末は空
    for device in [None, Some("bad id"), Some("kiosk-none")] {
        assert_eq!(get(device).await, json!({ "registration_numbers": [] }));
    }
}

/// 測定台で測った血圧を点呼に結ぶ (業務前 七・八・十)。本文に血圧が無ければ、血圧の有効時間 (既定は当日中 = 日本時間の
/// 同じ日付。alc-migrations 222) 内の最新の血圧を点呼の測定に写し、基準値との差と安全判定に使う。体温の時刻は
/// `medical_measured_at`、写した血圧の時刻は `bp_measured_at` に別々に入る。有効な血圧が無い自動点呼は遠隔点呼として続ける
/// (dev 端末・自動点呼でない点呼は切り替えない)
#[tokio::test]
async fn stand_bp_ties_to_tenko() {
    let app = app().await;
    let t = tenant().await;
    let stand = |emp: Uuid, at: &'static str| async move {
        admin()
            .await
            .execute(
                &format!(
                    "INSERT INTO alc_api.measurements (tenant_id, employee_id, status, systolic, diastolic, pulse, medical_measured_at) \
                     VALUES ($1, $2, 'completed', 150, 90, 72, '{at}')"
                ),
                &[&t, &emp],
            )
            .await
            .unwrap();
    };
    let medical =
        Some(json!({ "temperature": 36.5, "medical_measured_at": "2026-10-22T21:55:00Z" }));
    let uri = |id: Uuid, step: &str| format!("/api/tenko/sessions/{id}/{step}");

    // 当日中 (要求の今 10/23 07:00 JST と同じ日付) の最新の測定台の血圧を写す。古い方 (20:00Z) は使わない。
    // 150/90 は基準 120/80 ±10 を超えるので中断し (企業オプション「自動で遠隔点呼へ」は off)、運行管理者の再開の後は
    // 自動点呼のままの子の点呼で測り直す
    let emp = employee(t, "測定台 一郎").await;
    baseline(t, emp).await;
    stand(emp, "2026-10-22T20:00:00Z").await;
    stand(emp, "2026-10-22T21:45:00Z").await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(&app, "PUT", &uri(id, "medical"), t, medical.clone())
        .await
        .json();
    assert_eq!(
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["systolic"].clone(),
            m["diastolic"].clone(),
            m["pulse"].clone(),
            m["temperature"].clone(),
        ),
        (
            json!("interrupted"),
            json!("自動点呼"),
            json!(150),
            json!(90),
            json!(72),
            json!(36.5)
        )
    );
    // 体温の時刻は本文の時刻、血圧の時刻は測定台の時刻 (早い方にまとめない)
    assert!(m["medical_measured_at"]
        .as_str()
        .unwrap()
        .starts_with("2026-10-22T21:55:00"));
    let bp_at: Option<chrono::DateTime<chrono::Utc>> = admin()
        .await
        .query_one(
            "SELECT m.bp_measured_at FROM alc_api.measurements m JOIN alc_api.tenko_sessions s ON s.measurement_id = m.id \
             WHERE s.id = $1",
            &[&id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        bp_at.map(|t| t.to_rfc3339()),
        Some("2026-10-22T21:45:00+00:00".to_owned())
    );
    // 運行管理者の再開: 親は中断のまま (遠隔点呼へは切り替えない)。続きは子の点呼で、体温・血圧の測り直しから
    let r = send_h(
        &app,
        "POST",
        &uri(id, "resume"),
        t,
        &[("X-Device-Role", "device-tenko-manager")],
        Some(json!({ "reason": "確認", "resumed_by_name": "運行 太郎" })),
    )
    .await
    .json();
    assert_eq!(
        (r["status"].clone(), r["tenko_method"].clone()),
        (json!("interrupted"), json!("自動点呼"))
    );
    let c = send(
        &app,
        "POST",
        &uri(id, "self-resume"),
        t,
        Some(json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await
    .json();
    assert_eq!(
        (c["status"].clone(), c["tenko_method"].clone()),
        (json!("medical_pending"), json!("自動点呼"))
    );
    let child: Uuid = c["id"].as_str().unwrap().parse().unwrap();
    // 測定台で測り直した血圧 (平時の範囲) を子の点呼に写す。差に血圧が入り (基準 120/80 ±10)、安全判定は pass
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.measurements (tenant_id, employee_id, status, systolic, diastolic, pulse, medical_measured_at) \
             VALUES ($1, $2, 'completed', 128, 88, 70, '2026-10-22T21:58:00Z')",
            &[&t, &emp],
        )
        .await
        .unwrap();
    let m = send(&app, "PUT", &uri(child, "medical"), t, medical.clone())
        .await
        .json();
    assert_eq!(
        (
            m["status"].clone(),
            m["systolic"].clone(),
            m["diastolic"].clone(),
            m["pulse"].clone()
        ),
        (
            json!("self_declaration_pending"),
            json!(128),
            json!(88),
            json!(70)
        )
    );
    let decl = send(
        &app,
        "PUT",
        &uri(child, "self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    let j = &decl["safety_judgment"];
    assert_eq!(
        (
            j["status"].clone(),
            j["failed_items"].clone(),
            j["medical_diffs"]["systolic_diff"].clone(),
            j["medical_diffs"]["diastolic_diff"].clone(),
        ),
        (json!("pass"), json!([]), json!(8), json!(8))
    );

    // 血圧の有効時間を分にした社員は分で見る (30 分前より古い 21:00Z は使わない → 遠隔点呼)
    let mins = employee(t, "測定台 三郎").await;
    baseline(t, mins).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.employee_health_baselines SET bp_validity_minutes = 30 WHERE employee_id = $1",
            &[&mins],
        )
        .await
        .unwrap();
    stand(mins, "2026-10-22T21:00:00Z").await;
    let id = sess(t, mins, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(&app, "PUT", &uri(id, "medical"), t, medical.clone())
        .await
        .json();
    assert_eq!(
        (m["tenko_method"].clone(), m["systolic"].clone()),
        (json!("遠隔点呼"), Value::Null)
    );

    // 有効な血圧が無い (前日 = 10/22 23:00 JST の血圧だけ) 自動点呼は遠隔点呼として続ける
    let none = employee(t, "測定台 二郎").await;
    stand(none, "2026-10-22T14:00:00Z").await;
    let id = sess(t, none, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(&app, "PUT", &uri(id, "medical"), t, medical.clone())
        .await
        .json();
    assert_eq!(
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone(),
            m["systolic"].clone(),
        ),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("測定台の血圧が無い (または有効時間を過ぎた)"),
            Value::Null
        )
    );
    assert!(m["escalated_to_remote_at"].is_string());

    // 自動点呼でない点呼 (対面点呼に切り替えたもの) は切り替えず、血圧なしで進む
    let id = sess(t, none, "pre_operation", "通常点呼", "medical_pending", &[]).await;
    let m = send(&app, "PUT", &uri(id, "medical"), t, medical.clone())
        .await
        .json();
    assert_eq!(
        (m["tenko_method"].clone(), m["systolic"].clone()),
        (json!("通常点呼"), Value::Null)
    );

    // dev 端末は切り替えない (キオスクが警告する)
    let dev = [("is_dev", "true")];
    let id = sess(
        t,
        none,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &dev,
    )
    .await;
    let m = send_h(
        &app,
        "PUT",
        &uri(id, "medical"),
        t,
        &[("X-Device-Dev", "1")],
        medical.clone(),
    )
    .await
    .json();
    assert_eq!(
        (m["status"].clone(), m["tenko_method"].clone()),
        (json!("self_declaration_pending"), json!("自動点呼"))
    );

    // 本文の血圧 (デモの手入力) はそのまま使う
    let id = sess(t, none, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(
        &app,
        "PUT",
        &uri(id, "medical"),
        t,
        Some(json!({ "temperature": 36.5, "systolic": 118, "diastolic": 78, "medical_manual_input": true })),
    )
    .await
    .json();
    assert_eq!(
        (m["tenko_method"].clone(), m["systolic"].clone()),
        (json!("自動点呼"), json!(118))
    );
}

/// 点呼を受けた場所 (location。自己チェック表 二十 リ): 端末が送ってきた値 (GPS など) をそのまま使い、無い・空白だけなら
/// 端末が所属する営業所から「名称 (所在地)」(所在地が無ければ名称) を名称順に「、」でつなぐ。所属が無い端末・名乗りの
/// 無い要求は NULL。別のテナントの営業所 (同じ端末 ID) は使わない
#[tokio::test]
async fn start_location_from_device_offices() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "場所 一郎").await;
    let db = admin().await;
    let office = |tenant: Uuid, name: &'static str, address: Option<&'static str>| {
        let db = &db;
        async move {
            db.query_one(
                "INSERT INTO alc_api.tenko_offices (tenant_id, name, address) VALUES ($1, $2, $3) RETURNING id",
                &[&tenant, &name, &address],
            )
            .await
            .unwrap()
            .get::<_, Uuid>(0)
        }
    };
    let attach = |tenant: Uuid, device: &'static str, office: Uuid| {
        let db = &db;
        async move {
            db.execute(
                "INSERT INTO alc_api.tenko_office_devices (tenant_id, device_id, office_id) VALUES ($1, $2, $3)",
                &[&tenant, &device, &office],
            )
            .await
            .unwrap();
        }
    };
    let saga = office(t, "佐賀営業所", Some(" 佐賀県佐賀市1-1 ")).await;
    let group = office(t, "グループ本社", None).await;
    let blank = office(t, "長崎営業所", Some("  ")).await;
    attach(t, "kiosk-one", saga).await;
    attach(t, "kiosk-two", saga).await;
    attach(t, "kiosk-two", group).await;
    attach(t, "kiosk-two", blank).await;
    let other = tenant().await;
    let other_office = office(other, "他社営業所", None).await;
    attach(other, "kiosk-alone", other_office).await;

    let start = |device: Option<&'static str>, location: Value| {
        let app = &app;
        async move {
            let h: Vec<(&str, &str)> = device.map(|d| ("X-Device-Id", d)).into_iter().collect();
            let mut body = json!({ "employee_id": emp, "tenko_type": "post_operation", "tenko_method": "遠隔点呼" });
            if !location.is_null() {
                body["location"] = location;
            }
            let got = send_h(app, "POST", "/api/tenko/sessions/start", t, &h, Some(body)).await;
            assert_eq!(got.status, 201);
            let s = got.json();
            let id: Uuid = s["id"].as_str().unwrap().parse().unwrap();
            let stored: Option<String> = admin()
                .await
                .query_one(
                    "SELECT location FROM alc_api.tenko_sessions WHERE id = $1 AND tenant_id = $2",
                    &[&id, &t],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(s["location"], json!(stored));
            stored
        }
    };

    // 端末が送ってきた場所が優先 (営業所で上書きしない)
    assert_eq!(
        start(Some("kiosk-one"), json!("33.2635,130.3009")).await,
        Some("33.2635,130.3009".to_owned())
    );
    // 無い・空白だけなら営業所 1 つ → 名称 (所在地)
    assert_eq!(
        start(Some("kiosk-one"), Value::Null).await,
        Some("佐賀営業所 (佐賀県佐賀市1-1)".to_owned())
    );
    assert_eq!(
        start(Some("kiosk-one"), json!(" ")).await,
        Some("佐賀営業所 (佐賀県佐賀市1-1)".to_owned())
    );
    // 営業所 2 つ以上 → 名称順に「、」でつなぐ (所在地が無い・空白だけなら名称だけ)
    assert_eq!(
        start(Some("kiosk-two"), json!("")).await,
        Some("グループ本社、佐賀営業所 (佐賀県佐賀市1-1)、長崎営業所".to_owned())
    );
    // 所属が無い端末・別のテナントにだけ所属する端末・名乗りの無い要求は NULL
    assert_eq!(start(Some("kiosk-none"), Value::Null).await, None);
    assert_eq!(start(Some("kiosk-alone"), Value::Null).await, None);
    assert_eq!(start(None, Value::Null).await, None);
}

/// 測定台の血圧を `at` の時刻で 1 件置く (完了した測定)。開発用の端末の測定は `is_dev` (dev の軸の RLS で本番と分かれる)
async fn stand_at(t: Uuid, emp: Uuid, systolic: i32, diastolic: i32, at: &str) {
    stand_on(t, emp, (systolic, diastolic), at, false).await;
}

async fn stand_on(t: Uuid, emp: Uuid, bp: (i32, i32), at: &str, is_dev: bool) {
    admin()
        .await
        .execute(
            &format!(
                "INSERT INTO alc_api.measurements (tenant_id, employee_id, status, systolic, diastolic, pulse, medical_measured_at, is_dev) \
                 VALUES ($1, $2, 'completed', $3, $4, 70, '{at}', $5)"
            ),
            &[&t, &emp, &bp.0, &bp.1, &is_dev],
        )
        .await
        .unwrap();
}

/// `GET /tenko/sessions/{id}` は業務前の `medical_pending` のときだけ、結ぶ予定の測定台の血圧を `stand_bp` で返す
/// (`PUT …/medical` が写すものと同じ条件。有効時間を過ぎた・無ければ null)。他の status・業務後では欄を出さない
/// (Refs ippoan/alc-app#987)
#[tokio::test]
async fn get_shows_stand_bp_preview() {
    let app = app().await;
    let t = tenant().await;
    let get = |id: Uuid| {
        let app = &app;
        async move {
            send(app, "GET", &format!("/api/tenko/sessions/{id}"), t, None)
                .await
                .json()
        }
    };

    // 基準値の内 (125/85。基準 120/80 ±10)
    let emp = employee(t, "予告 一郎").await;
    baseline(t, emp).await;
    stand_at(t, emp, 125, 85, "2026-10-22T21:45:00Z").await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let g = get(id).await;
    assert_eq!(
        g["stand_bp"],
        json!({ "systolic": 125, "diastolic": 85, "pulse": 70, "measured_at": "2026-10-22T21:45:00Z", "over": false })
    );
    assert_eq!(g["id"], json!(id.to_string()));
    // 体温の基準値も並べる (キオスクが測った体温の許容外を出す)
    assert_eq!(
        g["temperature_baseline"],
        json!({ "baseline": 36.5, "tolerance": 0.5 })
    );

    // 基準値を超える (150/90) なら over
    let high = employee(t, "予告 二郎").await;
    baseline(t, high).await;
    stand_at(t, high, 150, 90, "2026-10-22T21:45:00Z").await;
    let id = sess(t, high, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    assert_eq!(get(id).await["stand_bp"]["over"], json!(true));

    // 基準値の行が無ければ既定の基準値は使わず over は false
    let nobase = employee(t, "予告 三郎").await;
    stand_at(t, nobase, 180, 110, "2026-10-22T21:45:00Z").await;
    let id = sess(
        t,
        nobase,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[],
    )
    .await;
    let g = get(id).await;
    assert_eq!(g["stand_bp"]["over"], json!(false));
    // 基準値の行が無ければ体温の基準値は null (欄は在る)
    assert_eq!(
        (
            g.as_object().unwrap().contains_key("temperature_baseline"),
            g["temperature_baseline"].clone()
        ),
        (true, Value::Null)
    );

    // 有効時間を過ぎた (前日 = 10/22 23:00 JST) 血圧だけなら null
    let old = employee(t, "予告 四郎").await;
    stand_at(t, old, 125, 85, "2026-10-22T14:00:00Z").await;
    let id = sess(t, old, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let g = get(id).await;
    assert_eq!(
        (
            g.as_object().unwrap().contains_key("stand_bp"),
            g["stand_bp"].clone()
        ),
        (true, Value::Null)
    );

    // 他の status・業務後では欄が無い
    for (tenko_type, status) in [
        ("pre_operation", "self_declaration_pending"),
        ("post_operation", "medical_pending"),
    ] {
        let id = sess(t, emp, tenko_type, "自動点呼", status, &[]).await;
        let g = get(id).await;
        let o = g.as_object().unwrap();
        assert!(!o.contains_key("stand_bp") && !o.contains_key("temperature_baseline"));
    }
}

/// 結んだ血圧が基準値の許容幅を超えた自動点呼は `PUT …/medical` で中断する (安全判定の中断と同じ書き方。`failed_items` が印)。
/// 開発用の端末でも中断する (血圧が無いときと違う)。本文の血圧も同じ判定。許容幅ちょうどは中断しない
#[tokio::test]
async fn stand_bp_over_tolerance_interrupts() {
    let app = app().await;
    let t = tenant().await;
    let medical =
        Some(json!({ "temperature": 36.5, "medical_measured_at": "2026-10-22T21:55:00Z" }));
    let put = |id: Uuid, h: &'static [(&'static str, &'static str)], body: Option<Value>| {
        let app = &app;
        async move {
            send_h(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/medical"),
                t,
                h,
                body,
            )
            .await
            .json()
        }
    };
    let method = |m: &Value| {
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone(),
            m["safety_judgment"]["failed_items"].clone(),
        )
    };
    let over = |items: Value| (json!("interrupted"), json!("自動点呼"), Value::Null, items);
    let kept = (
        json!("self_declaration_pending"),
        json!("自動点呼"),
        Value::Null,
        Value::Null,
    );

    // 測定台の血圧が基準 (120/80 ±10) を超える → 中断 (切り替えはまだしない。記録を書いて閉じる)
    let emp = employee(t, "許容 一郎").await;
    baseline(t, emp).await;
    stand_at(t, emp, 140, 80, "2026-10-22T21:45:00Z").await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = put(id, &[], medical.clone()).await;
    assert_eq!(method(&m), over(json!(["systolic"])));
    assert!(m["interrupted_at"].is_string());
    assert_eq!(m["escalated_to_remote_at"], Value::Null);
    assert_eq!(records(id).await.len(), 1);

    // 開発用の端末でも中断する (dev の測定台の血圧を結ぶ)
    stand_on(t, emp, (140, 80), "2026-10-22T21:45:00Z", true).await;
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("is_dev", "true")],
    )
    .await;
    let m = put(id, &[("X-Device-Dev", "1")], medical.clone()).await;
    assert_eq!(method(&m), over(json!(["systolic"])));

    // 本文の血圧も同じ判定 (最低が 91 = 基準 80 + 11)
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = Some(json!({ "temperature": 36.5, "systolic": 120, "diastolic": 91 }));
    assert_eq!(
        method(&put(id, &[], body).await),
        over(json!(["diastolic"]))
    );

    // 自動点呼でない点呼は中断しない
    let id = sess(t, emp, "pre_operation", "通常点呼", "medical_pending", &[]).await;
    let m = put(id, &[], medical.clone()).await;
    assert_eq!(
        (m["status"].clone(), m["tenko_method"].clone()),
        (json!("self_declaration_pending"), json!("通常点呼"))
    );

    // 許容幅ちょうど (130/90) は中断しない
    let edge = employee(t, "許容 二郎").await;
    baseline(t, edge).await;
    stand_at(t, edge, 130, 90, "2026-10-22T21:45:00Z").await;
    let id = sess(t, edge, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = put(id, &[], medical.clone()).await;
    assert_eq!((method(&m), m["systolic"].clone()), (kept, json!(130)));
}

/// 体温が基準値の許容幅を外れた自動点呼は `PUT …/medical` で中断し `tenko_interrupted` (理由の語つき) を渡す。
/// 運行管理者が再開しても親は中断のまま (遠隔点呼へは切り替えず `tenko_escalated` も渡さない。切り替えはキオスクの
/// 「遠隔点呼へ移行」= escalate-remote)。続きは**自動点呼のまま**の子の点呼で、体温・血圧の測り直しから (また許容外なら中断)
#[tokio::test]
async fn temperature_over_tolerance_interrupts_then_manager_resume_stays_auto() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "体温 一郎").await;
    baseline(t, emp).await;
    const KEY: &[(&str, &str)] = &[("X-Device-Role", "device-tenko-manager")];
    let put = |id: Uuid, h: &'static [(&'static str, &'static str)], body: Value| {
        let app = &app;
        async move {
            send_h(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/medical"),
                t,
                h,
                Some(body),
            )
            .await
            .json()
        }
    };
    let resume = |id: Uuid, h: &'static [(&'static str, &'static str)]| {
        let app = &app;
        async move {
            send_h(
                app,
                "POST",
                &format!("/api/tenko/sessions/{id}/resume"),
                t,
                h,
                Some(json!({ "reason": "通話で確認した", "resumed_by_name": "運行 太郎" })),
            )
            .await
            .json()
        }
    };
    let method = |m: &Value| {
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone(),
        )
    };

    // 体温だけ外れる (37.1。基準 36.5 ±0.5) → 中断し、理由の語つきで知らせる
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    let m = put(id, &[], body).await;
    assert_eq!(
        method(&m),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert_eq!(m["safety_judgment"]["failed_items"], json!(["temperature"]));
    // 企業設定 ① 中断 (既定): 安全判定の不合格 (メール) + 中断 (mail: false) (Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0].0, "safety_judgment_fail");
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[0].1["data"]["failed_items"], json!(["temperature"]));
    assert_eq!(ev[0].1["data"]["employee_name"], "体温 一郎");
    assert_eq!(ev[1].0, "tenko_interrupted");
    assert_eq!(ev[1].1["mail"], json!(false));
    let d = &ev[1].1["data"];
    assert_eq!(
        (
            d["session_id"].clone(),
            d["employee_name"].clone(),
            d["failed_items"].clone(),
            d["reason"].clone()
        ),
        (
            json!(id.to_string()),
            json!("体温 一郎"),
            json!(["temperature"]),
            json!("体温が平時の値の許容幅を超えている")
        )
    );

    // 運行管理者の再開 → 親は中断のまま (遠隔点呼へは切り替えない)。子は体温・血圧の測り直しから
    let r = resume(id, KEY).await;
    assert_eq!(
        method(&r),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert_eq!(r["escalated_to_remote_at"], Value::Null);
    assert_eq!(r["resumed_by_name"], "運行 太郎");
    assert_eq!(
        resume_events(id).await,
        vec![manager_event(
            "通話で確認した",
            None,
            "運行 太郎",
            "medical_pending"
        )]
    );
    assert!(events(&app).is_empty());
    let c = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/self-resume"),
        t,
        Some(json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await
    .json();
    assert_eq!(
        method(&c),
        (json!("medical_pending"), json!("自動点呼"), Value::Null)
    );
    let child: Uuid = c["id"].as_str().unwrap().parse().unwrap();
    // 測り直しでまた許容外なら、子がまた中断する (体温・血圧を除かない。ユーザー決定 2026-12-15)
    let m = put(
        child,
        &[],
        json!({ "temperature": 37.2, "systolic": 120, "diastolic": 80 }),
    )
    .await;
    assert_eq!(
        (method(&m), m["safety_judgment"]["failed_items"].clone()),
        (
            (json!("interrupted"), json!("自動点呼"), Value::Null),
            json!(["temperature"])
        )
    );
    assert_eq!(events(&app)[1].0, "tenko_interrupted");
    // 測り直して平時の範囲なら自己申告の段へ (安全判定も通る)
    let r = resume(child, KEY).await;
    assert_eq!(r["status"], "interrupted");
    let c2 = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{child}/self-resume"),
        t,
        Some(json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" } })),
    )
    .await
    .json();
    let grandchild: Uuid = c2["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(c2["parent_session_id"], json!(child));
    let m = put(
        grandchild,
        &[],
        json!({ "temperature": 36.6, "systolic": 120, "diastolic": 80 }),
    )
    .await;
    assert_eq!(m["status"], "self_declaration_pending");
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{grandchild}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(
        (s["status"].clone(), s["safety_judgment"]["status"].clone()),
        (json!("daily_inspection_pending"), json!("pass"))
    );
    assert!(events(&app).is_empty());

    // 血圧も外れていれば血圧の語 (中断の知らせ)。再開しても切り替えない
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = json!({ "temperature": 37.1, "systolic": 140, "diastolic": 80 });
    assert_eq!(put(id, &[], body).await["status"], "interrupted");
    let ev = events(&app);
    assert_eq!(
        (ev.len(), ev[1].1["data"]["reason"].clone()),
        (2, json!("血圧が平時の値の許容幅を超えている"))
    );
    assert_eq!(
        method(&resume(id, KEY).await),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert!(events(&app).is_empty());

    // 開発用の端末でも中断するが、webhook は渡さない
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("is_dev", "true")],
    )
    .await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    assert_eq!(
        put(id, &[("X-Device-Dev", "1")], body).await["status"],
        "interrupted"
    );
    const DEV_KEY: &[(&str, &str)] = &[
        ("X-Device-Role", "device-tenko-manager"),
        ("X-Device-Dev", "1"),
    ];
    assert_eq!(
        method(&resume(id, DEV_KEY).await),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert!(events(&app).is_empty());

    // 測定台の血圧が無く体温が平時の範囲なら今どおり遠隔点呼へ切り替え、知らせない
    let bare = employee(t, "体温 二郎").await;
    baseline(t, bare).await;
    let id = sess(t, bare, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = put(id, &[], json!({ "temperature": 36.5 })).await;
    assert_eq!(
        method(&m),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("測定台の血圧が無い (または有効時間を過ぎた)")
        )
    );
    assert!(events(&app).is_empty());
    // 測定台の血圧が無くても体温が外れていれば中断を先にする
    let id = sess(t, bare, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = put(id, &[], json!({ "temperature": 37.1 })).await;
    assert_eq!(
        method(&m),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert_eq!(events(&app).len(), 2);
}

/// 体温・血圧の許容外で中断した自動点呼でキオスクの「遠隔点呼へ移行」(`PUT …/escalate-remote`) を押すと、同じ transaction で
/// 自己申告の段へ戻して遠隔点呼へ切り替え (理由は本文でなく中断の理由の語)、`tenko_escalated` を渡し、再開の記録に 1 行
/// (kind `self`・本人確認なし)。切り替えた後は体温・血圧で中断しない。体温・血圧以外の理由の中断は今どおり (段は動かさない)。
/// 別のテナントの点呼は 404
#[tokio::test]
async fn vitals_interrupt_driver_escalates_remote() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;
    let emp = employee(t, "移行 一郎").await;
    baseline(t, emp).await;
    let medical = |id: Uuid, body: Value| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/medical"),
                t,
                Some(body),
            )
            .await
            .json()
        }
    };
    let declare = |id: Uuid, fatigue: bool| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/self-declaration"),
                t,
                Some(json!({ "illness": false, "fatigue": fatigue, "sleep_deprivation": false })),
            )
            .await
            .json()
        }
    };
    let escalate = |tenant: Uuid, id: Uuid| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/escalate-remote"),
                tenant,
                Some(json!({ "reason": "遠隔点呼へ移行" })),
            )
            .await
        }
    };
    let method = |m: &Value| {
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone(),
        )
    };
    let driver_event: ResumeEvent = (
        "self".to_owned(),
        Some("乗務員が遠隔点呼へ移行を選択".to_owned()),
        None,
        Some("乗務員 (遠隔点呼へ移行を選択)".to_owned()),
        None,
        "self_declaration_pending".to_owned(),
        false,
    );

    // 体温だけ外れて中断 → 遠隔点呼へ移行
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    assert_eq!(medical(id, body).await["status"], "interrupted");
    events(&app);
    // 別のテナントからは見えない (段も変えない)
    assert_eq!(escalate(other, id).await.status, 404);
    assert_eq!(session_status(id).await, "interrupted");
    let r = escalate(t, id).await;
    assert_eq!(r.status, 200);
    let r = r.json();
    assert_eq!(
        method(&r),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("体温が平時の値の許容幅を超えている")
        )
    );
    assert!(r["escalated_to_remote_at"].is_string());
    // 運行管理者の再開の列は書かない
    assert_eq!(r["resumed_by_name"], Value::Null);
    assert_eq!(resume_events(id).await, vec![driver_event.clone()]);
    let ev = events(&app);
    assert_eq!(
        (
            ev.len(),
            ev[0].0.as_str(),
            ev[0].1["data"]["reason"].clone(),
            ev[0].1["data"]["temperature"].clone()
        ),
        (
            1,
            "tenko_escalated",
            json!("体温が平時の値の許容幅を超えている"),
            json!(37.1)
        )
    );
    // 切り替えた後の安全判定は体温では中断しない
    let s = declare(id, false).await;
    assert_eq!(
        (s["status"].clone(), s["safety_judgment"]["status"].clone()),
        (json!("daily_inspection_pending"), json!("pass"))
    );
    // 遠隔点呼になったので二度は当たらない (今どおり自動点呼でなければ 400)
    assert_eq!(escalate(t, id).await.status, 400);

    // 血圧も外れていれば血圧の語
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = json!({ "temperature": 37.1, "systolic": 140, "diastolic": 80 });
    assert_eq!(medical(id, body).await["status"], "interrupted");
    events(&app);
    assert_eq!(
        method(&escalate(t, id).await.json()),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("血圧が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(resume_events(id).await, vec![driver_event]);
    assert_eq!(events(&app).len(), 1);

    // 申告 (疲労) で中断した自動点呼は今どおり: 遠隔点呼の印は付くが中断のまま、再開の記録も知らせも無い
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "self_declaration_pending",
        &[
            ("temperature", "36.5"),
            ("systolic", "120"),
            ("diastolic", "80"),
        ],
    )
    .await;
    assert_eq!(declare(id, true).await["status"], "interrupted");
    events(&app);
    let r = escalate(t, id).await;
    assert_eq!(r.status, 200);
    assert_eq!(
        method(&r.json()),
        (
            json!("interrupted"),
            json!("遠隔点呼"),
            json!("遠隔点呼へ移行")
        )
    );
    assert!(resume_events(id).await.is_empty());
    assert!(events(&app).is_empty());
}

/// 企業設定 `tenko_settings.vitals_out_of_range_action` が `auto_remote` のテナントは、体温・血圧が許容幅外の自動点呼を
/// 中断せず、医療の段でそのまま遠隔点呼へ切り替えて `tenko_escalated` を渡す (両方外れていれば血圧の語)。平時の範囲なら今どおり。
/// 行が無い・`interrupt` のテナントは中断
#[tokio::test]
async fn vitals_auto_remote_option_escalates_at_medical() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "直行 一郎").await;
    baseline(t, emp).await;
    let set = |action: &'static str| async move {
        set_vitals_action(t, action).await;
    };
    let medical = |id: Uuid, body: Value| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/medical"),
                t,
                Some(body),
            )
            .await
            .json()
        }
    };
    let method = |m: &Value| {
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone(),
        )
    };
    let new_session = || sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]);

    // 行が無いテナントは中断 (既定 interrupt)
    let id = new_session().await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    assert_eq!(medical(id, body).await["status"], "interrupted");
    events(&app);

    set("auto_remote").await;
    // 体温だけ外れる → 中断せず遠隔点呼へ (体温の語)
    let id = new_session().await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    let m = medical(id, body).await;
    assert_eq!(
        method(&m),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("体温が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(m["interrupted_at"], Value::Null);
    assert!(m["escalated_to_remote_at"].is_string());
    assert!(records(id).await.is_empty());
    // 企業設定 ② 自動で遠隔: tenko_escalated (メール) + 安全判定の不合格 (mail: false) (Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(
        (
            ev.len(),
            ev[0].0.as_str(),
            ev[0].1["data"]["reason"].clone()
        ),
        (
            2,
            "tenko_escalated",
            json!("体温が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[1].0, "safety_judgment_fail");
    assert_eq!(ev[1].1["mail"], json!(false));
    assert_eq!(ev[1].1["data"]["failed_items"], json!(["temperature"]));
    assert_eq!(ev[1].1["data"]["session_id"], json!(id));
    // 切り替えた後の安全判定は体温では中断しない
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(s["status"], "daily_inspection_pending");

    // 両方外れていれば血圧の語
    let id = new_session().await;
    let body = json!({ "temperature": 37.1, "systolic": 140, "diastolic": 80 });
    assert_eq!(
        method(&medical(id, body).await),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            json!("血圧が平時の値の許容幅を超えている")
        )
    );
    let ev = events(&app);
    assert_eq!(ev.len(), 2);
    let items = ev[1].1["data"]["failed_items"].as_array().unwrap().clone();
    assert!(
        items.contains(&json!("temperature")) && items.contains(&json!("systolic")),
        "{items:?}"
    );

    // 平時の範囲なら今どおり自動点呼のまま
    let id = new_session().await;
    let body = json!({ "temperature": 36.5, "systolic": 120, "diastolic": 80 });
    assert_eq!(
        method(&medical(id, body).await),
        (
            json!("self_declaration_pending"),
            json!("自動点呼"),
            Value::Null
        )
    );
    assert!(events(&app).is_empty());

    // interrupt に戻せば中断
    set("interrupt").await;
    let id = new_session().await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    assert_eq!(medical(id, body).await["status"], "interrupted");
}

/// 企業設定 `tenko_settings.vitals_out_of_range_action` を入れる (行が無ければ作る)
async fn set_vitals_action(t: Uuid, action: &str) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.tenko_settings (tenant_id, vitals_out_of_range_action) VALUES ($1, $2) \
             ON CONFLICT (tenant_id) DO UPDATE SET vitals_out_of_range_action = EXCLUDED.vitals_out_of_range_action",
            &[&t, &action],
        )
        .await
        .unwrap();
}

/// 企業設定が `cancel` のテナントも、サーバーでは `interrupt` と同じ中断 (自動点呼のまま `interrupted`・記録なしで
/// `tenko_interrupted` に理由の語)。別の中止の流れは作らない (違いは中断で終了の印 [`vitals_cancel_option_closes_at_interrupt`] と画面)
#[tokio::test]
async fn vitals_cancel_option_interrupts_like_interrupt() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "中止 一郎").await;
    baseline(t, emp).await;
    set_vitals_action(t, "cancel").await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m: Value = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 })),
    )
    .await
    .json();
    assert_eq!(
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone()
        ),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert!(m["interrupted_at"].is_string());
    assert_eq!(m["escalated_to_remote_at"], Value::Null);
    // 企業設定 ③ 中止: 安全判定の不合格 (メール) + そのとき出る中断は mail: false (Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(
        (
            ev.len(),
            ev[1].0.as_str(),
            ev[1].1["data"]["reason"].clone()
        ),
        (
            2,
            "tenko_interrupted",
            json!("体温が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(ev[1].1["mail"], json!(false));
    assert_eq!(ev[0].0, "safety_judgment_fail");
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[0].1["data"]["failed_items"], json!(["temperature"]));
}

/// 企業設定 ③ 中止で自動で終えるときの理由・代替措置の文 (alc-migrations 265。NULL は既定文)
async fn set_vitals_cancel_texts(t: Uuid, reason: Option<&str>, alternative: Option<&str>) {
    admin()
        .await
        .execute(
            "UPDATE alc_api.tenko_settings SET vitals_cancel_reason = $2, vitals_cancel_alternative_measure = $3 \
             WHERE tenant_id = $1",
            &[&t, &reason, &alternative],
        )
        .await
        .unwrap();
}

/// 企業設定が `cancel` (③ 中止) のテナントの許容幅外は、中断と同時に「中断で終了」(alc-migrations 262) も入る
/// (運行管理者の確認待ちの枠に出さない)。業務前 二十 タの理由・代替措置は企業設定の文 (空なら既定文。理由には外れた項目の語)、
/// 終了者は点呼の責任者 (予定の無い点呼で責任者が NULL なら NULL)。点呼の記録 (中断で閉じた 1 行) の record_data にも入る。
/// 既定の `interrupt` は入らない (運行管理者の確認待ち)
#[tokio::test]
async fn vitals_cancel_option_closes_at_interrupt() {
    let app = app().await;
    let default_reason =
        "体温・血圧が平時の値から外れたため自動で中止 (体温が平時の値の許容幅を超えている)";
    let default_alt = "点呼を中止。必要な場合は新規に点呼を行う";
    // (動き, 企業設定の文, 責任者, 期待する (理由, 代替措置, 終了者))
    let cases = [
        (
            "cancel",
            None,
            Some("'責任 一郎'"),
            json!([default_reason, default_alt, "責任 一郎"]),
        ),
        (
            "cancel",
            Some(("会社の中止の理由", "会社の代替措置")),
            Some("'責任 一郎'"),
            json!(["会社の中止の理由", "会社の代替措置", "責任 一郎"]),
        ),
        // 空白だけの設定は既定文、責任者の無い点呼は終了者 NULL
        (
            "cancel",
            Some(("  ", "")),
            None,
            json!([default_reason, default_alt, null]),
        ),
        (
            "interrupt",
            None,
            Some("'責任 一郎'"),
            json!([null, null, null]),
        ),
    ];
    for (action, texts, manager, want) in cases {
        let t = tenant().await;
        let emp = employee(t, "中止 二郎").await;
        baseline(t, emp).await;
        set_vitals_action(t, action).await;
        if let Some((r, a)) = texts {
            set_vitals_cancel_texts(t, Some(r), Some(a)).await;
        }
        let closed = action == "cancel";
        let extra: Vec<(&str, &str)> = manager
            .map(|m| ("responsible_manager_name", m))
            .into_iter()
            .collect();
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "medical_pending",
            &extra,
        )
        .await;
        let m: Value = send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{id}/medical"),
            t,
            Some(json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 })),
        )
        .await
        .json();
        let tata = |j: &Value| {
            json!([
                j["interrupt_close_reason"],
                j["alternative_measure"],
                j["interrupt_closed_by_name"]
            ])
        };
        assert_eq!(m["status"], "interrupted", "{action}");
        assert_eq!(m["interrupt_closed_at"].is_string(), closed, "{action}");
        assert_eq!(m["interrupt_closed_by_user_id"], Value::Null, "{action}");
        assert_eq!(tata(&m), want, "{action} {texts:?}");
        // 点呼の記録 (中断で閉じた記録) にも同じ値が入る
        let recs = records(id).await;
        assert_eq!(recs.len(), 1, "{action}");
        assert_eq!(
            recs[0].2["interrupt_closed_at"].is_string(),
            closed,
            "{action}"
        );
        assert_eq!(tata(&recs[0].2), want, "{action} {texts:?}");
        // 終えた中断はもう終えられない (既定の中断は運行管理者が終えられる)
        let c = send_h(
            &app,
            "POST",
            &format!("/api/tenko/sessions/{id}/close-interrupted"),
            t,
            &admin_headers(),
            Some(close_body()),
        )
        .await;
        assert_eq!(c.status, if closed { 400 } else { 200 }, "{action}");
    }
}

/// 自己申告の段の安全判定 (中断で終了にしない判定: pass も申告の NG の中断も) は、中断で終了の 3 列 (理由・代替措置・終了者)
/// を変えない (責任者が居ても終了者に写さない)
#[tokio::test]
async fn safety_judgment_keeps_close_columns() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "判定 一郎").await;
    let keep = [
        ("responsible_manager_name", "'責任 一郎'"),
        ("interrupt_close_reason", "'前の理由'"),
        ("alternative_measure", "'前の措置'"),
        ("interrupt_closed_by_name", "'前の人'"),
    ];
    for (illness, status) in [(false, "daily_inspection_pending"), (true, "interrupted")] {
        let id = sess(
            t,
            emp,
            "pre_operation",
            "自動点呼",
            "self_declaration_pending",
            &keep,
        )
        .await;
        let s: Value = send(
            &app,
            "PUT",
            &format!("/api/tenko/sessions/{id}/self-declaration"),
            t,
            Some(json!({ "illness": illness, "fatigue": false, "sleep_deprivation": false })),
        )
        .await
        .json();
        assert_eq!(
            (
                s["status"].clone(),
                s["interrupt_closed_at"].clone(),
                s["interrupt_close_reason"].clone(),
                s["alternative_measure"].clone(),
                s["interrupt_closed_by_name"].clone(),
            ),
            (
                json!(status),
                Value::Null,
                json!("前の理由"),
                json!("前の措置"),
                json!("前の人")
            ),
            "{illness}"
        );
    }
    events(&app);
}

/// 許容外で中断した点呼は運転者の自己再開 (`self-resume`) では続けられず (運行管理者の再開が先: `manager_resume_required`)、
/// 切り替えもしない。申告で中断した自動点呼を運行管理者が再開しても切り替えない (親は中断のまま、子は自己申告から)
#[tokio::test]
async fn vitals_interrupt_not_escalated_by_self_resume() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "自己 一郎").await;
    baseline(t, emp).await;
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let m = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(json!({ "temperature": 37.5, "systolic": 120, "diastolic": 80 })),
    )
    .await
    .json();
    assert_eq!(m["status"], "interrupted");
    events(&app);
    let r = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/self-resume"),
        t,
        Some(
            json!({ "reason": "自分で再開", "identity": { "employee_id": emp, "method": "vein" } }),
        ),
    )
    .await;
    assert_eq!(
        (r.status, r.json()["error"].clone()),
        (400, json!("manager_resume_required"))
    );
    let row = admin()
        .await
        .query_one(
            "SELECT status, tenko_method, remote_escalation_reason, escalated_to_remote_at IS NULL \
             FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(
        (
            row.get::<_, String>(0),
            row.get::<_, String>(1),
            row.get::<_, Option<String>>(2),
            row.get::<_, bool>(3)
        ),
        ("interrupted".to_owned(), "自動点呼".to_owned(), None, true)
    );
    assert!(resume_events(id).await.is_empty());
    assert!(events(&app).is_empty());

    // 申告 (疲労) で中断した自動点呼は、運行管理者が再開しても自動点呼のまま (子は自己申告から)
    let id = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "self_declaration_pending",
        &[
            ("temperature", "36.5"),
            ("systolic", "120"),
            ("diastolic", "80"),
            ("medical_measured_at", "'2026-10-22T21:50:00Z'"),
        ],
    )
    .await;
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": true, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(s["status"], "interrupted");
    events(&app);
    let r = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{id}/resume"),
        t,
        &[("X-Device-Role", "device-tenko-manager")],
        Some(json!({ "reason": "確認", "resumed_by_name": "運行 太郎" })),
    )
    .await
    .json();
    assert_eq!(
        (
            r["status"].clone(),
            r["tenko_method"].clone(),
            r["remote_escalation_reason"].clone()
        ),
        (json!("interrupted"), json!("自動点呼"), Value::Null)
    );
    assert_eq!(resume_events(id).await[0].5, "self_declaration_pending");
    assert!(events(&app).is_empty());
}

/// 体温・血圧の許容外で中断し、再開で遠隔点呼へ切り替えた点呼は、安全判定で体温・血圧を理由に中断しない (差は残す)。
/// 疾病・疲労・睡眠不足の申告は今どおり中断。測定台の血圧が無くて切り替えた点呼は今どおり体温・血圧でも中断
#[tokio::test]
async fn vitals_escalated_session_not_interrupted_by_vitals() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "切替 一郎").await;
    baseline(t, emp).await;
    let declare = |id: Uuid, fatigue: bool| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/self-declaration"),
                t,
                Some(json!({ "illness": false, "fatigue": fatigue, "sleep_deprivation": false })),
            )
            .await
            .json()
        }
    };
    let escalated = |reason: &'static str| async move {
        sess(
            t,
            emp,
            "pre_operation",
            "遠隔点呼",
            "self_declaration_pending",
            &[
                ("systolic", "150"),
                ("diastolic", "80"),
                ("temperature", "37.5"),
                ("remote_escalation_reason", reason),
            ],
        )
        .await
    };
    let judged = |s: &Value| {
        (
            s["status"].clone(),
            s["safety_judgment"]["status"].clone(),
            s["safety_judgment"]["failed_items"].clone(),
        )
    };

    // 血圧・体温の語で切り替えた点呼: 申告が全部 OK なら中断せず日常点検へ (差は残る)
    for reason in [
        "'血圧が平時の値の許容幅を超えている'",
        "'体温が平時の値の許容幅を超えている'",
    ] {
        let s = declare(escalated(reason).await, false).await;
        assert_eq!(
            judged(&s),
            (json!("daily_inspection_pending"), json!("pass"), json!([]))
        );
        assert_eq!(
            s["safety_judgment"]["medical_diffs"]["systolic_diff"],
            json!(30)
        );
        assert_eq!(s["interrupted_at"], Value::Null);
    }
    assert!(events(&app).is_empty());

    // 申告に疲労あり → 今どおり中断 (理由は申告だけ)
    let id = escalated("'血圧が平時の値の許容幅を超えている'").await;
    let s = declare(id, true).await;
    assert_eq!(
        judged(&s),
        (json!("interrupted"), json!("fail"), json!(["fatigue"]))
    );
    assert_eq!(records(id).await.len(), 1);
    let ev = events(&app);
    assert_eq!(
        (ev[0].0.as_str(), ev[0].1["data"]["failed_items"].clone()),
        ("safety_judgment_fail", json!(["fatigue"]))
    );
    assert_eq!(
        (ev[1].0.as_str(), ev[1].1["data"]["failed_items"].clone()),
        ("tenko_interrupted", json!(["fatigue"]))
    );

    // 測定台の血圧が無くて切り替えた点呼は今どおり体温・血圧でも中断
    let s = declare(
        escalated("'測定台の血圧が無い (または有効時間を過ぎた)'").await,
        false,
    )
    .await;
    assert_eq!(
        judged(&s),
        (
            json!("interrupted"),
            json!("fail"),
            json!(["systolic", "temperature"])
        )
    );
}

/// 自動点呼でない点呼 (遠隔点呼で始めた業務前) は `PUT …/medical` で中断・切り替えが起きず、体温が許容外なら安全判定で今どおり中断する
#[tokio::test]
async fn remote_started_session_temperature_off_still_interrupts() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "遠隔 一郎").await;
    baseline(t, emp).await;
    let id = sess(t, emp, "pre_operation", "遠隔点呼", "medical_pending", &[]).await;
    let m = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(json!({ "temperature": 37.5, "systolic": 120, "diastolic": 80 })),
    )
    .await
    .json();
    assert_eq!(
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["remote_escalation_reason"].clone()
        ),
        (
            json!("self_declaration_pending"),
            json!("遠隔点呼"),
            Value::Null
        )
    );
    assert!(events(&app).is_empty());
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(
        (
            s["status"].clone(),
            s["safety_judgment"]["failed_items"].clone()
        ),
        (json!("interrupted"), json!(["temperature"]))
    );
}

/// 予定の消費の状態 (consumed, consumed_by_session_id)
async fn schedule_consumption(sch: Uuid) -> (bool, Option<Uuid>) {
    let row = admin()
        .await
        .query_one(
            "SELECT consumed, consumed_by_session_id FROM alc_api.tenko_schedules WHERE id = $1",
            &[&sch],
        )
        .await
        .unwrap();
    (row.get(0), row.get(1))
}

async fn start_scheduled(app: &App, t: Uuid, sch: Uuid, emp: Uuid) -> Got {
    send(
        app,
        "POST",
        "/api/tenko/sessions/start",
        t,
        Some(json!({ "schedule_id": sch, "employee_id": emp })),
    )
    .await
}

async fn cancel(app: &App, t: Uuid, id: &str, reason: &str) {
    let got = send(
        app,
        "POST",
        &format!("/api/tenko/sessions/{id}/cancel"),
        t,
        Some(json!({ "reason": reason })),
    )
    .await;
    assert_eq!(got.status, 200);
    let s = got.json();
    assert_eq!(
        (s["status"].clone(), s["cancel_reason"].clone()),
        (json!("cancelled"), json!(reason))
    );
}

/// 取り消しの status だけ (断られる側を見る)
async fn cancel_status(app: &App, t: Uuid, id: Uuid, reason: &str) -> u16 {
    send(
        app,
        "POST",
        &format!("/api/tenko/sessions/{id}/cancel"),
        t,
        Some(json!({ "reason": reason })),
    )
    .await
    .status
}

// 乗務員の「最初からやり直す」(alc-app の TenkoKiosk.vue の RESTART_CANCEL_REASON) で取り消した点呼は、予定を未消費に戻し、
// 同じ予定でまた始められる。取り消した点呼の schedule_id は残る
#[tokio::test]
async fn driver_restart_cancel_releases_schedule() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "やり直し 太郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;

    let got = start_scheduled(&app, t, sch, emp).await;
    assert_eq!(got.status, 201);
    let first = got.json()["id"].as_str().unwrap().to_string();
    let first_id: Uuid = first.parse().unwrap();
    assert_eq!(schedule_consumption(sch).await, (true, Some(first_id)));

    cancel(&app, t, &first, "乗務員が最初からやり直した").await;
    assert_eq!(schedule_consumption(sch).await, (false, None));
    // やり直しの取消は Webhook だけ (異常ではないのでメールしない = mail: false。Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].0, "tenko_cancelled");
    assert_eq!(ev[0].1["mail"], json!(false));
    assert_eq!(
        ev[0].1["data"]["cancel_reason"],
        "乗務員が最初からやり直した"
    );
    let kept: Option<Uuid> = admin()
        .await
        .query_one(
            "SELECT schedule_id FROM alc_api.tenko_sessions WHERE id = $1",
            &[&first_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(kept, Some(sch));

    // 同じ予定でやり直せる (新しい点呼が予定を消費する)
    let again = start_scheduled(&app, t, sch, emp).await;
    assert_eq!(again.status, 201);
    let second: Uuid = again.json()["id"].as_str().unwrap().parse().unwrap();
    assert_ne!(second, first_id);
    assert_eq!(schedule_consumption(sch).await, (true, Some(second)));
}

/// 点呼 `from` を中断 → 運行管理者が再開 → キオスクで続きの子を作る。→ 子の id。
/// 子を作ると予定の消費は `from` から子へ付け替わる
async fn resume_into_child(app: &App, t: Uuid, emp: Uuid, sch: Uuid, from: Uuid) -> Uuid {
    let u = |step: &str| format!("/api/tenko/sessions/{from}/{step}");
    let reason = || Some(json!({ "reason": "体調", "resumed_by_name": "運行 太郎" }));
    let i = send_h(app, "POST", &u("interrupt"), t, &admin_headers(), reason()).await;
    assert_eq!(
        (i.status, i.json()["status"].clone()),
        (200, json!("interrupted"))
    );
    let r = send_h(app, "POST", &u("resume"), t, &admin_headers(), reason()).await;
    assert_eq!(
        (r.status, r.json()["status"].clone()),
        (200, json!("interrupted"))
    );
    let body = json!({ "reason": "再開", "identity": { "employee_id": emp, "method": "vein" } });
    let c = send_h(
        app,
        "POST",
        &u("self-resume"),
        t,
        &[("X-Device-Id", "kiosk-1")],
        Some(body),
    )
    .await;
    assert_eq!(c.status, 200);
    let c = c.json();
    assert_eq!(
        (c["parent_session_id"].clone(), c["schedule_id"].clone()),
        (json!(from), json!(sch))
    );
    let child: Uuid = c["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(schedule_consumption(sch).await, (true, Some(child)));
    child
}

/// 予定から始めた点呼 P を中断 → 運行管理者が再開 → キオスクで続きの子 C を作る。→ (P, C)。
/// 子を作ると予定の消費は P から C へ付け替わる
async fn scheduled_parent_and_child(app: &App, t: Uuid, emp: Uuid, sch: Uuid) -> (Uuid, Uuid) {
    let got = start_scheduled(app, t, sch, emp).await;
    assert_eq!(got.status, 201);
    let parent: Uuid = got.json()["id"].as_str().unwrap().parse().unwrap();
    let child = resume_into_child(app, t, emp, sch, parent).await;
    (parent, child)
}

// 中断から再開した子の点呼を「最初からやり直す」で取り消しても、予定を未消費に戻す (子を作るときに予定の消費を
// 子へ付け替えるので、子の id で戻せる)。親の中断の点呼には触らない (中断のまま記録として残る。子のある親は
// 未確認一覧・再開候補から外れる)。同じ予定で新しく始められる
#[tokio::test]
async fn driver_restart_cancel_of_child_releases_schedule() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "やり直し 次郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let (parent, child) = scheduled_parent_and_child(&app, t, emp, sch).await;

    cancel(&app, t, &child.to_string(), "乗務員が最初からやり直した").await;
    assert_eq!(schedule_consumption(sch).await, (false, None));
    assert_eq!(session_status(parent).await, "interrupted");

    let again = start_scheduled(&app, t, sch, emp).await;
    assert_eq!(again.status, 201);
    let next: Uuid = again.json()["id"].as_str().unwrap().parse().unwrap();
    assert!(next != parent && next != child);
    assert_eq!(schedule_consumption(sch).await, (true, Some(next)));
}

// 子のやり直しで戻した予定を新しい点呼 N が消費した後に、中断のまま残っていた親 P (子で続けた親) をやり直しの理由で
// 取り消そうとしても 409 (中断は取り消さない)。親は中断のまま、予定は N の消費のまま
#[tokio::test]
async fn restart_cancel_of_stale_parent_keeps_new_consumer() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "やり直し 三郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let (parent, child) = scheduled_parent_and_child(&app, t, emp, sch).await;

    cancel(&app, t, &child.to_string(), "乗務員が最初からやり直した").await;
    let again = start_scheduled(&app, t, sch, emp).await;
    assert_eq!(again.status, 201);
    let next: Uuid = again.json()["id"].as_str().unwrap().parse().unwrap();

    assert_eq!(
        cancel_status(&app, t, parent, "乗務員が最初からやり直した").await,
        409
    );
    assert_eq!(session_status(parent).await, "interrupted");
    assert_eq!(schedule_consumption(sch).await, (true, Some(next)));
}

// 子が生きている間に、中断のまま残った親をやり直しの理由で取り消そうとしても 409。予定は子の消費のまま
#[tokio::test]
async fn restart_cancel_of_parent_keeps_live_child_consumer() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "やり直し 四郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let (parent, child) = scheduled_parent_and_child(&app, t, emp, sch).await;

    assert_eq!(
        cancel_status(&app, t, parent, "乗務員が最初からやり直した").await,
        409
    );
    assert_eq!(schedule_consumption(sch).await, (true, Some(child)));
}

// 親 → 子 → 孫と続けると予定の消費は孫へ付け替わり、孫のやり直しの取消で未消費に戻る
#[tokio::test]
async fn driver_restart_cancel_of_grandchild_releases_schedule() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "やり直し 五郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let (_parent, child) = scheduled_parent_and_child(&app, t, emp, sch).await;
    let grandchild = resume_into_child(&app, t, emp, sch, child).await;

    cancel(
        &app,
        t,
        &grandchild.to_string(),
        "乗務員が最初からやり直した",
    )
    .await;
    assert_eq!(schedule_consumption(sch).await, (false, None));
    assert_eq!(session_status(child).await, "interrupted");
}

// 同じ予定の開始が重なったとき、後から予定を消費しようとした方は 409 (二重消費しない)。
// 開始が未消費を読んだ後、予定の消費の UPDATE を別の transaction の行ロックで待たせ、その間に消費を確定させる
#[tokio::test]
async fn concurrent_start_on_same_schedule_conflicts() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "二重 六郎").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;

    let mut locker = admin().await;
    let lock = locker.transaction().await.unwrap();
    lock.execute(
        "UPDATE alc_api.tenko_schedules SET consumed = TRUE WHERE id = $1",
        &[&sch],
    )
    .await
    .unwrap();
    let watcher = admin().await;
    let release = async {
        // 開始の予定の消費が行ロックで待つまで待ってから確定させる
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let waiting: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
                     AND query LIKE '%tenko_schedules SET consumed = TRUE%' \
                     AND pid <> pg_backend_pid()",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if waiting > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "開始が予定の消費で待たない"
            );
            tokio::task::yield_now().await;
        }
        lock.commit().await.unwrap();
    };
    let (got, ()) = tokio::join!(start_scheduled(&app, t, sch, emp), release);
    assert_eq!(
        (got.status, got.json()["error"].clone()),
        (409, json!("schedule_already_consumed"))
    );
    // 二重に始まっていない (この点呼の行は作られず、予定は先に消費した側のまま)
    assert_eq!(schedule_consumption(sch).await, (true, None));
    let sessions: i64 = admin()
        .await
        .query_one(
            "SELECT count(*) FROM alc_api.tenko_sessions WHERE schedule_id = $1",
            &[&sch],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(sessions, 0);
}

// やり直し以外の理由の取消は、今までどおり予定を消費したまま (同じ予定ではもう始められない)
#[tokio::test]
async fn other_cancel_keeps_schedule_consumed() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "取消 花子").await;
    bp_history(t, emp, 10).await;
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;

    let got = start_scheduled(&app, t, sch, emp).await;
    assert_eq!(got.status, 201);
    let id = got.json()["id"].as_str().unwrap().to_string();
    let id_uuid: Uuid = id.parse().unwrap();

    cancel(&app, t, &id, "運行管理者がキャンセル").await;
    assert_eq!(schedule_consumption(sch).await, (true, Some(id_uuid)));
    assert_eq!(start_scheduled(&app, t, sch, emp).await.status, 404);
}

/// 点呼通知の 2 種類 (Refs yhonda-ohishi-alc/alc-app#676): 遠隔点呼の着信 `remote_tenko_pending` は遠隔点呼を判定待ちに
/// したときだけ (切り替えた対面点呼・dev の要求では渡さない)。判定の結果 `tenko_judged` は判定前が IT点呼・遠隔点呼の
/// ときだけ、先に閉じた記録への判定 (記録が無くても判定した人の名前つき) でも渡す。400 と通常点呼の判定では渡さない
#[tokio::test]
async fn remote_pending_and_judged_notices() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "通知 三郎").await;
    let judge = manager(t, "manager").await;
    let vehicle = ("vehicle_number", "'品川 100 あ 12-34'");
    let confirm = |id: Uuid| format!("/api/tenko/sessions/{id}/instruction-confirm");
    let u = |id: Uuid| format!("/api/tenko/sessions/{id}/judgment");
    let dev = [("X-Device-Dev", "1")];

    // 切り替えた対面点呼 (通常点呼 + 予定) も判定待ちになるが、遠隔点呼でないので着信は渡さない
    let sch = schedule(t, emp, "pre_operation", Some("安全運転")).await;
    let schedule_id = format!("'{sch}'");
    let switched = sess(
        t,
        emp,
        "pre_operation",
        "通常点呼",
        "instruction_pending",
        &[vehicle, ("schedule_id", &schedule_id)],
    )
    .await;
    let got = send(&app, "PUT", &confirm(switched), t, None).await;
    assert_eq!(
        (got.status, got.json()["status"].clone()),
        (200, json!("judgment_pending"))
    );
    assert!(events(&app).is_empty());

    // dev の要求は遠隔点呼を判定待ちにしても渡さない
    let dev_remote = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "instruction_pending",
        &[vehicle, ("is_dev", "true")],
    )
    .await;
    let got = send_h(&app, "PUT", &confirm(dev_remote), t, &dev, None).await;
    assert_eq!(
        (got.status, got.json()["status"].clone()),
        (200, json!("judgment_pending"))
    );
    assert!(events(&app).is_empty());
    // dev の判定も渡さない
    let mut dev_admin = admin_headers();
    dev_admin.push(("X-Device-Dev", "1"));
    let ok = json!({ "judgment": "ok", "judged_by_employee_id": judge });
    let got = send_h(
        &app,
        "POST",
        &u(dev_remote),
        t,
        &dev_admin,
        Some(ok.clone()),
    )
    .await;
    assert_eq!(got.status, 200);
    assert!(events(&app).is_empty());

    // 押し直し (既に判定待ち) は 400 で渡さない
    let remote = sess(
        t,
        emp,
        "pre_operation",
        "遠隔点呼",
        "instruction_pending",
        &[vehicle],
    )
    .await;
    assert_eq!(
        send(&app, "PUT", &confirm(remote), t, None).await.status,
        200
    );
    assert_eq!(events(&app)[0].0, "remote_tenko_pending");
    assert_eq!(
        send(&app, "PUT", &confirm(remote), t, None).await.status,
        400
    );
    assert!(events(&app).is_empty());

    // 判定の 400 (NG に代替措置が無い) は渡さない
    let ng_without_measure =
        json!({ "judgment": "ng", "judged_by_employee_id": judge, "reason": "体調" });
    let got = send_h(
        &app,
        "POST",
        &u(remote),
        t,
        &admin_headers(),
        Some(ng_without_measure),
    )
    .await;
    assert_eq!(got.status, 400);
    assert!(events(&app).is_empty());

    // 通常点呼の判定は渡さない
    let normal = sess(t, emp, "pre_operation", "通常点呼", "completed", &[]).await;
    let got = send_h(
        &app,
        "POST",
        &u(normal),
        t,
        &admin_headers(),
        Some(ok.clone()),
    )
    .await;
    assert_eq!(got.status, 200);
    assert!(events(&app).is_empty());

    // 先に閉じた IT点呼 (記録なし) への判定も渡す。判定した人の名前は記録が無くても引ける
    let it = sess(t, emp, "pre_operation", "IT点呼", "completed", &[]).await;
    let ng = json!({ "judgment": "ng", "judged_by_employee_id": judge, "reason": " 酒気 ", "method": "in_person", "alternative_measure": "交代" });
    let got = send_h(&app, "POST", &u(it), t, &admin_headers(), Some(ng)).await;
    assert_eq!(got.status, 200);
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    assert_eq!(
        ev[0].1,
        json!({
            "event": "tenko_judged",
            "timestamp": "2026-10-22T22:00:00Z",
            "tenant_id": t,
            "data": {
                "session_id": it,
                "employee_id": emp,
                "employee_name": "通知 三郎",
                "tenko_type": "pre_operation",
                "tenko_method": "IT点呼",
                "judgment": "ng",
                "judged_by_name": "判定 管理者",
                "judgment_method": "in_person",
                "reason": "酒気",
                "alternative_measure": "交代",
            }
        })
    );

    // 乗務員が取り消した遠隔点呼 (記録あり) への後からの判定も渡す
    let cancelled = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let got = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{cancelled}/cancel"),
        t,
        Some(json!({ "reason": "通話に出なかった" })),
    )
    .await;
    assert_eq!(got.status, 200);
    // 取消は tenko_cancelled (メールあり。Refs alc-app#1088)
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].0, "tenko_cancelled");
    assert_eq!(ev[0].1.get("mail"), None);
    assert_eq!(ev[0].1["data"]["cancel_reason"], "通話に出なかった");
    let got = send_h(&app, "POST", &u(cancelled), t, &admin_headers(), Some(ok)).await;
    assert_eq!(got.status, 200);
    let ev = events(&app);
    assert_eq!(ev.len(), 1);
    let d = &ev[0].1["data"];
    assert_eq!(
        (
            ev[0].0.as_str(),
            d["tenko_method"].clone(),
            d["judgment"].clone(),
            d["judged_by_name"].clone(),
            d["reason"].clone(),
            d["alternative_measure"].clone()
        ),
        (
            "tenko_judged",
            json!("遠隔点呼"),
            json!("ok"),
            json!("判定 管理者"),
            Value::Null,
            Value::Null
        )
    );
    assert_logs_clean(&app, &[t.to_string(), judge.to_string()]);
}

/// 自動点呼で測定台の血圧が許容外なら、体温なしでも `PUT …/medical` を受けて企業設定どおり中断・遠隔点呼・中止へ進む
/// (キオスクが赤を出して 10 秒後に送る。体温は測定に NULL。安全判定は血圧で fail)。遠隔点呼へ移ったら自己申告へ進めず
/// 体温・血圧の段へ戻し、遠隔点呼として体温だけを送れば自己申告へ進む (業務前 七。ユーザー決定 2026-12-16。
/// Refs yhonda-ohishi-alc/alc-app#676)
#[tokio::test]
async fn bp_off_without_temperature_goes_by_action() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "無体温 一郎").await;
    baseline(t, emp).await;
    // 基準 120/80 ±10 を超える測定台の血圧
    stand_at(t, emp, 140, 80, "2026-10-22T21:45:00Z").await;
    let put = |id: Uuid, path: &'static str, body: Value| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/{path}"),
                t,
                Some(body),
            )
            .await
            .json()
        }
    };
    let no_temp = || json!({ "medical_manual_input": false });
    let declare = json!({ "illness": false, "fatigue": false, "sleep_deprivation": false });
    let state = |m: &Value| {
        (
            m["status"].clone(),
            m["tenko_method"].clone(),
            m["temperature"].clone(),
        )
    };
    let new_session = || sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]);
    // 遠隔点呼として体温だけを送る → 測定台の血圧を引き直し、許容外の分岐には入らず自己申告へ。申告は血圧では中断しない
    let remeasure = |id: Uuid| {
        let declare = declare.clone();
        async move {
            let m = put(
                id,
                "medical",
                json!({ "temperature": 36.5, "medical_measured_at": "2026-10-22T21:59:00Z" }),
            )
            .await;
            assert_eq!(
                (state(&m), m["systolic"].clone()),
                (
                    (
                        json!("self_declaration_pending"),
                        json!("遠隔点呼"),
                        json!(36.5)
                    ),
                    json!(140)
                )
            );
            let s = put(id, "self-declaration", declare).await;
            assert_eq!(
                (s["status"].clone(), s["safety_judgment"]["status"].clone()),
                (json!("daily_inspection_pending"), json!("pass"))
            );
        }
    };

    // ① 既定 (中断): 体温なしのまま中断。安全判定は血圧の項目で fail (体温を飛ばして pass にならない)
    let id = new_session().await;
    let m = put(id, "medical", no_temp()).await;
    assert_eq!(
        (
            state(&m),
            m["safety_judgment"]["status"].clone(),
            m["safety_judgment"]["failed_items"].clone()
        ),
        (
            (json!("interrupted"), json!("自動点呼"), Value::Null),
            json!("fail"),
            json!(["systolic"])
        )
    );
    assert_eq!(m["interrupt_closed_at"], Value::Null);
    let ev = events(&app);
    assert_eq!(
        (
            ev.len(),
            ev[1].0.as_str(),
            ev[1].1["data"]["reason"].clone()
        ),
        (
            2,
            "tenko_interrupted",
            json!("血圧が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(ev[0].0, "safety_judgment_fail");
    // 運転者の「遠隔点呼へ移行」: 自己申告へ進めず体温・血圧の段へ (遠隔点呼として体温を測る)
    let r = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/escalate-remote"),
        t,
        Some(json!({ "reason": "遠隔点呼へ移行" })),
    )
    .await;
    assert_eq!(r.status, 200);
    let r = r.json();
    assert_eq!(
        (state(&r), r["remote_escalation_reason"].clone()),
        (
            (json!("medical_pending"), json!("遠隔点呼"), Value::Null),
            json!("血圧が平時の値の許容幅を超えている")
        )
    );
    assert_eq!(
        resume_events(id).await.last().map(|e| e.5.clone()),
        Some("medical_pending".to_owned())
    );
    assert_eq!(events(&app)[0].0, "tenko_escalated");
    remeasure(id).await;

    // ② auto_remote: 体温なしのまま遠隔点呼へ直行し、体温・血圧の段に留める
    set_vitals_action(t, "auto_remote").await;
    let id = new_session().await;
    let m = put(id, "medical", no_temp()).await;
    assert_eq!(
        (state(&m), m["remote_escalation_reason"].clone()),
        (
            (json!("medical_pending"), json!("遠隔点呼"), Value::Null),
            json!("血圧が平時の値の許容幅を超えている")
        )
    );
    assert!(m["escalated_to_remote_at"].is_string());
    assert_eq!(m["interrupted_at"], Value::Null);
    let ev = events(&app);
    assert_eq!((ev.len(), ev[0].0.as_str()), (2, "tenko_escalated"));
    assert_eq!(
        (
            ev[1].0.as_str(),
            ev[1].1["mail"].clone(),
            ev[1].1["data"]["failed_items"].clone()
        ),
        ("safety_judgment_fail", json!(false), json!(["systolic"]))
    );
    remeasure(id).await;

    // ③ cancel: 体温なしのまま中断と同時に終了
    set_vitals_action(t, "cancel").await;
    let id = new_session().await;
    let m = put(id, "medical", no_temp()).await;
    assert_eq!(
        (
            state(&m),
            m["safety_judgment"]["failed_items"].clone(),
            m["interrupt_closed_at"].is_string()
        ),
        (
            (json!("interrupted"), json!("自動点呼"), Value::Null),
            json!(["systolic"]),
            true
        )
    );
    assert_eq!(records(id).await.len(), 1);
}

/// 体温なしの `PUT …/medical` を受けるのは自動点呼で血圧が許容外のときだけ (許容内・自動点呼でなければ今どおり
/// `temperature_required` で段も測定も変えない)。体温・血圧の項目を免除する遠隔点呼でも、体温が測定に無いまま
/// 自己申告の判定をせず体温・血圧の段へ戻す (Refs yhonda-ohishi-alc/alc-app#676)
#[tokio::test]
async fn temperature_required_unless_auto_bp_off() {
    let app = app().await;
    let t = tenant().await;
    let medical = |id: Uuid| {
        let app = &app;
        async move {
            let r = send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/medical"),
                t,
                Some(json!({ "medical_manual_input": false })),
            )
            .await;
            (r.status, r.json()["error"].clone())
        }
    };
    let required = (400, json!("temperature_required"));

    // 自動点呼・血圧が許容内 → 400
    let ok = employee(t, "無体温 二郎").await;
    baseline(t, ok).await;
    stand_at(t, ok, 125, 85, "2026-10-22T21:45:00Z").await;
    let id = sess(t, ok, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    assert_eq!(medical(id).await, required);
    assert_eq!(session_status(id).await, "medical_pending");

    // 血圧が許容外でも自動点呼でなければ 400 (遠隔点呼・通常点呼)
    let high = employee(t, "無体温 三郎").await;
    baseline(t, high).await;
    stand_at(t, high, 140, 80, "2026-10-22T21:45:00Z").await;
    for method in ["遠隔点呼", "通常点呼"] {
        let id = sess(t, high, "pre_operation", method, "medical_pending", &[]).await;
        assert_eq!(medical(id).await, required, "{method}");
        assert_eq!(session_status(id).await, "medical_pending", "{method}");
    }

    // 体温が測定に無いまま自己申告の段に居る、許容外で切り替えた遠隔点呼 → 判定せず体温・血圧の段へ戻す
    let id = sess(
        t,
        high,
        "pre_operation",
        "遠隔点呼",
        "self_declaration_pending",
        &[
            ("systolic", "140"),
            ("diastolic", "80"),
            (
                "remote_escalation_reason",
                "'血圧が平時の値の許容幅を超えている'",
            ),
        ],
    )
    .await;
    let s = send(
        &app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/self-declaration"),
        t,
        Some(json!({ "illness": false, "fatigue": false, "sleep_deprivation": false })),
    )
    .await
    .json();
    assert_eq!(
        (
            s["status"].clone(),
            s["self_declaration"].clone(),
            s["safety_judgment"].clone()
        ),
        (json!("medical_pending"), Value::Null, Value::Null)
    );
}

/// 一覧の (id, phase) と total。`q` は `?` の後ろ
async fn listed_phases(app: &App, t: Uuid, q: &str) -> (u16, Vec<(Uuid, String)>, i64) {
    let got = send(app, "GET", &format!("/api/tenko/sessions?{q}"), t, None).await;
    if got.status != 200 {
        return (got.status, Vec::new(), 0);
    }
    let v = got.json();
    let mut rows: Vec<(Uuid, String)> = v["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["id"].as_str().unwrap().parse().unwrap(),
                s["phase"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    rows.sort();
    (got.status, rows, v["total"].as_i64().unwrap())
}

/// 点呼の段階 `phase` (Refs alc-app#676): 一覧の要素と 1 件取得に段階を出し、`?phase=` (カンマ区切り) で絞れる。
/// 中断 (`interrupted`) の 4 つの場合 (中断中・再開済み・子で続けた親・中断で終了) を見分け、優先は D → C → B → A。
/// 一覧の絞り込み (SQL) と応答の段階 (Rust の関数) が全部の段階で一致する。知らない名前は 400
#[tokio::test]
async fn phase_in_list_get_and_filter() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "段階 一郎").await;
    let resumed = ("resumed_by_name", "'運行 太郎'");
    let a = sess(t, emp, "pre_operation", "自動点呼", "interrupted", &[]).await;
    // 子の点呼がまた中断した形 (再開の欄と本人確認の方法を写している) は中断中
    let a2 = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[resumed, ("resume_identity_method", "'vein'")],
    )
    .await;
    let b = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[resumed],
    )
    .await;
    let c = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[resumed],
    )
    .await;
    let link = format!("'{c}'");
    let child = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("parent_session_id", link.as_str())],
    )
    .await;
    // 中断で終了は再開済み・子ありより先
    let d = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "interrupted",
        &[resumed, ("interrupt_closed_at", "NOW()")],
    )
    .await;
    let done = sess(t, emp, "pre_operation", "自動点呼", "completed", &[]).await;
    // 取消で上書きされた本番の行 (cancelled + interrupt_closed_at) は cancelled のまま
    let cancelled = sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "cancelled",
        &[("interrupt_closed_at", "NOW()")],
    )
    .await;
    let pending = sess(t, emp, "pre_operation", "遠隔点呼", "judgment_pending", &[]).await;
    let mut want: Vec<(Uuid, String)> = [
        (a, "interrupted"),
        (a2, "interrupted"),
        (b, "resumed_waiting"),
        (c, "continued"),
        (child, "in_progress"),
        (d, "interrupt_closed"),
        (done, "completed"),
        (cancelled, "cancelled"),
        (pending, "judgment_pending"),
    ]
    .into_iter()
    .map(|(id, p)| (id, p.to_owned()))
    .collect();
    want.sort();

    // 絞らなければ全部 (空の phase も絞らない)
    for q in ["", "phase=", "phase=%20,"] {
        assert_eq!(
            listed_phases(&app, t, q).await,
            (200, want.clone(), 9),
            "{q}"
        );
    }
    // 1 件取得も同じ段階
    for (id, p) in &want {
        let g = send(&app, "GET", &format!("/api/tenko/sessions/{id}"), t, None).await;
        assert_eq!(g.json()["phase"], json!(p));
    }
    // 段階ごとの絞り込みは応答の段階と一致する (SQL と関数が同じ判定)
    for p in [
        "in_progress",
        "judgment_pending",
        "interrupted",
        "resumed_waiting",
        "continued",
        "interrupt_closed",
        "completed",
        "cancelled",
    ] {
        let only: Vec<(Uuid, String)> = want.iter().filter(|(_, w)| w == p).cloned().collect();
        let n = only.len() as i64;
        assert!(n > 0, "{p}");
        assert_eq!(
            listed_phases(&app, t, &format!("phase={p}")).await,
            (200, only, n),
            "{p}"
        );
    }
    // カンマ区切りで複数 (中断中と再開済み = 運行管理者の確認待ちの枠)
    let mut ab: Vec<(Uuid, String)> = want
        .iter()
        .filter(|(_, w)| w == "interrupted" || w == "resumed_waiting")
        .cloned()
        .collect();
    ab.sort();
    assert_eq!(
        listed_phases(&app, t, "phase=interrupted,resumed_waiting").await,
        (200, ab, 3)
    );
    // 他の絞り込みと重ねられる
    assert_eq!(
        listed_phases(
            &app,
            t,
            "status=interrupted&phase=continued,interrupt_closed"
        )
        .await,
        (
            200,
            {
                let mut v = vec![
                    (c, "continued".to_owned()),
                    (d, "interrupt_closed".to_owned()),
                ];
                v.sort();
                v
            },
            2
        )
    );
    // 知らない名前は 400
    assert_eq!(
        listed_phases(&app, t, "phase=interrupted,stopped").await.0,
        400
    );
}

/// 点呼の列 (status・方法・中止理由・中断で終了か)
async fn session_cols(id: Uuid) -> (String, String, Option<String>, bool) {
    let r = admin()
        .await
        .query_one(
            "SELECT status, tenko_method, cancel_reason, interrupt_closed_at IS NOT NULL \
             FROM alc_api.tenko_sessions WHERE id = $1",
            &[&id],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1), r.get(2), r.get(3))
}

/// 体温の許容外で中断した業務前の自動点呼 (段階は中断中。企業設定が `cancel` なら中断で終了)
async fn vitals_interrupted(app: &App, t: Uuid, emp: Uuid) -> Uuid {
    let id = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    let body = json!({ "temperature": 37.1, "systolic": 120, "diastolic": 80 });
    let r = send(
        app,
        "PUT",
        &format!("/api/tenko/sessions/{id}/medical"),
        t,
        Some(body),
    )
    .await
    .json();
    assert_eq!(r["status"], "interrupted");
    id
}

/// 中断の点呼 (段階の A〜D) は取り消せず (409 `session_interrupted`)、遠隔点呼への移行は中断中 (A) だけ受ける
/// (ユーザー決定 2026-12-16。Refs alc-app#676)。断った点呼は status・方法・中断で終了の欄・点呼の記録を変えない。
/// 本番で起きた形 = 企業設定 `cancel` で中断と同時に中断で終了した点呼の取り消しも上書きしない。
/// 口の判定をすり抜ける行 (子がいるのに再開の欄の無い親) も、移行の SQL が生き返らせない (二重の守り)
#[tokio::test]
async fn cancel_and_escalate_refuse_interrupt_phases() {
    let app = app().await;
    let t = tenant().await;
    let emp = employee(t, "段階 二郎").await;
    baseline(t, emp).await;
    let cancel_of = |id: Uuid| {
        let app = &app;
        async move {
            send(
                app,
                "POST",
                &format!("/api/tenko/sessions/{id}/cancel"),
                t,
                Some(json!({ "reason": "取りやめ" })),
            )
            .await
        }
    };
    let escalate_of = |id: Uuid| {
        let app = &app;
        async move {
            send(
                app,
                "PUT",
                &format!("/api/tenko/sessions/{id}/escalate-remote"),
                t,
                Some(json!({ "reason": "遠隔点呼へ移行" })),
            )
            .await
        }
    };
    let set = |id: Uuid, sql: &'static str| async move {
        admin()
            .await
            .execute(
                &format!("UPDATE alc_api.tenko_sessions SET {sql} WHERE id = $1"),
                &[&id],
            )
            .await
            .unwrap();
    };
    let refused = |g: Got| {
        assert_eq!(
            (g.status, g.json()["error"].clone()),
            (409, json!("session_interrupted"))
        );
    };
    let unchanged = (
        "interrupted".to_owned(),
        "自動点呼".to_owned(),
        None::<String>,
        false,
    );

    // A: 中断中。取り消しは 409、移行は通る
    let a = vitals_interrupted(&app, t, emp).await;
    refused(cancel_of(a).await);
    assert_eq!(session_cols(a).await, unchanged);
    let r = escalate_of(a).await;
    assert_eq!(
        (r.status, r.json()["tenko_method"].clone()),
        (200, json!("遠隔点呼"))
    );

    // B: 再開済み (キオスクの続き待ち)
    let b = vitals_interrupted(&app, t, emp).await;
    set(b, "resumed_at = NOW(), resumed_by_name = '運行 太郎'").await;
    refused(cancel_of(b).await);
    refused(escalate_of(b).await);
    assert_eq!(session_cols(b).await, unchanged);
    assert!(resume_events(b).await.is_empty());

    // C: 子の点呼で続けた親
    let c = vitals_interrupted(&app, t, emp).await;
    set(c, "resumed_at = NOW(), resumed_by_name = '運行 太郎'").await;
    let link = format!("'{c}'");
    sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("parent_session_id", link.as_str())],
    )
    .await;
    refused(cancel_of(c).await);
    refused(escalate_of(c).await);
    assert_eq!(session_cols(c).await, unchanged);

    // 二重の守り: 再開の欄が無いのに子がいる親は口の判定では中断中に見えるが、移行の SQL が 0 行で断る
    let c2 = vitals_interrupted(&app, t, emp).await;
    let link2 = format!("'{c2}'");
    sess(
        t,
        emp,
        "pre_operation",
        "自動点呼",
        "medical_pending",
        &[("parent_session_id", link2.as_str())],
    )
    .await;
    refused(escalate_of(c2).await);
    assert_eq!(session_cols(c2).await, unchanged);
    assert!(resume_events(c2).await.is_empty());

    // D: 中断で終了 (運行管理者が close-interrupted で閉じた)
    let d = vitals_interrupted(&app, t, emp).await;
    let closed = send_h(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{d}/close-interrupted"),
        t,
        &admin_headers(),
        Some(close_body()),
    )
    .await;
    assert_eq!(closed.status, 200);
    let recs = records(d).await.len();
    refused(cancel_of(d).await);
    refused(escalate_of(d).await);
    let closed_cols = ("interrupted".to_owned(), "自動点呼".to_owned(), None, true);
    assert_eq!(session_cols(d).await, closed_cols);
    assert_eq!(records(d).await.len(), recs);

    // 本番で起きた形: 企業設定 `cancel` で中断と同時に中断で終了した点呼を取り消しても上書きしない
    let t2 = tenant().await;
    let emp2 = employee(t2, "段階 三郎").await;
    baseline(t2, emp2).await;
    set_vitals_action(t2, "cancel").await;
    let d2 = vitals_interrupted(&app, t2, emp2).await;
    let recs = records(d2).await.len();
    let g = send(
        &app,
        "POST",
        &format!("/api/tenko/sessions/{d2}/cancel"),
        t2,
        Some(json!({ "reason": "乗務員が最初からやり直した" })),
    )
    .await;
    refused(g);
    assert_eq!(session_cols(d2).await, closed_cols);
    assert_eq!(records(d2).await.len(), recs);

    // 進行中の点呼の取り消しは今どおり通る
    let live = sess(t, emp, "pre_operation", "自動点呼", "medical_pending", &[]).await;
    assert_eq!(cancel_of(live).await.status, 200);
    assert_eq!(session_status(live).await, "cancelled");
}
