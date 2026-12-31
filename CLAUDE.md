# alc-measurements-worker

測定の Worker `alc-measurements` (Refs ippoan/alc-app#436、ippoan/rust-alc-api#697)。rust-alc-api の `crates/alc-misc` の
測定の口を移す先で、path・method・JSON の形・status は rust と同じ (運行者端末・管理画面がそのまま使う)。いまの口は
`/api/measurements` の 5 本 (`crates/measurements/src/measurements.rs`): `POST /start`・`PUT /{id}`・`POST`・`GET`・`GET /{id}`、
と顔写真・動画の 2 本 (`files.rs`): `GET /{id}/face-photo`・`GET /{id}/video` (R2 `MEASUREMENTS_R2` から読む。同じ `files.rs` に
業務後の運行報告の音声 `GET /api/tenko/sessions/{id}/report-audio/{kind}` (`vehicle_road`/`driver_alternation`。他は 404) と、
認証の履歴の 1 行の顔写真 `GET /api/auth-log/{vein|face}/{id}/photo` (`vein_match_events`/`face_auth_events` の `photo_url`。他の method は 404。dev の軸では絞らない) もある)、
upload の 3 本 (`upload.rs`): `POST /api/upload/{face-photo,blow-video,report-audio}` (R2 に置く。Refs ippoan/rust-alc-api#680)。
印 `record_as_tenko` 付きの完了の保存は、同じ transaction で点呼セッションと点呼記録を作る (`tenko/normal.rs`。電子車検証の照合は `carins.rs`)。
点呼のセッションの口 `/api/tenko/sessions*` (自動点呼・遠隔点呼の段・判定。`tenko/`) もここ (ippoan/alc-tenko-worker から移した。Refs ippoan/rust-alc-api#680)。
直下 = Worker (wasm 専用)、`crates/measurements/` = 口・SQL。

**呼び手は auth-worker の Service Binding だけ** (auth-worker が JWT を検証し `X-Tenant-ID` を付け直す。この Worker は
認証しない)。auth-worker の振り分け (`ALC_BINDING_ROUTES`) は別の PR。

## コマンド
```bash
bash scripts/check-exposure.sh && bash scripts/check-exposure-test.sh
cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --target wasm32-unknown-unknown --release -- -D warnings
bash scripts/fetch-migrations.sh   # 版は scripts/ALC_MIGRATIONS_REV
MEASUREMENTS_TEST_ADMIN_DATABASE_URL=postgresql://postgres:<pw>@127.0.0.1:<port>/postgres cargo test --workspace
worker-build --release && npx wrangler@4.144.0 deploy --dry-run
```
DB テストは使い捨ての postgres:17 へ。URL が無ければ失敗 (skip しない)。接続ロールは `alc_api_rt`。

## rust と違う振る舞い
- rust に無い口 `POST /api/measurements/alert-test` (アルコール検知メールのテスト送信。`alert::alert_test`)。**この口だけ role を見る**
  (`X-User-Role` から復元した `AuthUser` が admin か、運行管理者席の鍵 (`X-Device-Role: device-tenko-manager`) でなければ 403)。宛先の引きと送信のループは検知と同じ関数 (`alert::recipients`・`alert::deliver`)。
  測定台の血圧の回数の問い合わせ `GET /api/measurements/bp-count?employee_id=` (`bp_limit::bp_count`。rust に無い。静脈認証が通った直後に
  画面が問う): `{"count","limit":2,"validity":"same_day"|"minutes","validity_minutes"(当日中は null),"reached"}`。数え方は保存の 422 (`bp_limit::limit_reached`) と同じ文の後ろ半分
  (`sql::COUNT_TAIL`) を使う。role は見ない (端末の鍵でも通る)。`employee_id` が無い・不正は 400 (本文なし)。
  血圧の日報にも同じ形のテスト送信 `POST /api/measurements/bp-report-test` (`report::bp_report_test`。下の「血圧の通知」)。
- rust に無い点呼の確定の後回し (`deferred.rs`): 完了 PUT に `record_as_tenko` と `defer_tenko: true` が付けば、記録を作らず入力を
  `measurements.tenko_pending` に置く (alc-migrations 180)。確定は `POST /api/measurements/{id}/tenko` (`通常点呼`/`IT点呼`) か、
  定時実行 (`[triggers]` 1 分ごと) の見回りが完了 (`updated_at`) から 2 分後に `通常点呼` で。
  IT点呼 を判定待ちで**新しく**作った保存・確定 (完了の PUT か確定の口) は、commit の後に `PendingFire` で ippoan/alc-tenko-worker へ
  `it_tenko_pending` (乗務員・種別・開始・拠点) を渡す (あちらが notify のグループ「点呼の異常」へメールする。1 件 1 回: 再送・確定済み・
  検知で中止した IT点呼・dev端末では渡さない。`tenko::normal::record_or_existing_session_id` が返す。Refs ippoan/alc-app-s3#352)。見回りの一覧は SECURITY DEFINER の
  `list_pending_tenko` を nil の tenant_tx で引き、1 件ずつその tenant と dev の軸で確定する。
- 顔写真・動画のキーは、保存した URL の中で `/{要求の tenant_id}/` が**最後に**現れる位置から後ろを取り (`files::extract_key`)、
  `{tenant}/{uuid}.jpg`・`{tenant}/blow-video/{uuid}.webm` の形に一致しなければ 500。rust は `{R2_PUBLIC_URL_BASE}/` を剥ぐが、
  その既定値に account ID が入り public repo に書けないため。**別 tenant の写真を指す URL は読めない (rust より厳しい)。**
- upload の 3 口のキー・Content-Type は rust と同じ (`{tenant}/{uuid}.jpg`・`{tenant}/blow-video/{uuid}.webm`・`{tenant}/report-audio/{uuid}.webm`)。
  返す `url` は rust と違い `r2://alc-media/{key}` (`upload::URL_PREFIX`。読み手は上の `extract_key` だけで接頭辞を見ない)。uuid は `gen_random_uuid()`。

- rust に無い列 `measurements.device_id` (alc-migrations 190、TEXT NULL): 行を作る口 (`POST /start`・`POST`) だけが、リクエストヘッダー
  `X-Device-Id` (auth-worker が検証済みの端末 token の sub から付ける。本文からは読まない) を入れる。無ければ NULL、1〜64 字の `[A-Za-z0-9:_-]`
  でなければ NULL にして**測定は作る** (422 にしない。ログ 1 行。alc-vein-worker の `registered_device_id` と同じ規則。`measurements::device_id_from`)。`PUT` は触らない。応答の `device_id` に出る。

- **点呼の方法は開始で明示する。予定の有無から推し量らない** (ユーザー決定 2026-12-16。Refs yhonda-ohishi-alc/alc-app#676。`tenko::flow::start_method`):
  `POST /api/tenko/sessions/start` の本文 `tenko_method` が `自動点呼` なら予定 (`schedule_id`) 必須 (無ければ 409 `schedule_required`)、
  `遠隔点呼` なら予定を結ばない (来たら 400 `schedule_not_allowed_for_remote`。予定の消費も子の付け替えもしない)、無し (古い画面) は予定ありで
  自動点呼・予定なしは 409 `schedule_required` (遠隔点呼にしない)、ほかの値は 400 `invalid_tenko_method`。断るときは DB に触れない
  (本文 `{"error","message"}`)。rust に無い開発用の端末の開始: 予定なしの `自動点呼` で要求が開発用の端末 (`X-Device-Dev: 1`) なら、その場で開発用の予定
  (`is_dev`、運行管理者 `開発用`、業務前の指示 `開発用の点呼 (予定なしで開始)`) を作って消費し、予定ありと同じ自動点呼で始める (`tenko::flow::dev_auto_schedule`)

- 点呼の一覧 `GET /api/tenko/sessions` に rust に無い絞り込み `device_id` (測定の端末)・`office_id` (`tenko_office_devices` でその営業所に
  所属する端末の測定。1 台が複数の営業所に所属できるので IN で見る) と、各要素に `device_id` (測定の端末、無ければ null) を足した
  (`tenko::flow::ListedSession`。1 件取得・各段の応答の `TenkoSession` には足さない。Refs ippoan/alc-app#793)。
- rust に無い口 `GET /api/tenko/device-vehicles` (`tenko::vehicles`。Refs ippoan/alc-app#1191): 端末 (`X-Device-Id`) が所属する点呼の営業所
  (`tenko_office_devices`) の車両の登録番号 `{"registration_numbers": [..]}` (btrim・重複なし・登録番号順。名乗りが無い・不正は DB に触れず空)。
  車両の営業所の解決 (手で選んだ所属 → 無ければ車検証の使用の本拠・使用者の組、空白は無視) は `vehicles::sql::VEHICLE_OFFICES_CTE` の 1 か所で、
  キオスクの候補 `vehicle-candidates` と共有する (`concat!` で組む)。

## アルコール検知メール (`alert.rs`・`src/mail.rs`)
開発用の端末 (`X-Device-Dev: 1`) の検知は別のグループ「アルコール検知 (開発用)」(`ALERT_GROUP_DEV`。alc-notify-worker の `?dev=1` と同じ名前) にだけ送り、
件名の先頭に `【開発用】`。テスト送信も `?dev=1` か開発用の端末の要求なら開発用のグループへ。notify の表の RLS は tenant だけ (dev の軸は無い)。
DB の列 `alcohol_level` が **旧が NULL か 0 以下 → 新が 0 より上** になった保存だけ、テナントの notify グループ「アルコール検知」
(`notify_groups`・`notify_recipient_groups`・`notify_recipients` の既存の表。専用の表は作らない) の使える宛先 (`enabled`・email あり) へ
**1 人 1 通**。PUT は tx の中で旧値を `FOR UPDATE` で読み、判定は UPDATE 後の値で見る (値を送らない PUT は COALESCE で旧値が残る)。
宛先は commit 後の短い tenant_tx で引き (失敗しても保存は残る。`alert::prepare`)、顔写真の R2 読みと送信は**応答を返した後**:
口が `alert::PendingAlert` (Outbox・tenant_id・写真の URL・R2・ログ。DB は持たない) を応答の extension に入れ、`src/lib.rs` の fetch が
取り出して `ctx.wait_until` で `PendingAlert::send` (写真の添付 → `alert::deliver`) を走らせる (応答の本文・ヘッダーは変えない)。
native のテストは `tests/support` の `call_raw` が同じく取り出して await する (`respond_raw` は取り出さずに返す)。テスト送信の口は今も同期で送る。
送信の失敗はログ 1 行だけで応答は変えない・リトライしない。ログにメールアドレス・tenant_id・氏名を出さない (グループ無しだけ別の語)。
送り手は `send_email` の binding `ALERT_EMAIL` (**トップと staging の両方**・`destination_address` は書かない) と変数 `NOTIFY_EMAIL_FROM`。
どちらかが無ければ送らない。

## 血圧の通知 (`bp.rs`・`bp_settings.rs`・`report.rs`・`service.rs`)
**本人への LINE WORKS の宛先と受け取りの設定は専用の表 `bp_notify_settings`** (alc-migrations 186。1 社員 1 行: `lineworks_user_id`・`lineworks_name`・`email`・
`notify_self`・`daily_report`。(tenant, lineworks_user_id) は部分 UNIQUE)。日報メールはこの表を使わない (下)。
- 本人への LINE WORKS: 完了の PUT で systolic が**初めて**入った保存 (旧 systolic が NULL。tx の中で `FOR UPDATE` の旧値と比べる) の後、
  `bp_notify_settings` の `employee_id` = 測定の乗務員・`notify_self`・`lineworks_user_id` あり (`bp::sql::RECIPIENTS`) へ。基準値は
  `employee_health_baselines` (無ければ 120/80 ±10)、外れたら「基準から外れています」を足す。`bp::PendingBp` を応答の extension に入れ、
  `src/lib.rs` が `ctx.wait_until` で送る (アルコール検知メールと同じ形)。dev 端末の要求からも送る (本人宛て)。宛先なし・送信の失敗でも保存は成功。
  送り先は alc-lineworks-worker の Service Binding `ALC_LINEWORKS` (本番 `alc-lineworks`・staging `alc-lineworks-staging`)。ログは固定の語と件数だけ。
- 毎朝 7:00 (日本時間) の日報メール: 本番の cron `0 22 * * *` (`report::DAILY_CRON` と同じ文字列。staging の cron は見回りだけ)。
  テナントを `tenants` から引き、前日 (日本時間 0〜24 時) の一覧を、テナントの notify グループ「血圧の日報」(`report::REPORT_GROUP`。
  nuxt-notify の同名の定数と文字列を合わせる) の使える宛先 (`enabled`・email あり) へ 1 人 1 通。**アルコール検知メールと同じ引き**
  (`alert::recipient_emails`。notify の既存の表 `notify_groups`・`notify_recipient_groups`・`notify_recipients`)。**管理者には自動で送らない**
  (宛先は nuxt-notify の画面で好きなメールアドレスを登録する)。`bp_notify_settings` の `daily_report`・`email` は日報では使わない
  (列は残っているが無視)。宛先が 0 (グループ無しを含む) のテナントは送らない。テナントごとに失敗しても続ける。
- 日報のテスト送信 `POST /api/measurements/bp-report-test` (rust に無い口。**admin だけ**: `X-User-Role` が admin でなければ 403 `forbidden`)。
  リクエストのテナントの「血圧の日報」グループのメンバーへ、**前日の実際の日報**を件名に `[テスト] ` を付けて今すぐ送る
  (記録が無ければ「記録はありません」の本文)。本文なし。応答は alert-test と同じ形: 200 `{"sent","failed"}`・送り手が無い 503 `mail_unavailable`・
  宛先が 0 (グループ無しを含む) 409 `no_recipients`・引きの失敗 500 (本文なし)。「今」は `AppState.now` (Worker では `Date.now()`、テストでは固定)。
- 設定の口 (`bp_settings.rs`。管理画面 alc-app が呼ぶ。**4 口とも admin だけ**: `X-User-Role` が admin でなければ 403 `forbidden`。`alert::is_admin` と同じ):
  `GET /api/bp-notify/settings` (削除済みでない全社員を社員コード順に、設定を LEFT JOIN)・`PUT /api/bp-notify/settings/{employee_id}`
  (来ていない欄はそのまま・`null` は空・同じ lineworks_user_id が他の社員に在れば 409 `lineworks_user_taken`・社員が居なければ 404・email 不正は 400)・
  `GET /api/bp-notify/lineworks-users` (Service Binding の `GET /api/internal/lineworks/users`。取れなければ 502、binding 無しは 503 `lineworks_unavailable`)・
  `POST /api/bp-notify/link-by-name` (`{dry_run}` 省略で true。LINE WORKS のメンバー全体と、lineworks_user_id が無い社員を空白 (半角・全角) を除いた氏名で比べ、
  一致がちょうど 1 人で他の社員に結び付いていなければ候補 (`bp_settings::plan`)。確定は 1 transaction、先を越されたら何も書かず 409)。
  `Service` trait は `post` と `get` (応答は status と本文)。**メンバー一覧の await は tenant_tx の外**。ログに氏名・LINE WORKS の id・メールを出さない。

## 規範
- 公開範囲を弱めない: 本番・staging とも Service Binding だけ (どの env も `workers_dev`/`preview_urls` = false、route 無し)。
  Hyperdrive (`MEASUREMENTS_HYPERDRIVE`) は本番だけ。R2 `MEASUREMENTS_R2` は本番 `alc-face-photos`・staging `alc-face-photos-staging`
  (staging が本番 bucket を指さない。R2 の await は tenant_tx の中に入れない)。`wrangler.toml` の表の順を変えない (新しい表は `[build]` より後)。
- **ログ・エラー応答は固定の語だけ。** エラーの文 (`{e}`)・tenant_id などの識別子・入力値 (車検証の番号など) を出さない。
  DB の失敗は `measurements: <段> failed: db (<kind>)` (kind は SQLSTATE か固定の label)。応答の本文は rust と同じく空。
- role は見ない (rust も `X-Tenant-ID` だけ。例外はテスト送信の 2 口 (alert-test・bp-report-test) と血圧の通知の設定の 4 口、点呼の再開・判定)。dev端末の印 `X-Device-Dev: 1` は rust と同じく `app.device_dev` に通す
  (`set_device_dev`。tenant_tx の最初の文。列 `is_dev` の既定値と RLS が dev の行を分ける。alc-migrations 153)。
  印は kit の `require_tenant_header` が書く `DeviceDevSlot` から読む (ヘッダを口で読み直さない)。
  **dev 端末の印を tenant_tx の中で立てている。kit に口ができたら置き換える。**
- DB は `PgClient::tenant_tx` + `query_typed` 系だけ。名前付き prepared statement 禁止。Row を tx の外へ出さない。
  WHERE に tenant_id も明示する。列は `SELECT *` にせず、行型の欄の順に並べる (`MEASUREMENT_COLUMNS`・`SESSION_COLUMNS`。位置で読む)。
- **点呼セッション・点呼記録を書く worker はここだけ** (Refs ippoan/rust-alc-api#680。`/api/tenko/sessions*` は ippoan/alc-tenko-worker から移した)。
  規則 (`TenkoSession`・`SESSION_COLUMNS`・`status_for_result`・`record_payload`・`write_record`・`in_savepoint`) は `tenko/record.rs` の 1 か所。
  アルコールの閉じ方 (`status_for_result(result, value)`) は rust より厳しい: `fail`/`over` に加え、`pass`/`normal` でも値が 0 より上なら中止 (中止理由「アルコール検知」。
  自動・遠隔・通常・IT点呼、業務前・業務後とも)。値の判定は `tenko::record::alcohol_detected` (`> 0.0`、NaN は検知にしない。検知メールの `alert::should_alert` もこれを使う)。値が 0 より上なのに機器が `normal` / `pass` と返した測定は、保存 (`POST`・`PUT`) の同じ transaction で行の `result` を `over` / `fail` に書き換え (`tenko::record::detected_result`。保存後の行の値で見る)、点呼の記録・段・webhook はそれを写す (値 > 0 を normal / pass で残さない。ログ 1 行は元と先の判定だけ)。ハブの生の受信・書き込み済みの記録は直さない。
  通常点呼・IT点呼 = `tenko/normal.rs`、自動点呼・遠隔点呼の段 = `tenko/flow.rs`、アルコールの段 = `tenko/alcohol.rs`、判定 = `tenko/judgment.rs`。
  record_data・record_hash の作り方を変えない。serde_json に `preserve_order` を付けない (record_data の key の順 = hash が変わる)。
- 自己点検表の不足 (alc-migrations 204): 点呼セッションに `vehicle_number`・`vehicle_number_source` (carins/schedule/manual)・`resumed_by_name`・
  `alternative_measure` (record_data にも入る)。`PUT /api/tenko/sessions/{id}/vehicle` (車検証の管理番号が car_inspection に一致すれば登録番号
  `CarNo` = carins、無ければ入力値で予定と同じなら schedule・違えば manual、どちらも無ければ 400。`carins.rs` の `CarinsLookup.car_no` は
  この口だけが使う)。同じ口の本文 `vehicle_number_typed` (任意。乗務員が入力欄に打った値。キオスクは候補の車番で登録しても送る) は trim して列
  `vehicle_number_typed` (alc-migrations 267) に**毎回上書き**で書く (送らない・空白だけの登録は NULL。COALESCE にしない — 記録が最後に登録した車両と
  食い違わないため)。登録の判定には使わない (これだけでは 400)。応答と record_data に出る (tenko-worker の CSV がこの key を読む)。子の点呼は親から写す。
  開始は予定の `vehicle_number` を写す。測定の有効時間は体温と血圧で別 (alc-migrations 222。`tenko::flow::validity`):
  体温は `employee_health_baselines.measurement_validity_minutes` (無ければ 30 分)、血圧は `bp_validity_minutes` (NULL・行なし = **当日中** =
  日本時間の同じ日付。`BpValidity`)。時刻も別: 体温は測定の `medical_measured_at`、点呼に写した血圧は `bp_measured_at` (古い行は NULL で
  `medical_measured_at` に落とす。早い方にまとめない)。`PUT …/medical` は過ぎた体温を 400 `measurement_expired`、子の点呼の作成 (`self-resume`)・携行品(無ければ日常点検)の後の
  アルコールの段の直前は、アルコール未測定で体温か血圧 (それぞれの時刻で) が過ぎていれば `medical_pending` へ戻す。
  測定台の「2 回まで」(`bp_limit::COUNT_TAIL`) も血圧の規則で数える (既定は当日中 = 1 日 2 回まで)。`resume` は
  `resumed_by_name` 必須 (運行管理者の鍵。ログインは省略時に名前、空ならメール — kit の復元は name を空で入れる)。`cancel`・`ng` 判定は `alternative_measure`。
- **遠隔点呼で始めた業務前の指示事項** (alc-migrations 300、Refs ippoan/alc-app#1317): 遠隔点呼は予定を結ばないので、開始で点呼受付の登録
  (書くのは alc-tenko-worker) を `tenko_sessions.instruction` へ写す (`tenko::flow::sql::REMOTE_INSTRUCTION`)。全員に共通の文 `tenko_settings.remote_instruction` →
  乗務員ごとの文 `tenko_employee_instructions` の順に両方。どちらも無ければ既定文 `REMOTE_INSTRUCTION_DEFAULT` (alc-app の `remote-instruction.ts` と同じ文)。
  記録はこの文を使い、後から登録を変えても始まった点呼は変わらない。「1 回だけ」の登録は写した id (`instruction_once_ids`。record_data に入れない) を持ち、
  **完了の記録を書いたとき**に使い終わりにする (中断・取り消し・開発用の端末では使い終わりにしない)。予定のある点呼 (自動点呼・切り替わった遠隔点呼) は
  列が NULL で、今までどおり予定の指示事項。子の点呼は親から写す。
- 点呼の記録は内側の区切り (`SAVEPOINT`。名前は定数) で作る。**段を閉じる口 (指示の確認・運行報告・取り消し・安全判定の中断・
  日常点検 NG) は記録が書けなければ閉じない** (`record::close_with_record`: 更新ごと区切りまで戻し、機器故障
  `measurement_recording_failed` を残して 500 `record_failed`)。判定は記録が書けなければ判定ごと 500。例外はアルコール検知 (測定の保存の中):
  測定と中止は残し、機器故障だけ足す (`record_or_log`)。
- 業務前の指示の確認 (完了・判定待ち) は車両番号が無ければ 400 `vehicle_required` (遠隔点呼も同じ。業務前 二十 ハ・遠隔点呼の記録事項 (3))。
- 業務前の `PUT …/medical` は体温が無ければ 400 `temperature_required` で断る (段も測定も変えない。有効時間の確認より前。体温は毎回測る。
  要件 18。Refs ippoan/alc-app#724)。録画 (`video_url`) は完了の口で見ない (端末に残り、後から届けばよい)。
- 中断の再開は**親に結んだ子の点呼** (alc-migrations 259 `parent_session_id`。`flow.rs` の module doc)。`resume` (運行管理者) は再開の欄 (時刻・理由・氏名) を書くだけで親は `interrupted` のまま (再開済みは 400)。
  `self-resume` (キオスク) は本文の `identity` (`employee_id` と `method` = `vein` / `face`。無ければ 400 `identity_required`、乗務員と違えば 403 `identity_mismatch`。業務前 十三) で、運行管理者が再開した親 (`manager_resumed`。でなければ 400 `manager_resume_required`) 1 件に子を 1 件作り、応答は子 (`ChildSession`)。子は中断した段 (`child_start`。体温・血圧なら測り直し) から始め、前の段は親から写す。親の点呼・測定は変えない。
  再開のたびに `tenko_resume_events` (alc-migrations 255。追記だけ。親に付ける) へ同じ transaction で 1 行 (`sql::INSERT_RESUME_EVENT`。
  kind = `manager`/`self`、`resume_to` は子が始める段 (有効時間切れで `medical_pending` へ戻した後)。書けなければ再開ごと失敗。認定要件 12)。
  `POST …/close-interrupted` (alc-migrations 262) は中断を「中断」のまま確定して運行管理者の確認待ちから外す (status は `interrupted` のまま、
  `interrupt_closed_at`・`_by_user_id`・`_by_name`・`interrupt_close_reason`・`alternative_measure` を書く。本文 `{reason, alternative_measure, closed_by_name}`。業務前 二十 タの記録なので
  理由・代替措置が空なら 400 `reason_and_alternative_required`、氏名 (認可とも `resume` と同じ `manager_name`。席の鍵でも画面が本人確認した名前を送る) が無ければ 400 `closed_by_name_required`。
  再開済み・子あり・終了済み・中断でないは 400 `session_not_closable`。閉じたら `close_with_record` で点呼の記録を 1 行追記 (中断時の行と 2 行。webhook なし)。終了後は `resume`・`self-resume` を受けない。
  企業設定 `cancel` の許容幅外の中断は、中断と同時に中断で終了も入り、同じ UPDATE で理由・代替措置 (企業設定 `vitals_cancel_reason`・`vitals_cancel_alternative_measure`。alc-migrations 265。
  空なら既定文 `vitals_cancel_texts`) と終了者 = 点呼の責任者 (`responsible_manager_name`。自動点呼にも責任者が居る) を書く (record_data にも入る。ユーザー決定 2026-12-16)。
  一覧の要素と `GET /api/tenko/sessions/{id}` は `interrupted_stage` (中断した段 = `child_start` の status。`interrupted` でなければ null) を足す
  (`ListedSession`・`SessionWithStandBp`。`TenkoSession` には足さない = record_data は変わらない。携行品のマスタは要求ごとに 1 回だけ数える)。
  **点呼の段階 `phase`** (`tenko/phase.rs` の `phase` 1 つで決める。Refs yhonda-ohishi-alc/alc-app#676): `in_progress`・`judgment_pending`・`completed`・`cancelled` と、
  `interrupted` の行の 4 つ = `interrupt_closed` (D。`interrupt_closed_at` あり、最優先)・`continued` (C。子の点呼がある)・`resumed_waiting` (B。`manager_resumed`)・`interrupted` (A。それ以外)。
  一覧の要素と 1 件取得に `phase` を足し (`TenkoSession` には足さない)、一覧は `?phase=` (カンマ区切り。知らない名前は 400) で絞る (SQL は `phase::sql::PHASE`。DB テストが関数と一致を見る)。
  `cancel` は中断 (A〜D) を 409 `session_interrupted` (完了・取消済みは 400。IT点呼の判定待ちは、運行管理者 (管理者ログインか運行管理者の鍵。`resume` と同じ見方) なら取り消せ、乗務員の鍵は 400。遠隔点呼の判定待ちは乗務員も取り消せる。切り替えた対面点呼の判定待ちは運行管理者でも 400。Refs ippoan/alc-app#1340)、`escalate-remote` は中断中 (A) だけ受け B〜D は 409 `session_interrupted`。
  `sql::CANCEL`・`REOPEN_FOR_REMOTE` の WHERE にも同じ条件 (二重の守り。移行の 0 行は 409)。`cancelled` の行は `interrupt_closed_at` があっても `cancelled`。
- **中止と取消**: どちらも `cancelled`。`cancel_reason` が「アルコール検知」「日常点検異常」なら中止、ほか (NULL・空文字も) は取消
  (`record::is_withdrawn`・SQL は `record::WITHDRAWN`。alc-app の `isTenkoAborted`・alc-tenko-worker の `ABORT_CANCEL_REASONS` と同じ 2 語)。
  一覧の `judgment_pending=true` は取消を外し、中止は残す。取り消した IT点呼 への判定は 400 (中止・取り消した遠隔点呼への後からの判定は受ける)。
- アルコールの段は測定の保存 (`PUT /measurements/{id}` の `tenko_session_id`) で**測定の行の値から**進める。アルコールの結果を本文で受ける
  段の口 (`PUT …/alcohol`) は消した (足し直さない)。
- 遠隔点呼 (最後の段) と IT点呼 (測定の保存・確定の口) は、完了する結果でも `judgment_pending` (alc-migrations 195) で作り、記録は判定で書く。
- 開始 (`POST /tenko/sessions/start`) は、予定ありの業務前 (自動点呼) で乗務員の血圧の記録 (東京の日付の異なり数、`BP_HISTORY_DAYS_REQUIRED` = 10) が足りないと、予定は消費して**対面点呼 (`通常点呼`) で作る** (`sql::SWITCH_IN_PERSON`。`remote_escalation_reason` = 「血圧の記録が 10 日分に満たない (いま N 日分) ため対面点呼」、状態は `medical_pending`)。dev 端末は切り替えない (キオスクが警告する)。業務後・遠隔点呼 (予定を結ばない) は対象外。
  検知 (中止) は判定を待たずに閉じて記録する。
- 血圧は点呼のキオスクで測らず測定台で測る (業務前 七・八・十)。`PUT …/medical` は本文に血圧が無ければ、乗務員の最新の血圧
  (`sql::LATEST_BP`。測定台の測定) が血圧の有効時間内なら点呼の測定に写し (血圧の時刻は `bp_measured_at`)、差と安全判定に使う。
  無い・過ぎた自動点呼は `ESCALATE` で遠隔点呼として続ける (`STAND_BP_MISSING_REASON`)。dev 端末と自動点呼でない点呼は切り替えない。
  結んだ血圧 (本文の値を含む) か本文の体温が基準値 (`employee_health_baselines`。行が無ければ見ない) の許容幅を超えた自動点呼は、
  企業設定 `tenko_settings.vitals_out_of_range_action` (alc-migrations 260。行なし = `interrupt`。258 の旧列は 261 で消えた) で分かれる。理由の語は `BP_OVER_TOLERANCE_REASON`・
  `TEMPERATURE_OVER_TOLERANCE_REASON` (両方なら血圧の語。`vitals_reason`。キオスクが完全一致で見る。変えない)。判定は `tenko::flow::vitals_off`
  = 安全判定と同じ `vital_diff`、端ちょうどは超えていない。**どちらも dev 端末でも同じ** (デモで基準値を変えて見せる)。
  - `interrupt` (既定) と `cancel`: 医療の段で**中断** (`cancel` もサーバーでは同じ記録で、中断と同時に「中断で終了」(`interrupt_closed_at`) も入る。キオスクは 2 択と再開を出さない) (`interrupt_by_judgment`。安全判定の `failed_items` に体温・血圧の項目、webhook `tenko_interrupted` に `data.reason`)。
    キオスクは「遠隔点呼へ移行」か「中断」を選ぶ。移行は既存の `PUT …/escalate-remote` が受け (`interrupted_for_vitals`。本文の理由は使わず
    中断の理由の語)、同じ transaction で `self_declaration_pending` へ戻して `ESCALATE`・`tenko_escalated`・`tenko_resume_events` に kind `self` の 1 行
    (`escalate_from_vitals_interrupt`)。中断を選べば運行管理者の `resume` の後、自動点呼のままの子の点呼で体温・血圧の測り直しから (また許容外なら中断)。
  - `auto_remote`: 中断せず `ESCALATE` で遠隔点呼へ直行する。
  許容外の切り替えは webhook `tenko_escalated` (`data`: session_id・employee_id・employee_name・tenko_type・
  reason・測った systolic/diastolic/temperature (無ければ省く)・baseline_systolic/diastolic/temperature。受け手は alc-tenko-worker) を渡す
  (測定台の血圧が無い切り替えは渡さない)。許容外の語で遠隔点呼へ切り替えた点呼 (`escalated_for_vitals`) は、
  自己申告の段の安全判定で体温・血圧の項目を除く (`SafetyJudgment::excuse_vitals`。差は残す。申告の NG は今どおり中断。再開の子の点呼は除かない)。
  点呼の一覧の要素と `GET /api/tenko/sessions/{id}` は `bp_measured_at` (写した測定台の血圧の時刻。無ければ null) を常に足す
  (`ListedSession`・`SessionWithStandBp`。`TenkoSession` には足さない = record_data・hash は変わらない)。`GET /api/tenko/sessions/{id}` は業務前の `medical_pending`
  のときだけ、結ぶ予定の血圧 `stand_bp` (`{"systolic","diastolic","pulse"(null 可),"measured_at","over"}` か null。`tenko::flow::stand_bp_preview`。
  `PUT …/medical` と同じ引き) と体温の基準値 `temperature_baseline` (`{"baseline","tolerance"}` か null) を足す。それ以外の status・種類・他の口では欄を出さない (`TenkoSession` には足さない。応答型 `SessionWithStandBp` で包む。Refs ippoan/alc-app#987)。
- 点呼の webhook は送らない: `PendingFire` を応答の extension に入れ、`src/lib.rs` が `wait_until` で alc-tenko-worker の
  `/internal/webhooks/fire` へ渡す (Service Binding `ALC_TENKO`。本番 `alc-tenko`・staging `alc-tenko-staging`)。dev の要求は渡さない。
  点呼通知 (Refs yhonda-ohishi-alc/alc-app#676): 遠隔点呼を指示の確認・運行報告で判定待ちにしたら `remote_tenko_pending` (`it_tenko_pending` と同じ本文。`tenko::normal::pending_event`。切り替えた対面点呼・押し直しの 400 では渡さない)。
  判定前が IT点呼・遠隔点呼の判定 (判定待ちを閉じる・先に閉じた記録への判定の両方。OK も NG も) は `tenko_judged` (`data`: session_id・employee_id・employee_name・tenko_type・tenko_method・judgment・judged_by_name・judgment_method・reason・alternative_measure。`judgment::judged_event`)。
  点呼の出来事の 4 種 (`tenko_completed`・`tenko_cancelled`・`safety_judgment_fail`・`equipment_failure`。Refs ippoan/alc-app#1088) の本文は `tenko/events.rs` の 1 か所で組む。
  1 つの出来事から 2 つのイベントが出るときはメールを出さない方の本文の直下に `"mail": false` (`events::Mail::Off`) を入れ、メールを 1 通にする (Webhook は両方)。
- `coverage_100.toml` の登録を外さない。CI の本数 (lib 86・api_db 16・files_db 22・normal_tenko_db 30・alert_db 33・deferred_tenko_db 14・bp_db 14・report_db 17・bp_settings_db 22・upload_db 2・tenko_flow_db 66) はテストを足したら上げる。
- public repo: ホスト名・account ID・tenant UUID・Hyperdrive の設定の ID・個人情報を書かない。`v*` タグ = 本番 (Tag Release 手動)。
- kit の rev は直下 `Cargo.toml` の 1 か所 (alc-trouble-worker と同じ rev)。
