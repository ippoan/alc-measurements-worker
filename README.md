# alc-measurements-worker

アルコール測定 (measurements) の Cloudflare Worker `alc-measurements`。rust-alc-api の `crates/alc-misc` の測定の口から
分割する (Refs ippoan/alc-app#436、ippoan/rust-alc-api#697)。型は ippoan/alc-trouble-worker と同じ。
アルコール検知のメール通知 (ippoan/alc-app#436) はこの Worker に後から足す。

## 口

全部の口が `X-Tenant-ID` を要る (auth-worker が付ける。無い・UUID でない → 401)。path・method・JSON の形・status は
rust-alc-api と同じ。

| path | method | 内容 |
|---|---|---|
| `/api/measurements/start` | POST | `{"employee_id"}` だけで status = `started` の測定を作る (201) |
| `/api/measurements/{id}` | PUT | 来た欄だけ変える (200)。結果・状態・点呼の種別・点呼方法・本人確認の方法・電子車検証の番号の検証と、`record_as_tenko` と `tenko_session_id` の同時指定は 400、無ければ 404、`tenko_session_id` のセッションが合わなければ 409。応答は測定の欄 + `tenko_session_id` (+ `tenko_session`) |
| `/api/measurements` | POST | 完了済みの測定を 1 件作る (201。オフラインの送り直し) |
| `/api/measurements` | GET | 絞り込み (`employee_id`・`result_type`/`result`・`date_from`/`from`・`date_to`/`to`・`status`) と `measured_at` の新しい順のページ (`per_page` 既定 50・上限 100、`page` 既定 1・下限 1)。応答は `{measurements, total, page, per_page}` |
| `/api/measurements/{id}` | GET | 1 件 (無ければ 404) |

| `/api/measurements/{id}/face-photo` | GET | R2 の顔写真 (`image/jpeg`、`Cache-Control: private, max-age=3600`)。測定が無い・URL が NULL は 404、キーを取り出せない・R2 の失敗は 500、R2 の binding が無ければ 503 |
| `/api/measurements/{id}/video` | GET | R2 の動画 (`video/webm`)。上と同じ |
| `/api/upload/face-photo` | POST | multipart の最初の 1 つを R2 の `{tenant}/{uuid}.jpg` に `image/jpeg` で置き、`{url, filename}` を返す。R2 の binding が無ければ 503、multipart が読めない・空は 400、R2 の失敗は 500 |
| `/api/upload/blow-video` | POST | 同じく `{tenant}/blow-video/{uuid}.webm` に `video/webm` |
| `/api/upload/report-audio` | POST | 同じく `{tenant}/report-audio/{uuid}.webm` に `audio/webm` |

キーは保存した URL から要求の `tenant_id` で切り出す (`{tenant}/{uuid}.jpg`・`{tenant}/blow-video/{uuid}.webm`)。rust と違い、別 tenant の URL は読めない (500)。
upload の口が返す `url` は **rust と違い** `r2://alc-media/{key}` (rust は account ID の入った `{R2_PUBLIC_URL_BASE}/{key}`。bucket は公開しておらず、どちらの URL も開いて読むことはない。読み手は上のキーの切り出しだけ)。

**通常点呼の記録**: 保存の本文に `record_as_tenko: true` があり、保存の後の状態が `completed` なら、同じ transaction で
点呼セッションと点呼記録を 1 組作る (rust と同じ)。結果 `fail` / `over` は中止 (中止理由「アルコール検知」)、`pass` / `normal` は完了、
`error` は記録しない。同じ測定・同じ乗務員の同じ測定時刻への再送は 1 組のまま (先勝ち)。電子車検証の番号があれば車検期限を照合して写す
(照合に失敗しても記録は作る)。記録の作成に失敗しても測定の保存は残る (内側の SAVEPOINT だけ戻す)。
PUT は点呼方法 (`通常点呼` / `IT点呼`) と本人確認の方法を受け、応答の `tenko_session_id` に作った (または既に在る) セッションの id を載せる。
POST は点呼方法・本人確認の方法を受けない (通常点呼・記録なし)。

## 点呼のセッション (`/api/tenko/sessions*`。Refs ippoan/rust-alc-api#680)

点呼セッションと点呼記録を書く worker はこの worker だけ (ippoan/alc-tenko-worker の段の口から移した。規則は
`crates/measurements/src/tenko/record.rs` の 1 か所)。path・method・JSON の形・status は alc-tenko-worker の時と同じ。

| path | method | 内容 |
|---|---|---|
| `/api/tenko/sessions` | GET | 一覧 (`employee_id`・`status`・`tenko_type`・`tenko_method`・`judgment_pending`・`date_from`・`date_to`・`page`・`per_page`) |
| `/api/tenko/sessions/{id}` | GET | 1 件 |
| `/api/tenko/sessions/start` | POST | 開始 (201。方法は本文 `tenko_method` で明示し、予定の有無から推し量らない: `自動点呼` は予定必須 (無ければ 409 `schedule_required`)、`遠隔点呼` は予定を結ばない (来たら 400 `schedule_not_allowed_for_remote`)、方法なしは予定ありで自動点呼・予定なしは 409) |
| `/api/tenko/sessions/{id}/{medical,self-declaration,daily-inspection,carrying-items,instruction-confirm,report,escalate-remote}` | PUT | 段 |
| `/api/tenko/sessions/{id}/{cancel,interrupt,resume,self-resume}` | POST | 取消・中断・再開 (管理者)・自己再開。IT点呼 の判定待ちを取り消せるのは運行管理者だけ (乗務員の鍵は 400)。切り替えた対面点呼の判定待ちは誰も取り消せない (400) |
| `/api/tenko/sessions/{id}/judgment` | POST | 運行管理者の判定 |
| `/api/tenko/sessions/{id}/in-person-scope` | GET | 切り替えた対面点呼で、運行管理者 (`judge`) の所属と車両の営業所 (手で選んだ所属、無ければ車検証の使用の本拠・使用者の対応) を照合した対面の範囲 (`same_office` / `other_office` / `unknown`) と車両の所属の出どころ (`vehicle_source`) |
| `/api/tenko/sessions/{id}/vehicle-candidates` | GET | キオスクの車両番号の候補 (`q` = テンキーで打った数字)。営業所への紐づけ (`linked`) と、端末 (`X-Device-Id`) の営業所の車両か (`device_office`) を付ける |
| `/api/tenko/device-vehicles` | GET | 端末 (`X-Device-Id`) が所属する点呼の営業所の車両の登録番号 `{"registration_numbers"}` (営業所の解決は候補と同じ = 手で選んだ所属、無ければ車検証の使用の本拠・使用者の組。前後空白なし・重複なし・登録番号順。端末の名乗りが無ければ空) |

- **アルコールの段は測定の保存で進める**: 完了の `PUT /api/measurements/{id}` に `tenko_session_id` を付けると、同じ transaction で
  本人確認済みのセッションを **測定の行の** 結果・アルコール値・顔写真・測定時刻から進める (検知なら中止で閉じて記録)。
  セッションが無い・乗務員が違う・進められない status は 409 (測定も書かない)。この測定で既に進めたセッション (再送) は進め直さない。
  進めるのに失敗しても測定の保存は残る
- **アルコールの結果を本文で受ける段の口は無い** (旧い `PUT …/alcohol` は消した)
- **遠隔点呼・IT点呼は判定待ち (`judgment_pending`)**: 遠隔点呼は乗務員の側の最後の段 (指示の確認・運行報告)、IT点呼は測定の保存
  (完了する結果) で閉じず、運行管理者の判定で閉じて
  (OK も NG も `completed`) 記録を書く (判定が記録の hash に入る)。記録の後の押し直しは 409 `already_recorded`。
  判定待ちを足す前に閉じた記録の判定は今までどおり列だけ書く (押し直し可)。取り消した IT点呼 への判定は 400
  (検知などの中止には後から付けられる)。一覧の `judgment_pending=true` も取消を外し、中止は残す
- webhook (アルコール検知・運行報告・中断・日常点検 NG) は応答の後に ippoan/alc-tenko-worker の `POST /internal/webhooks/fire` へ
  Service Binding `ALC_TENKO` で渡す (送信・署名・再送はあちら)。dev端末の要求は渡さない

dev端末の要求 (`X-Device-Dev: 1`) の行は dev の行になり、dev の要求からだけ見える (rust と同じ。alc-migrations 153)。

## 構成

- 直下 (`src/`) — Worker 本体 (wasm 専用)。DB への経路 (`src/db.rs`: staging = Workers VPC → PgBouncer、
  本番 = Hyperdrive `MEASUREMENTS_HYPERDRIVE`、ローカル = `DATABASE_URL`) と workers-rs への載せ方
- `crates/measurements/` — 口と SQL (native でもビルドでき、`tests/*_db.rs` が実 DB で通す。点呼のセッションは `tests/tenko_flow_db.rs`)
- `scripts/` — 公開範囲の検査 (`check-exposure.sh` と陰性対照)、migration の取得、coverage の gate

デプロイ: PR → `wrangler deploy --dry-run`、main への merge → staging、タグ `v*` (Tag Release を手動) → 本番。
