//! 顔写真・動画の置き場 ([`measurements::files::FileStore`]) の Workers での実装: R2 の binding `MEASUREMENTS_R2`
//! (ippoan/alc-trouble-worker の `src/r2.rs` の型。読むのは顔写真・動画の口、置くのは upload の 3 口、
//! 通話の録画は置く・一覧・読むの 3 つ)。
//!
//! `FileStore` は `Send + Sync` で `Send` な future を返す (axum の state と handler が要求する)。
//! R2 の値と future は JS の値で `Send` でないので、`worker::send` の `SendWrapper`・`SendFuture` で包む
//! (Workers は単一 thread)。
//!
//! エラーは段の名前だけを持つ `StoreError` に落とす。**key とランタイムの生のエラー文はログに出さない。**
//! このファイルは wasm 専用で、CI のテストと coverage の gate の外 (確かめるのは staging の実物)。

use futures_util::future::BoxFuture;
use measurements::files::{FileStore, StoreError, StoredObject};
use worker::send::{SendFuture, SendWrapper};
use worker::{Bucket, HttpMetadata};

/// R2 の bucket (binding `MEASUREMENTS_R2`。本番と staging で別の bucket)
pub struct R2Store(SendWrapper<Bucket>);

impl R2Store {
    pub fn new(bucket: Bucket) -> Self {
        Self(SendWrapper::new(bucket))
    }
}

impl FileStore for R2Store {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, StoreError>> {
        Box::pin(SendFuture::new(async move {
            let object = self.0.get(key).execute().await;
            let object = object
                .map_err(|_| StoreError("get"))?
                .ok_or(StoreError("missing"))?;
            let body = object.body().ok_or(StoreError("get body"))?;
            body.bytes().await.map_err(|_| StoreError("read body"))
        }))
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        content_type: &'a str,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(SendFuture::new(async move {
            let metadata = HttpMetadata {
                content_type: Some(content_type.to_owned()),
                ..Default::default()
            };
            let put = self
                .0
                .put(key, bytes)
                .http_metadata(metadata)
                .execute()
                .await;
            put.map(|_| ()).map_err(|_| StoreError("put"))
        }))
    }

    /// `prefix` の下を cursor で最後まで回す (1 回の list は最大 1000 件)
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<StoredObject>, StoreError>> {
        Box::pin(SendFuture::new(async move {
            let mut out = Vec::new();
            let mut cursor: Option<String> = None;
            loop {
                let mut req = self.0.list().prefix(prefix);
                if let Some(c) = cursor.take() {
                    req = req.cursor(c);
                }
                let page = req.execute().await.map_err(|_| StoreError("list"))?;
                for o in page.objects() {
                    let uploaded =
                        measurements::report::from_millis(o.uploaded().as_millis() as f64)
                            .ok_or(StoreError("list"))?;
                    out.push(StoredObject {
                        key: o.key(),
                        size: o.size(),
                        uploaded,
                    });
                }
                cursor = page.cursor();
                if !page.truncated() || cursor.is_none() {
                    break;
                }
            }
            Ok(out)
        }))
    }
}
