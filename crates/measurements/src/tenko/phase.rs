//! 点呼の段階 (phase。Refs yhonda-ohishi-alc/alc-app#676)。`status = 'interrupted'` の行は 4 つの場合を兼ねるので、
//! 「いまどの段階か」は status だけでは決まらない。段階を決めるのはここの [`phase`] 1 つ (一覧・1 件取得の応答の `phase`、
//! 取消・遠隔点呼への移行の可否)。一覧の絞り込みだけは SQL の中で同じ判定 ([`sql::PHASE`]) を使う (DB テストが
//! 両者の一致を見る)。status の値は変えない (migration なし)。
//!
//! | 段階 | status | 見分け方 |
//! |---|---|---|
//! | [`TenkoPhase::InterruptClosed`] (D) | `interrupted` | `interrupt_closed_at` あり (最優先) |
//! | [`TenkoPhase::Continued`] (C) | `interrupted` | この行を親に持つ子の点呼がある |
//! | [`TenkoPhase::ResumedWaiting`] (B) | `interrupted` | 運行管理者が再開済みでキオスクの続き待ち ([`super::flow::manager_resumed`]) |
//! | [`TenkoPhase::Interrupted`] (A) | `interrupted` | 上のどれでもない (運行管理者の確認待ち) |
//!
//! ほかの status は `completed` / `cancelled` / `judgment_pending` と、それ以外 = [`TenkoPhase::InProgress`]。
//! `cancelled` の行は `interrupt_closed_at` があっても `cancelled` (取消で上書きされた本番の行はそのまま扱う)。
//!
//! 「中断した段」の `interrupted_stage` (どの段で止まったか) とは別物。

use serde::{Deserialize, Serialize};

use super::flow::{manager_resumed, JUDGMENT_PENDING};
use super::TenkoSession;

/// 点呼の段階 (JSON は snake_case)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TenkoPhase {
    /// 進行中 (乗務員の側が段を進めている)
    InProgress,
    /// 判定待ち (運行管理者の判定で閉じる)
    JudgmentPending,
    /// A: 中断中 (運行管理者の確認待ち)
    Interrupted,
    /// B: 運行管理者が再開済み・キオスクの続き待ち
    ResumedWaiting,
    /// C: 子の点呼で続けた親 (終わっている)
    Continued,
    /// D: 中断で終了 (終わっている)
    InterruptClosed,
    /// 完了
    Completed,
    /// 取消・中止
    Cancelled,
}

impl TenkoPhase {
    /// 全部 (絞り込みの名前の照合・テスト用)
    pub const ALL: [TenkoPhase; 8] = [
        TenkoPhase::InProgress,
        TenkoPhase::JudgmentPending,
        TenkoPhase::Interrupted,
        TenkoPhase::ResumedWaiting,
        TenkoPhase::Continued,
        TenkoPhase::InterruptClosed,
        TenkoPhase::Completed,
        TenkoPhase::Cancelled,
    ];

    /// JSON・絞り込みの名前 ([`sql::PHASE`] の値と同じ)
    pub fn as_str(self) -> &'static str {
        match self {
            TenkoPhase::InProgress => "in_progress",
            TenkoPhase::JudgmentPending => "judgment_pending",
            TenkoPhase::Interrupted => "interrupted",
            TenkoPhase::ResumedWaiting => "resumed_waiting",
            TenkoPhase::Continued => "continued",
            TenkoPhase::InterruptClosed => "interrupt_closed",
            TenkoPhase::Completed => "completed",
            TenkoPhase::Cancelled => "cancelled",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.as_str() == name)
    }

    /// 中断の 4 つ (A〜D。status が `interrupted`)
    pub fn is_interrupt(self) -> bool {
        matches!(
            self,
            TenkoPhase::Interrupted
                | TenkoPhase::ResumedWaiting
                | TenkoPhase::Continued
                | TenkoPhase::InterruptClosed
        )
    }
}

/// 行から段階を決める (判定の優先は D → C → B → A)。`has_child` はこの行を親に持つ子の点呼があるか
/// (一覧・1 件取得は `child_session_id` から渡す)。取消・遠隔点呼への移行の口は `false` を渡してよい:
/// C の親は自己再開の前に運行管理者の再開を受けている (`resumed_by_name` あり・本人確認の方法は子の側だけ) ので、
/// 子を見なくても B に落ち、どちらも中断として扱われる
pub fn phase(s: &TenkoSession, has_child: bool) -> TenkoPhase {
    match s.status.as_str() {
        "completed" => TenkoPhase::Completed,
        "cancelled" => TenkoPhase::Cancelled,
        JUDGMENT_PENDING => TenkoPhase::JudgmentPending,
        "interrupted" => {
            if s.interrupt_closed_at.is_some() {
                TenkoPhase::InterruptClosed
            } else if has_child {
                TenkoPhase::Continued
            } else if manager_resumed(s) {
                TenkoPhase::ResumedWaiting
            } else {
                TenkoPhase::Interrupted
            }
        }
        _ => TenkoPhase::InProgress,
    }
}

/// `?phase=` に知らない段階の名前があった (一覧の口は 400)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownPhase;

/// 一覧の `?phase=` (カンマ区切り。空白と空の要素は無視)。知らない名前があれば `Err`、要素が無ければ `Ok(None)` (絞らない)
pub fn parse_filter(v: Option<&str>) -> Result<Option<Vec<String>>, UnknownPhase> {
    let Some(v) = v else {
        return Ok(None);
    };
    let mut out: Vec<String> = Vec::new();
    for name in v.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        let p = TenkoPhase::from_name(name).ok_or(UnknownPhase)?;
        if !out.iter().any(|n| n == p.as_str()) {
            out.push(p.as_str().to_owned());
        }
    }
    Ok((!out.is_empty()).then_some(out))
}

pub mod sql {
    /// [`super::phase`] と同じ判定を SQL で (一覧の絞り込み用。セッションの別名は `s`)。値は [`super::TenkoPhase::as_str`]
    pub const PHASE: &str = "(CASE \
         WHEN s.status = 'completed' THEN 'completed' \
         WHEN s.status = 'cancelled' THEN 'cancelled' \
         WHEN s.status = 'judgment_pending' THEN 'judgment_pending' \
         WHEN s.status <> 'interrupted' THEN 'in_progress' \
         WHEN s.interrupt_closed_at IS NOT NULL THEN 'interrupt_closed' \
         WHEN EXISTS (SELECT 1 FROM alc_api.tenko_sessions c \
             WHERE c.tenant_id = s.tenant_id AND c.parent_session_id = s.id) THEN 'continued' \
         WHEN s.resumed_by_name IS NOT NULL AND s.resume_identity_method IS NULL THEN 'resumed_waiting' \
         ELSE 'interrupted' END)";
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn with(status: &str) -> TenkoSession {
        let mut s = super::super::record::tests::sample_session();
        s.status = status.into();
        s
    }

    #[test]
    fn phase_by_status() {
        assert_eq!(phase(&with("completed"), false), TenkoPhase::Completed);
        assert_eq!(phase(&with("cancelled"), false), TenkoPhase::Cancelled);
        assert_eq!(
            phase(&with("judgment_pending"), false),
            TenkoPhase::JudgmentPending
        );
        for st in [
            "identity_verified",
            "medical_pending",
            "instruction_pending",
        ] {
            assert_eq!(phase(&with(st), false), TenkoPhase::InProgress);
        }
        // 取消で上書きされた本番の行 (cancelled + interrupt_closed_at) は cancelled のまま
        let mut s = with("cancelled");
        s.interrupt_closed_at = Some(Utc::now());
        assert_eq!(phase(&s, true), TenkoPhase::Cancelled);
    }

    #[test]
    fn interrupted_four_kinds_and_priority() {
        // A
        let a = with("interrupted");
        assert_eq!(phase(&a, false), TenkoPhase::Interrupted);
        // B
        let mut b = a.clone();
        b.resumed_by_name = Some("運行 太郎".into());
        assert_eq!(phase(&b, false), TenkoPhase::ResumedWaiting);
        // C (親は再開の欄を持ち、子がいる): C が B より先
        assert_eq!(phase(&b, true), TenkoPhase::Continued);
        // 子の点呼がまた中断した (本人確認の方法を写している) = A
        let mut again = b.clone();
        again.resume_identity_method = Some("vein".into());
        assert_eq!(phase(&again, false), TenkoPhase::Interrupted);
        // D が最優先 (子があっても・再開済みでも)
        let mut d = b.clone();
        d.interrupt_closed_at = Some(Utc::now());
        assert_eq!(phase(&d, true), TenkoPhase::InterruptClosed);
        assert_eq!(phase(&d, false), TenkoPhase::InterruptClosed);
        let mut d2 = a.clone();
        d2.interrupt_closed_at = Some(Utc::now());
        assert_eq!(phase(&d2, false), TenkoPhase::InterruptClosed);
    }

    #[test]
    fn names_round_trip_and_serde() {
        for p in TenkoPhase::ALL {
            assert_eq!(TenkoPhase::from_name(p.as_str()), Some(p));
            assert_eq!(
                serde_json::to_value(p).unwrap(),
                serde_json::json!(p.as_str())
            );
            assert_eq!(
                p.is_interrupt(),
                matches!(
                    p.as_str(),
                    "interrupted" | "resumed_waiting" | "continued" | "interrupt_closed"
                )
            );
        }
        assert_eq!(TenkoPhase::from_name("stopped"), None);
    }

    #[test]
    fn filter_is_comma_separated() {
        assert_eq!(parse_filter(None), Ok(None));
        assert_eq!(parse_filter(Some("")), Ok(None));
        assert_eq!(parse_filter(Some(" , ")), Ok(None));
        assert_eq!(
            parse_filter(Some("interrupted")),
            Ok(Some(vec!["interrupted".to_owned()]))
        );
        assert_eq!(
            parse_filter(Some("interrupted, resumed_waiting,interrupted")),
            Ok(Some(vec![
                "interrupted".to_owned(),
                "resumed_waiting".to_owned()
            ]))
        );
        assert_eq!(parse_filter(Some("interrupted,nope")), Err(UnknownPhase));
    }
}
