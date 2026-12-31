//! Migration (`Migrate`), Wi-Fi/5G handover (`network_changed`), and reconnect engine.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::{
    lock_mu, unless_network_changes, AttachMeta, ClientInner, ClientLink, InstallOutcome,
    NetSignal, ATTACH_ATTEMPT_TIMEOUT, DEFAULT_MIGRATE_DEADLINE, GRACEFUL_DRAIN,
    MAX_MIGRATE_DEADLINE, MIGRATE_RETRY_BASE, MIGRATE_RETRY_MAX,
};
use crate::connectivity::{jitter_backoff_ms, OFFLINE_PROBE_MS};
use crate::fsm::{is_valid_migrate_url, ClientState};
use crate::policy::same_host;
use crate::proto::{Attached, CallState, CloseCode, Migrate};
use crate::transport::ReliableReader;
use crate::{action_for_close_code, CloseAction, SignalError};

struct ReconnectSeed {
    target_resume_tok: Vec<u8>,
    resume_expired_on_target: bool,
    target_use_fresh: bool,
}

type AttachTuple = (
    Arc<ClientLink>,
    Box<dyn ReliableReader>,
    Attached,
    Vec<CallState>,
    bool,
    AttachMeta,
    u32,
);

impl ClientInner {
    /// Spawn a concurrent make-before-break handover so the source reader stays
    /// live and can preserve or cancel handover cleanly.
    /// - `migrate_policy` is evaluated **outside** `self.mu` to prevent reentrancy deadlocks.
    /// - `supersede == false` (used by `network_changed()`) only runs from `ClientState::Attached`
    ///   and never supersedes an existing migration; the running one redials instead.
    /// - Always spawns via the captured Tokio runtime handle so callers outside Tokio never panic.
    pub(super) fn start_migrate(
        self: &Arc<Self>,
        old_lnk: Option<&Arc<ClientLink>>,
        mig: Migrate,
        supersede: bool,
    ) {
        // Capture absolute migration deadline at receipt so policy evaluation
        // and synchronous transition callbacks count against deadline_ms.
        let deadline = if mig.deadline_ms == 0 {
            DEFAULT_MIGRATE_DEADLINE
        } else {
            Duration::from_millis(mig.deadline_ms as u64).min(MAX_MIGRATE_DEADLINE)
        };
        let abs_deadline = tokio::time::Instant::now() + deadline;

        let eligible =
            |state| state == ClientState::Attached || (supersede && state == ClientState::Handover);
        let (expected_link_id, target, tok, rt_handle) = {
            let st = lock_mu(&self.mu);
            if !eligible(st.state) {
                return;
            }
            let Some(cur_lnk) = st.lnk.as_ref() else {
                return;
            };
            if let Some(expected) = old_lnk {
                if cur_lnk.id != expected.id {
                    return;
                }
            }
            if !is_valid_migrate_url(&st.active_url, &mig.url) {
                return;
            }
            let target = if mig.url.is_empty() {
                st.active_url.clone()
            } else {
                mig.url
            };
            let tok = if mig.resume_token.is_empty() {
                st.resume_token.clone()
            } else {
                mig.resume_token
            };
            let rt_handle = st
                .rt_handle
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok());
            (cur_lnk.id, target, tok, rt_handle)
        };

        // Evaluate application policy OUTSIDE self.mu so policies may inspect Client accessors.
        if let Some(policy) = &self.cfg.migrate_policy {
            if !policy(&target) {
                return;
            }
        } else if !same_host(&self.cfg.url, &target) {
            return;
        }
        if tokio::time::Instant::now() >= abs_deadline {
            return;
        }
        let Some(rt_handle) = rt_handle else {
            return;
        };

        let (handover_id, prev_task, cancel_rx) = {
            let mut st = lock_mu(&self.mu);
            if !eligible(st.state) || st.lnk.as_ref().is_none_or(|l| l.id != expected_link_id) {
                return;
            }
            if tokio::time::Instant::now() >= abs_deadline {
                return;
            }
            let prev_task = Self::cancel_handover_locked(&mut st);
            Self::transition_locked(&mut st, ClientState::Handover);
            let my_id = st.handover_id;
            let (cancel_tx, cancel_rx) = watch::channel(false);
            st.handover_cancel = Some(cancel_tx);
            (my_id, prev_task, cancel_rx)
        };
        if let Some(t) = prev_task {
            t.abort();
        }
        self.drain_transitions();

        // Start barrier ensures st.handover_task is registered BEFORE run_migrate
        // executes its first poll, preventing abort_late from killing a fast winner.
        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<()>();
        let inner = Arc::clone(self);
        let task = rt_handle.spawn(async move {
            if start_rx.await.is_err() {
                return;
            }
            inner
                .run_migrate(
                    handover_id,
                    expected_link_id,
                    target,
                    tok,
                    supersede,
                    abs_deadline,
                    cancel_rx,
                )
                .await;
        });
        let registered = {
            let mut st = lock_mu(&self.mu);
            if st.handover_id == handover_id && st.state == ClientState::Handover {
                st.handover_task = Some(task);
                true
            } else {
                drop(st);
                task.abort();
                false
            }
        };
        if registered {
            let _ = start_tx.send(());
        }
    }

    fn is_active_handover(&self, handover_id: u64) -> bool {
        let st = lock_mu(&self.mu);
        st.state != ClientState::Closed && st.handover_id == handover_id
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_migrate(
        self: &Arc<Self>,
        handover_id: u64,
        old_link_id: u64,
        target: String,
        tok: Vec<u8>,
        from_server: bool,
        mut abs_deadline: tokio::time::Instant,
        mut cancel_rx: watch::Receiver<bool>,
    ) {
        let mut shutdown = self.shutdown_rx.clone();
        let mut retry_delay = MIGRATE_RETRY_BASE;
        let mut use_fresh = tok.is_empty();
        let mut immediate = true;
        let mut terminal_code: Option<CloseCode> = None;
        let mut unauth_rejected = false;
        let mut resume_expired = false;
        let mut net = self.net_tx.subscribe();
        let mut fresh_tok: Option<Vec<u8>> = None;

        let winner = loop {
            if *cancel_rx.borrow() || *shutdown.borrow() {
                return;
            }
            let rem = abs_deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break None;
            }
            if !immediate {
                if retry_delay >= rem {
                    // No other attempt fits: go back to the source, or reconnect, now.
                    break None;
                }
                let seen = net.borrow_and_update().changes;
                let changed = tokio::select! {
                    _ = tokio::time::sleep(retry_delay) => false,
                    _ = net.wait_for(|s| s.changes != seen) => true,
                    _ = cancel_rx.changed() => return,
                    _ = shutdown.changed() => return,
                };
                if changed {
                    retry_delay = MIGRATE_RETRY_BASE;
                    if !from_server {
                        abs_deadline = tokio::time::Instant::now() + DEFAULT_MIGRATE_DEADLINE;
                    }
                } else {
                    retry_delay = retry_delay.saturating_mul(2).min(MIGRATE_RETRY_MAX);
                }
            }
            immediate = false;

            let dial = async {
                let jwt = if !use_fresh {
                    tok.clone()
                } else if let Some(t) = &fresh_tok {
                    t.clone()
                } else {
                    let Some(tokens) = &self.cfg.tokens else {
                        return Err(SignalError::Unauthorized);
                    };
                    let t = tokio::time::timeout_at(abs_deadline, tokens.token())
                        .await
                        .map_err(|_| SignalError::Timeout)??;
                    fresh_tok.insert(t).clone()
                };
                self.dial_and_attach(&target, use_fresh, jwt, abs_deadline, Some(handover_id))
                    .await
            };
            let attempt = tokio::select! {
                r = unless_network_changes(&mut net, dial) => r,
                _ = cancel_rx.changed() => return,
                _ = shutdown.changed() => return,
            };
            let Some(attempt) = attempt else {
                // The dial was on a path that is gone. A server deadline still stands.
                immediate = true;
                retry_delay = MIGRATE_RETRY_BASE;
                if !from_server {
                    abs_deadline = tokio::time::Instant::now() + DEFAULT_MIGRATE_DEADLINE;
                }
                continue;
            };
            if attempt.is_err() {
                fresh_tok = None;
            }

            match attempt {
                Ok(v) => break Some(v),
                Err(SignalError::ClientClosed) => {
                    // Return early ONLY on real shutdown or supersession; a connector/token
                    // returning ClientClosed while open must still roll back / recover.
                    if *cancel_rx.borrow()
                        || *shutdown.borrow()
                        || !self.is_active_handover(handover_id)
                    {
                        return;
                    }
                    break None;
                }
                Err(SignalError::Closed(
                    code @ (CloseCode::ResumeExpired | CloseCode::Unauthorized),
                )) if !use_fresh && self.cfg.tokens.is_some() => {
                    resume_expired = code == CloseCode::ResumeExpired;
                    use_fresh = true;
                    immediate = true;
                }
                Err(SignalError::Closed(code))
                    if action_for_close_code(code) == CloseAction::Terminal =>
                {
                    terminal_code = Some(code);
                    break None;
                }
                Err(SignalError::Closed(CloseCode::Unauthorized)) => {
                    unauth_rejected = true;
                    break None;
                }
                Err(SignalError::Closed(CloseCode::ResumeExpired)) => {
                    resume_expired = true;
                    break None;
                }
                Err(_) => {
                    // Transient error: retry with bounded backoff until abs_deadline expires.
                }
            }
        };

        let Some((new_lnk, new_reader, att, staged, staged_overflow, attach_meta, attempt_gen)) =
            winner
        else {
            self.handle_handover_failure(
                handover_id,
                old_link_id,
                target,
                true,
                terminal_code,
                unauth_rejected,
                ReconnectSeed {
                    target_resume_tok: tok,
                    resume_expired_on_target: resume_expired,
                    target_use_fresh: use_fresh,
                },
            )
            .await;
            return;
        };

        if *cancel_rx.borrow() || *shutdown.borrow() {
            new_lnk
                .close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                .await;
            return;
        }

        // Atomic handover validation, deadline check, ownership clearing, store commit, and install.
        let retired = match self.install_link(
            Arc::clone(&new_lnk),
            new_reader,
            att,
            staged,
            staged_overflow,
            &target,
            attempt_gen,
            attach_meta,
            Some((handover_id, old_link_id)),
            Some(abs_deadline),
        ) {
            InstallOutcome::Installed(retired) => retired,
            InstallOutcome::Superseded => return,
            InstallOutcome::Rejected => {
                new_lnk
                    .close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                    .await;
                if tokio::time::Instant::now() >= abs_deadline
                    && self.is_active_handover(handover_id)
                {
                    self.handle_handover_failure(
                        handover_id,
                        old_link_id,
                        target,
                        true,
                        None,
                        false,
                        ReconnectSeed {
                            target_resume_tok: tok,
                            resume_expired_on_target: resume_expired,
                            target_use_fresh: use_fresh,
                        },
                    )
                    .await;
                }
                return;
            }
        };

        if let Some((old, retire_code)) = retired {
            self.retire_link_bg(old, retire_code);
        }

        if self.reconcile_desired(&new_lnk, attach_meta).await.is_err() {
            self.reconnect_if_current(new_lnk.id, CloseCode::Unavailable)
                .await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_handover_failure(
        self: &Arc<Self>,
        handover_id: u64,
        old_link_id: u64,
        target: String,
        allow_fresh_on_unauth: bool,
        terminal_code: Option<CloseCode>,
        unauth_rejected: bool,
        seed: ReconnectSeed,
    ) {
        enum Next {
            Ignore,
            RolledBack,
            Terminal(CloseCode),
            Reconnect(CloseCode),
        }
        let next = {
            let mut st = lock_mu(&self.mu);
            if st.handover_id != handover_id || st.state == ClientState::Closed {
                Next::Ignore
            } else {
                st.handover_cancel = None;
                st.handover_task = None;
                let source_lost = st.handover_source_lost;
                let source_code = st.handover_source_lost_code;
                st.handover_source_lost = false;
                if source_lost {
                    if let Some(code) = terminal_code {
                        Next::Terminal(code)
                    } else {
                        Self::transition_locked(&mut st, ClientState::Reconnecting);
                        let code = if unauth_rejected {
                            CloseCode::Unauthorized
                        } else if seed.resume_expired_on_target {
                            CloseCode::ResumeExpired
                        } else {
                            source_code
                        };
                        Next::Reconnect(code)
                    }
                } else {
                    if st.state == ClientState::Handover
                        && st.lnk.as_ref().is_some_and(|l| l.id == old_link_id)
                    {
                        Self::transition_locked(&mut st, ClientState::Attached);
                    }
                    Next::RolledBack
                }
            }
        };
        self.drain_transitions();
        match next {
            Next::Ignore | Next::RolledBack => {}
            Next::Terminal(code) => self.finish_close(code),
            Next::Reconnect(code) => {
                self.reconnect_loop(code, target, allow_fresh_on_unauth, Some(seed))
                    .await;
            }
        }
    }

    pub(super) async fn finish_reconnect_after_close(
        self: &Arc<Self>,
        old: Option<Arc<ClientLink>>,
        target: String,
        handover_cancel: Option<watch::Sender<bool>>,
        handover_task: Option<JoinHandle<()>>,
        initial_code: CloseCode,
    ) {
        if let Some(tx) = handover_cancel {
            let _ = tx.send(true);
        }
        if let Some(t) = handover_task {
            t.abort();
        }
        self.drain_transitions();
        let mut shutdown = self.shutdown_rx.clone();
        if let Some(l) = old {
            l.retire_sync();
            l.close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                .await;
        }
        let allow_fresh = target == self.cfg.url
            || self
                .cfg
                .migrate_policy
                .as_ref()
                .map_or_else(|| same_host(&self.cfg.url, &target), |p| p(&target));
        self.reconnect_loop(initial_code, target, allow_fresh, None)
            .await;
    }

    pub(super) async fn reconnect_if_current(
        self: &Arc<Self>,
        failed_link_id: u64,
        initial_code: CloseCode,
    ) {
        let (old, target, handover_cancel, handover_task) = {
            let mut st = lock_mu(&self.mu);
            if matches!(st.state, ClientState::Closed | ClientState::Reconnecting) {
                return;
            }
            if st.lnk.as_ref().is_none_or(|l| l.id != failed_link_id) {
                return;
            }
            let hc = st.handover_cancel.take();
            let ht = st.handover_task.take();
            st.handover_id = st.handover_id.wrapping_add(1);
            st.handover_source_lost = false;
            let old = st.lnk.take();
            Self::transition_locked(&mut st, ClientState::Reconnecting);
            (old, st.active_url.clone(), hc, ht)
        };
        self.finish_reconnect_after_close(
            old,
            target,
            handover_cancel,
            handover_task,
            initial_code,
        )
        .await;
    }

    /// Installs an attached candidate link and reconciles desired state.
    /// Returns `true` when the reconnect loop should exit, or `false` when
    /// reconciliation failed on this exact link and the loop should retry.
    async fn finish_reconnect_install(
        self: &Arc<Self>,
        candidate: AttachTuple,
        target: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        let (new_lnk, new_reader, att, staged, staged_overflow, attach_meta, attempt_gen) =
            candidate;
        match self.install_link(
            Arc::clone(&new_lnk),
            new_reader,
            att,
            staged,
            staged_overflow,
            target,
            attempt_gen,
            attach_meta,
            None,
            None,
        ) {
            InstallOutcome::Installed(_) => {}
            InstallOutcome::Superseded => return true,
            InstallOutcome::Rejected => {
                new_lnk
                    .close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, shutdown)
                    .await;
                return true;
            }
        }
        if self.reconcile_desired(&new_lnk, attach_meta).await.is_ok() {
            return true;
        }
        // Only tear down and retry if new_lnk is STILL the active link (never
        // remove a newer link installed concurrently by handover/migration).
        let (prev, draining, handover_task, exit_loop) = {
            let mut st = lock_mu(&self.mu);
            if st.state == ClientState::Closed || st.lnk.as_ref().is_none_or(|l| l.id != new_lnk.id)
            {
                return true;
            }
            if st.state == ClientState::Handover && st.handover_cancel.is_some() {
                st.handover_source_lost = true;
                st.handover_source_lost_code = CloseCode::Unavailable;
                let prev = st.lnk.take();
                (prev, None, None, true)
            } else {
                let ht = Self::cancel_handover_locked(&mut st);
                let draining = Self::take_draining_locked(&mut st);
                let prev = st.lnk.take();
                Self::transition_locked(&mut st, ClientState::Reconnecting);
                (prev, draining, ht, false)
            }
        };
        if let Some(t) = handover_task {
            t.abort();
        }
        if let Some(d) = draining {
            d.retire_sync();
        }
        if let Some(l) = prev {
            l.retire_sync();
            l.close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, shutdown)
                .await;
        }
        self.drain_transitions();
        exit_loop
    }

    async fn reconnect_loop(
        self: &Arc<Self>,
        initial_code: CloseCode,
        mut primary_url: String,
        primary_allow_fresh_on_unauth: bool,
        seed: Option<ReconnectSeed>,
    ) {
        let mut entrypoint_resume_tok = lock_mu(&self.mu).resume_token.clone();
        let (mut primary_resume_tok, resume_expired_on_target, target_use_fresh) = match seed {
            Some(s) => (
                s.target_resume_tok,
                s.resume_expired_on_target,
                s.target_use_fresh,
            ),
            None => (
                entrypoint_resume_tok.clone(),
                initial_code == CloseCode::ResumeExpired,
                false,
            ),
        };
        let entrypoint_url = self.cfg.url.clone();
        let mut has_distinct_entrypoint = primary_url != entrypoint_url;
        let mut primary_failures = 0usize;
        let mut try_entrypoint = false;
        let mut shutdown = self.shutdown_rx.clone();

        let mut need_fresh = target_use_fresh
            || match initial_code {
                CloseCode::Unauthorized | CloseCode::ResumeExpired => primary_allow_fresh_on_unauth,
                code => action_for_close_code(code) == CloseAction::RefreshToken,
            }
            || primary_resume_tok.is_empty();
        if (initial_code == CloseCode::Unauthorized
            || initial_code == CloseCode::ResumeExpired
            || resume_expired_on_target
            || primary_resume_tok.is_empty())
            && !primary_allow_fresh_on_unauth
            && has_distinct_entrypoint
        {
            try_entrypoint = true;
            need_fresh = true;
        }
        let mut backoff = self.cfg.reconnect_backoff;
        let mut jitter_seed = self.cfg.jitter_seed.unwrap_or_else(|| {
            use std::hash::{BuildHasher, Hasher};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u64(self.now_ms());
            h.write(self.cfg.call_cid.as_bytes());
            h.finish() | 1
        });
        let mut net = self.net_tx.subscribe();
        let mut fresh_tok: Option<Vec<u8>> = None;
        let mut redial = false;
        let mut pause = Duration::from_millis(lock_mu(&self.mu).flaps.on_lost(
            self.now_ms(),
            self.cfg.reconnect_backoff.as_millis() as u64,
            self.cfg.max_backoff.as_millis() as u64,
        ));

        let mut attempt = 0usize;
        loop {
            if redial {
                // The network changed mid-dial: same attempt again, right away.
                redial = false;
                attempt -= 1;
                pause = Duration::ZERO;
                backoff = self.cfg.reconnect_backoff;
            } else if attempt > 0 {
                fresh_tok = None;
                if net.borrow().offline {
                    // Says nothing about the server: spend no retry, grow no backoff.
                    attempt -= 1;
                } else {
                    pause = Duration::from_millis(jitter_backoff_ms(
                        backoff.as_millis() as u64,
                        &mut jitter_seed,
                    ));
                    backoff = backoff.saturating_mul(2).min(self.cfg.max_backoff);
                }
            }
            if self.cfg.max_retries > 0 && attempt >= self.cfg.max_retries {
                break;
            }
            match wait_to_reconnect(&mut net, &mut shutdown, pause).await {
                Wake::Due => {}
                Wake::NetworkChanged => backoff = self.cfg.reconnect_backoff,
                Wake::Shutdown => return,
            }
            attempt += 1;
            if *shutdown.borrow() {
                return;
            }

            let mut on_entrypoint = !has_distinct_entrypoint || try_entrypoint;
            let primary_allows_fresh = primary_allow_fresh_on_unauth;
            // Recheck destination authorization before EVERY fresh Join: never
            // forward a fresh JWT to an unapproved/rejected cross-host target.
            if need_fresh && !on_entrypoint && !primary_allows_fresh {
                if has_distinct_entrypoint {
                    on_entrypoint = true;
                    try_entrypoint = true;
                } else {
                    self.finish_close(CloseCode::Unauthorized);
                    return;
                }
            }
            let target = if on_entrypoint {
                entrypoint_url.as_str()
            } else {
                primary_url.as_str()
            };
            let active_resume_tok = if has_distinct_entrypoint && on_entrypoint {
                &entrypoint_resume_tok
            } else {
                &primary_resume_tok
            };
            let allow_fresh_on_unauth = on_entrypoint || primary_allow_fresh_on_unauth;

            if !need_fresh && !active_resume_tok.is_empty() {
                let deadline = tokio::time::Instant::now() + ATTACH_ATTEMPT_TIMEOUT;
                let dial =
                    self.dial_and_attach(target, false, active_resume_tok.clone(), deadline, None);
                let res = tokio::select! {
                    r = unless_network_changes(&mut net, dial) => r,
                    _ = shutdown.changed() => return,
                };
                let Some(res) = res else {
                    redial = true;
                    continue;
                };
                match res {
                    Ok(candidate) => {
                        if self
                            .finish_reconnect_install(candidate, target, &mut shutdown)
                            .await
                        {
                            return;
                        }
                        // Reload rotated resume token after failed reconciliation.
                        let rotated = lock_mu(&self.mu).resume_token.clone();
                        entrypoint_resume_tok = rotated.clone();
                        primary_resume_tok = rotated;
                        continue;
                    }
                    Err(SignalError::Closed(code)) => match action_for_close_code(code) {
                        CloseAction::Terminal => {
                            self.finish_close(code);
                            return;
                        }
                        CloseAction::RefreshToken => {
                            if matches!(code, CloseCode::Unauthorized | CloseCode::ResumeExpired)
                                && !allow_fresh_on_unauth
                            {
                                // Do not forward a fresh JWT to an unapproved cross-host target;
                                // advance so fallback reaches the original entrypoint.
                                if has_distinct_entrypoint {
                                    has_distinct_entrypoint = false;
                                    primary_url = entrypoint_url.clone();
                                    primary_resume_tok.clear();
                                    try_entrypoint = true;
                                    continue;
                                }
                                self.finish_close(code);
                                return;
                            }
                            need_fresh = true;
                        }
                        CloseAction::RetryBackoff => {
                            advance_reconnect_target(
                                has_distinct_entrypoint,
                                on_entrypoint,
                                &mut primary_failures,
                                &mut try_entrypoint,
                            );
                            continue;
                        }
                    },
                    _ => {
                        advance_reconnect_target(
                            has_distinct_entrypoint,
                            on_entrypoint,
                            &mut primary_failures,
                            &mut try_entrypoint,
                        );
                        continue;
                    }
                }
            }

            {
                let mut st = lock_mu(&self.mu);
                Self::transition_locked(&mut st, ClientState::Connecting);
            }
            self.drain_transitions();
            let Some(tokens) = &self.cfg.tokens else {
                self.finish_close(CloseCode::Unauthorized);
                return;
            };
            // Fetching a token is not tied to a path, so a network change only restarts the
            // dial, with the token already in hand.
            let tok = match fresh_tok.take() {
                Some(t) => Ok(t),
                None => tokio::select! {
                    r = tokio::time::timeout(self.cfg.token_timeout, tokens.token()) => {
                        r.map_err(|_| SignalError::Timeout).and_then(|r| r)
                    }
                    _ = shutdown.changed() => return,
                },
            };
            let res = match tok {
                Err(e) => Err(e),
                Ok(tok) => {
                    let deadline = tokio::time::Instant::now() + ATTACH_ATTEMPT_TIMEOUT;
                    let dial = self.dial_and_attach(target, true, tok.clone(), deadline, None);
                    let res = tokio::select! {
                        r = unless_network_changes(&mut net, dial) => r,
                        _ = shutdown.changed() => return,
                    };
                    let Some(res) = res else {
                        fresh_tok = Some(tok);
                        redial = true;
                        continue;
                    };
                    res
                }
            };
            match res {
                Ok(candidate) => {
                    if self
                        .finish_reconnect_install(candidate, target, &mut shutdown)
                        .await
                    {
                        return;
                    }
                    let rotated = lock_mu(&self.mu).resume_token.clone();
                    entrypoint_resume_tok = rotated.clone();
                    primary_resume_tok = rotated;
                }
                Err(SignalError::Closed(code))
                    if action_for_close_code(code) == CloseAction::Terminal =>
                {
                    self.finish_close(code);
                    return;
                }
                // A fresh token was refused: asking for another will not help here.
                Err(SignalError::Closed(CloseCode::Unauthorized)) => {
                    {
                        let mut st = lock_mu(&self.mu);
                        Self::transition_locked(&mut st, ClientState::Reconnecting);
                    }
                    self.drain_transitions();
                    if has_distinct_entrypoint && !on_entrypoint {
                        has_distinct_entrypoint = false;
                        primary_url = entrypoint_url.clone();
                        primary_resume_tok.clear();
                        try_entrypoint = true;
                    } else {
                        self.finish_close(CloseCode::Unauthorized);
                        return;
                    }
                }
                _ => {
                    {
                        let mut st = lock_mu(&self.mu);
                        Self::transition_locked(&mut st, ClientState::Reconnecting);
                    }
                    self.drain_transitions();
                    advance_reconnect_target(
                        has_distinct_entrypoint,
                        on_entrypoint,
                        &mut primary_failures,
                        &mut try_entrypoint,
                    );
                }
            }
        }
        if !*shutdown.borrow() {
            self.finish_close(CloseCode::Unavailable);
        }
    }
}

enum Wake {
    Due,
    NetworkChanged,
    Shutdown,
}

/// Wait until the next reconnect attempt is due: after `pause`, or at the slow offline cadence
/// while the device has no network. A network change ends the wait at once.
async fn wait_to_reconnect(
    net: &mut watch::Receiver<NetSignal>,
    shutdown: &mut watch::Receiver<bool>,
    pause: Duration,
) -> Wake {
    loop {
        let seen = *net.borrow_and_update();
        let delay = if seen.offline {
            Duration::from_millis(OFFLINE_PROBE_MS)
        } else {
            pause
        };
        if delay.is_zero() {
            return Wake::Due;
        }
        let now = tokio::select! {
            _ = tokio::time::sleep(delay) => return Wake::Due,
            r = net.wait_for(|s| *s != seen) => r.map_or(seen, |s| *s),
            _ = shutdown.changed() => return Wake::Shutdown,
        };
        if now.changes != seen.changes {
            return Wake::NetworkChanged;
        }
    }
}

fn advance_reconnect_target(
    has_distinct_entrypoint: bool,
    on_entrypoint: bool,
    primary_failures: &mut usize,
    try_entrypoint: &mut bool,
) {
    if !has_distinct_entrypoint {
        return;
    }
    if on_entrypoint {
        *try_entrypoint = false;
    } else {
        *primary_failures += 1;
        if *primary_failures >= 2 {
            *try_entrypoint = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{Client, ClientConfig, NopListener};
    use crate::proto::CloseCode;
    use crate::transport::{BoxFuture, Connector, QuicMediaConn, ReliableLink, ReliableWriter};
    use crate::SignalError;
    use alloc::vec;

    struct NoopConnector;
    impl Connector for NoopConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a str,
        ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
        {
            Box::pin(async { Err(SignalError::Closed(CloseCode::Unavailable)) })
        }
    }

    struct HandoverOnWriteFailWriter {
        inner: Arc<ClientInner>,
        cancel_tx: Option<watch::Sender<bool>>,
    }
    impl ReliableWriter for HandoverOnWriteFailWriter {
        fn write_frame<'a>(
            &'a mut self,
            _frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            let inner = Arc::clone(&self.inner);
            let cancel = self.cancel_tx.take();
            Box::pin(async move {
                if let Some(tx) = cancel {
                    let mut st = lock_mu(&inner.mu);
                    st.handover_cancel = Some(tx);
                    st.state = ClientState::Handover;
                }
                Err(SignalError::Closed(CloseCode::Unavailable))
            })
        }
        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct EofReader;
    impl ReliableReader for EofReader {
        fn read_frame<'a>(
            &'a mut self,
            _buf: &'a mut Vec<u8>,
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async { Err(SignalError::Closed(CloseCode::Unavailable)) })
        }
    }

    #[tokio::test]
    async fn finish_reconnect_install_preserves_active_handover_on_reconcile_failure() {
        let mut cfg = ClientConfig::new(
            "wss://sfu.example/signal/v2",
            "default:ho",
            Arc::new(NoopConnector),
        );
        cfg.listener = Some(Arc::new(NopListener));
        let client = Client::new(cfg);
        // Set desired subs so reconcile_desired writes Subscribe and triggers handover + error.
        let _ = client
            .subscribe(vec![crate::proto::TrackSubscription {
                participant_id: 2,
                track_id: 3,
                ..Default::default()
            }])
            .await;
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let lnk = ClientLink::new(
            1,
            "ws",
            Box::new(HandoverOnWriteFailWriter {
                inner: Arc::clone(&client.inner),
                cancel_tx: Some(cancel_tx),
            }),
            None,
        );
        {
            let mut st = lock_mu(&client.inner.mu);
            st.state = ClientState::Reconnecting;
        }
        let att = Attached {
            self_participant_id: 1,
            ..Default::default()
        };
        let meta = AttachMeta {
            tracks_rev: 0,
            subs_rev: 0,
            attach_sent_subs: false,
        };
        let (_sd_tx, mut sd_rx) = watch::channel(false);
        let exit = client
            .inner
            .finish_reconnect_install(
                (lnk, Box::new(EofReader), att, vec![], false, meta, 0),
                "wss://sfu.example/signal/v2",
                &mut sd_rx,
            )
            .await;
        assert!(
            exit,
            "must exit reconnect loop so active handover owns recovery"
        );
        let st = lock_mu(&client.inner.mu);
        assert_eq!(st.state, ClientState::Handover);
        assert!(st.handover_source_lost);
        assert_eq!(st.handover_source_lost_code, CloseCode::Unavailable);
        assert!(st.lnk.is_none());
    }
}
