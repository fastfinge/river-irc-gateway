//! Supervising a long-lived `riverctl message stream`.
//!
//! A River room periodically re-keys (the contract moves to a new address).
//! riverctl notices, prints why, and exits **75** so a supervisor can restart
//! it. That is a normal event, not a failure: the README is explicit that a
//! bot must restart on *any* exit, with a delay, because right after a re-key
//! the restarted process can fail until the room has moved.
//!
//! So this supervisor never gives up. It restarts after a delay, forever, and
//! only *reports* the difference between an expected restart and a storm of
//! failures (which usually means the node is down, or riverctl is older than
//! the room's contract).

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::RiverConfig;
use crate::river::{events, RiverCtl, RiverEvent};

/// An uptime below this counts as a "rapid" failure for storm detection.
const RAPID_FAILURE_UPTIME: Duration = Duration::from_secs(20);
/// How many stderr lines to keep for diagnostics.
const STDERR_TAIL: usize = 20;

#[derive(Debug, Clone)]
pub struct StreamSpec {
    pub persona: String,
    pub room: String,
    pub config_dir: PathBuf,
    pub events: String,
}

#[derive(Debug)]
pub enum StreamMsg {
    Started {
        persona: String,
        room: String,
    },
    Event {
        persona: String,
        room: String,
        event: Box<RiverEvent>,
    },
    /// A line that was not a usable event. Kept visible so a riverctl upgrade
    /// that changes the format is noticed rather than silently ignored.
    BadLine {
        persona: String,
        room: String,
        line: String,
        error: String,
    },
    Exited {
        persona: String,
        room: String,
        code: Option<i32>,
        uptime: Duration,
        /// Consecutive rapid exits, reset by a healthy run.
        rapid_failures: u32,
        stderr_tail: Vec<String>,
        /// True once the storm threshold has been crossed (the bridge tells
        /// the operator on the control channel).
        storm: bool,
    },
}

pub struct StreamSupervisor {
    ctl: RiverCtl,
    cfg: RiverConfig,
    tx: mpsc::Sender<StreamMsg>,
}

impl StreamSupervisor {
    pub fn new(ctl: RiverCtl, cfg: RiverConfig, tx: mpsc::Sender<StreamMsg>) -> Self {
        Self { ctl, cfg, tx }
    }

    /// Run one stream until `shutdown` is signalled, restarting as needed.
    pub fn spawn(self, spec: StreamSpec, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut rapid_failures: u32 = 0;
            loop {
                if *shutdown.borrow() {
                    return;
                }
                let started = Instant::now();
                let _ = self
                    .tx
                    .send(StreamMsg::Started {
                        persona: spec.persona.clone(),
                        room: spec.room.clone(),
                    })
                    .await;

                let mut cmd = self.ctl.stream_command(&spec, &self.cfg);
                let mut child = match cmd.spawn() {
                    Ok(child) => child,
                    Err(e) => {
                        // riverctl missing entirely: report, back off, retry
                        // slowly. There is nothing to salvage here, but a
                        // gateway that dies on a typo in `riverctl` is worse
                        // than one that keeps saying what is wrong.
                        let _ = self
                            .tx
                            .send(StreamMsg::Exited {
                                persona: spec.persona.clone(),
                                room: spec.room.clone(),
                                code: None,
                                uptime: started.elapsed(),
                                rapid_failures: rapid_failures + 1,
                                stderr_tail: vec![format!("spawn failed: {e}")],
                                storm: true,
                            })
                            .await;
                        rapid_failures = rapid_failures.saturating_add(1);
                        if sleep_or_stop(&mut shutdown, Duration::from_secs(30)).await {
                            return;
                        }
                        continue;
                    }
                };

                let stderr_tail: Arc<Mutex<VecDeque<String>>> =
                    Arc::new(Mutex::new(VecDeque::new()));
                if let Some(stderr) = child.stderr.take() {
                    let tail = stderr_tail.clone();
                    tokio::spawn(async move {
                        let mut lines = BufReader::new(stderr).lines();
                        while let Ok(Some(line)) = lines.next_line().await {
                            tracing::debug!(target: "riverctl", "{line}");
                            let mut tail = tail.lock().unwrap();
                            if tail.len() == STDERR_TAIL {
                                tail.pop_front();
                            }
                            tail.push_back(line);
                        }
                    });
                }

                let mut exited_code: Option<i32> = None;
                if let Some(stdout) = child.stdout.take() {
                    let mut lines = BufReader::new(stdout).lines();
                    loop {
                        tokio::select! {
                            _ = shutdown.changed() => {
                                if *shutdown.borrow() {
                                    let _ = child.start_kill();
                                    let _ = child.wait().await;
                                    return;
                                }
                            }
                            line = lines.next_line() => {
                                match line {
                                    Ok(Some(line)) => {
                                        match events::parse_line(&line) {
                                            Ok(Some(event)) => {
                                                if self.tx.send(StreamMsg::Event {
                                                    persona: spec.persona.clone(),
                                                    room: spec.room.clone(),
                                                    event: Box::new(event),
                                                }).await.is_err() {
                                                    // The bridge is gone: stop, but
                                                    // say so — a silent exit here
                                                    // once left a gateway that
                                                    // relayed nothing and logged
                                                    // nothing.
                                                    tracing::error!(
                                                        persona = %spec.persona,
                                                        room = %spec.room,
                                                        "the bridge stopped reading stream events; giving up"
                                                    );
                                                    let _ = child.start_kill();
                                                    return;
                                                }
                                            }
                                            Ok(None) => {}
                                            Err(error) => {
                                                let _ = self.tx.send(StreamMsg::BadLine {
                                                    persona: spec.persona.clone(),
                                                    room: spec.room.clone(),
                                                    line: line.chars().take(400).collect(),
                                                    error: error.to_string(),
                                                }).await;
                                            }
                                        }
                                    }
                                    Ok(None) => break,
                                    Err(e) => {
                                        tracing::warn!("reading riverctl stream failed: {e}");
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }

                let status = child.wait().await;
                if let Ok(status) = status {
                    exited_code = status.code();
                }

                let uptime = started.elapsed();
                if uptime < RAPID_FAILURE_UPTIME {
                    rapid_failures = rapid_failures.saturating_add(1);
                } else {
                    rapid_failures = 0;
                }
                let storm = rapid_failures >= self.cfg.stream_rapid_failure_threshold;
                let tail: Vec<String> = stderr_tail.lock().unwrap().iter().cloned().collect();

                if self
                    .tx
                    .send(StreamMsg::Exited {
                        persona: spec.persona.clone(),
                        room: spec.room.clone(),
                        code: exited_code,
                        uptime,
                        rapid_failures,
                        stderr_tail: tail,
                        storm,
                    })
                    .await
                    .is_err()
                {
                    tracing::error!(
                        persona = %spec.persona,
                        room = %spec.room,
                        "the bridge stopped reading stream events; giving up"
                    );
                    return;
                }

                // Exit 75 is River re-keying the room: expected, still restarts.
                let delay = Duration::from_secs(self.cfg.stream_restart_delay_secs.max(1));
                if sleep_or_stop(&mut shutdown, delay).await {
                    return;
                }
            }
        })
    }
}

/// Sleep unless shutdown arrives first. Returns true if we should stop.
async fn sleep_or_stop(shutdown: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => false,
        _ = shutdown.changed() => *shutdown.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RiverConfig;

    fn test_config(program: &str) -> (RiverCtl, RiverConfig) {
        let cfg = RiverConfig {
            riverctl: PathBuf::from(program),
            stream_restart_delay_secs: 1,
            ..Default::default()
        };
        let ctl = RiverCtl::from_config(&cfg);
        (ctl, cfg)
    }

    fn spec() -> StreamSpec {
        StreamSpec {
            persona: "sam".into(),
            room: "ROOM".into(),
            config_dir: PathBuf::from("/tmp/does-not-matter"),
            events: crate::river::riverctl::STREAM_EVENTS.to_string(),
        }
    }

    /// A fake riverctl that prints two events then exits 75, like a re-key.
    #[tokio::test]
    async fn streams_events_and_restarts_on_exit_75() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-riverctl");
        std::fs::write(
            &script,
            "#!/bin/sh\n\
             echo '{\"type\":\"message\",\"message_id\":\"1\",\"content\":\"first\",\"author_verifying_key\":\"VK\"}'\n\
             echo '{\"type\":\"unknown_future_kind\"}'\n\
             echo 'garbage that is not json' >&2\n\
             echo '{\"type\":\"config_changed\",\"room\":\"ROOM\",\"changed\":[\"name\"]}'\n\
             exit 75\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut p = std::fs::metadata(&script).unwrap().permissions();
            p.set_mode(0o755);
            std::fs::set_permissions(&script, p).unwrap();
        }

        let (ctl, cfg) = test_config(&script.to_string_lossy());
        let (tx, mut rx) = mpsc::channel(64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let sup = StreamSupervisor::new(ctl, cfg, tx);
        let handle = sup.spawn(spec(), shutdown_rx);

        let mut messages = Vec::new();
        for _ in 0..7 {
            match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
                Ok(Some(msg)) => messages.push(msg),
                _ => break,
            }
            if messages
                .iter()
                .any(|m| matches!(m, StreamMsg::Exited { .. }))
            {
                break;
            }
        }
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;

        assert!(matches!(messages[0], StreamMsg::Started { .. }));
        assert!(messages.iter().any(|m| matches!(
            m,
            StreamMsg::Event { event, .. } if matches!(**event, RiverEvent::Message(_))
        )));
        assert!(messages.iter().any(|m| matches!(
            m,
            StreamMsg::Event { event, .. } if matches!(**event, RiverEvent::Unknown { .. })
        )));
        assert!(messages.iter().any(|m| matches!(
            m,
            StreamMsg::Event { event, .. } if matches!(**event, RiverEvent::ConfigChanged(_))
        )));
        let exited = messages
            .iter()
            .find_map(|m| match m {
                StreamMsg::Exited { code, .. } => Some(*code),
                _ => None,
            })
            .expect("an Exited message");
        assert_eq!(
            exited,
            Some(75),
            "riverctl's re-key exit code is passed through"
        );
    }

    #[tokio::test]
    async fn a_missing_riverctl_is_reported_not_fatal() {
        let (ctl, cfg) = test_config("/nonexistent/riverctl");
        let (tx, mut rx) = mpsc::channel(8);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let sup = StreamSupervisor::new(ctl, cfg, tx);
        let handle = sup.spawn(spec(), shutdown_rx);

        let mut saw_exit = false;
        for _ in 0..4 {
            match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
                Ok(Some(StreamMsg::Exited { storm, .. })) => {
                    saw_exit = true;
                    assert!(storm, "a spawn failure is reported as a storm");
                    break;
                }
                Ok(Some(_)) => continue,
                _ => break,
            }
        }
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        assert!(saw_exit, "the supervisor must report a broken riverctl");
    }
}
