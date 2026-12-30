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
use crate::river::riverctl;
use crate::river::{events, RiverCtl, RiverEvent};

/// An uptime below this counts as a "rapid" failure for storm detection.
const RAPID_FAILURE_UPTIME: Duration = Duration::from_secs(20);
/// How many stderr lines to keep for diagnostics.
const STDERR_TAIL: usize = 20;
/// How often a running stream's connection to the node is checked.
const LIVENESS_INTERVAL: Duration = Duration::from_secs(15);
/// Consecutive failed connection checks before the stream is killed. Two
/// checks, so a check racing a normal reconnect is never fatal.
const LIVENESS_GRACE_CHECKS: u32 = 2;
/// A stream younger than this is not yet judged: it may still be connecting.
const LIVENESS_STARTUP_GRACE: Duration = Duration::from_secs(45);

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
        /// True when this exit is the configured age bound doing its job
        /// (`--timeout`): a normal recycle, not a failure.
        recycled: bool,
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
                // The same transient "Text file busy" retry everywhere else
                // uses: a riverctl being replaced on disk must not look like
                // a dead supervisor.
                let mut child = match riverctl::spawn_retrying(&mut cmd).await {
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
                                recycled: false,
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
                            // Warn, not debug: riverctl is quiet on a healthy
                            // run, and a stream that keeps printing while
                            // delivering nothing is exactly what we need to
                            // see in the journal.
                            tracing::warn!(target: "riverctl", "{line}");
                            let mut tail = tail.lock().unwrap();
                            if tail.len() == STDERR_TAIL {
                                tail.pop_front();
                            }
                            tail.push_back(line);
                        }
                    });
                }

                let mut exited_code: Option<i32> = None;
                let child_pid = child.id();
                let node_port = self.cfg.node_port();
                // The connection check below is the only way to notice a stream
                // that a node restart has deafened: the process lives on,
                // prints nothing, and delivers nothing, because its socket to
                // the node is gone. A healthy stream holds an established
                // connection; a deaf one holds none.
                let mut ticker = tokio::time::interval_at(
                    tokio::time::Instant::now() + LIVENESS_INTERVAL,
                    LIVENESS_INTERVAL,
                );
                let mut dead_checks: u32 = 0;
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
                            _ = ticker.tick() => {
                                let Some(pid) = child_pid else { continue };
                                if started.elapsed() < LIVENESS_STARTUP_GRACE {
                                    continue;
                                }
                                if node_connected(pid, node_port) {
                                    dead_checks = 0;
                                    continue;
                                }
                                dead_checks += 1;
                                tracing::warn!(
                                    persona = %spec.persona,
                                    room = %spec.room,
                                    check = dead_checks,
                                    "the stream has no connection to the node (it is running but \
                                     cannot be receiving anything)"
                                );
                                if dead_checks >= LIVENESS_GRACE_CHECKS {
                                    // Killing it is the whole fix: the exit path
                                    // below restarts the stream with a fresh
                                    // connection, and the replay covers the gap.
                                    tracing::warn!(
                                        persona = %spec.persona,
                                        room = %spec.room,
                                        "restarting the stream to reconnect it to the node"
                                    );
                                    let _ = child.start_kill();
                                    dead_checks = 0;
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
                // A clean exit at (roughly) the configured age bound is our own
                // `--timeout` firing: the normal recycle, not a failure.
                let recycled = exited_code == Some(0)
                    && self.cfg.stream_max_age_secs > 0
                    && uptime
                        >= Duration::from_secs(self.cfg.stream_max_age_secs.saturating_sub(5));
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
                        recycled,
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

/// Whether a process still holds an established TCP connection to a local
/// port — the difference between a stream that is working and one a node
/// restart deafened.
///
/// On Linux this reads the process's file descriptors and the kernel's socket
/// tables, so it costs neither a process spawn nor a network round trip. Any
/// other platform answers "yes" (never kill): there the node probe and the
/// stream age bound are the recovery paths.
#[cfg(target_os = "linux")]
fn node_connected(pid: u32, port: u16) -> bool {
    use std::collections::HashSet;
    let mut inodes: HashSet<u64> = HashSet::new();
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        // The process is already gone; its exit path handles the restart.
        return true;
    };
    for entry in entries.flatten() {
        let Ok(target) = std::fs::read_link(entry.path()) else {
            continue;
        };
        if let Some(inode) = target
            .to_str()
            .and_then(|t| t.strip_prefix("socket:["))
            .and_then(|t| t.strip_suffix(']'))
            .and_then(|n| n.parse::<u64>().ok())
        {
            inodes.insert(inode);
        }
    }
    if inodes.is_empty() {
        // Alive, holding no sockets at all: it cannot be talking to the node.
        return false;
    }
    for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        if tcp_table_connects_to(&text, &inodes, port) {
            return true;
        }
    }
    false
}

#[cfg(not(target_os = "linux"))]
fn node_connected(_pid: u32, _port: u16) -> bool {
    true
}

/// Look for an established connection to `port` owned by one of `inodes`, in
/// the text of `/proc/net/tcp` or `/proc/net/tcp6`.
#[cfg(target_os = "linux")]
fn tcp_table_connects_to(text: &str, inodes: &std::collections::HashSet<u64>, port: u16) -> bool {
    for line in text.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        // sl, local_address, rem_address, st, tx:rx, tr:tm, retrnsmt, uid,
        // timeout, inode, ...
        if cols.len() < 10 || cols[3] != "01" {
            // 01 is ESTABLISHED; anything else is not a live conversation.
            continue;
        }
        let Ok(inode) = cols[9].parse::<u64>() else {
            continue;
        };
        if !inodes.contains(&inode) {
            continue;
        }
        let port_of = |addr: &str| {
            addr.rsplit(':')
                .next()
                .and_then(|hex| u16::from_str_radix(hex, 16).ok())
        };
        if port_of(cols[1]) == Some(port) || port_of(cols[2]) == Some(port) {
            return true;
        }
    }
    false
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

    /// A healthy stream's socket to the node is ESTABLISHED and owned by the
    /// stream's own inode; anything else (no such inode, another state, a
    /// different port) is not evidence of a live connection.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_socket_table_finds_only_our_established_node_connection() {
        use std::collections::HashSet;
        let table = "\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1D55 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 99999 1
   1: 0100007F:B8BA 0100007F:1D55 01 00000000:00000000 00:00000000 00000000  1000        0 4242 1
   2: 0100007F:B8BB 0100007F:1D55 06 00000000:00000000 00:00000000 00000000  1000        0 4243 1
   3: 0100007F:B8BC 0100007F:0050 01 00000000:00000000 00:00000000 00000000  1000        0 4244 1
";
        let ours: HashSet<u64> = [4242u64].into_iter().collect();
        assert!(tcp_table_connects_to(table, &ours, 7509));
        // A TIME_WAIT socket on our inode is not a live connection.
        let ours: HashSet<u64> = [4243u64].into_iter().collect();
        assert!(!tcp_table_connects_to(table, &ours, 7509));
        // An established connection to some other port does not count.
        let ours: HashSet<u64> = [4244u64].into_iter().collect();
        assert!(!tcp_table_connects_to(table, &ours, 7509));
        // Nothing of ours in the table at all.
        let ours: HashSet<u64> = [7777u64].into_iter().collect();
        assert!(!tcp_table_connects_to(table, &ours, 7509));
    }

    /// The port comes from the configured node URL, and defaults to riverctl's.
    #[test]
    fn the_node_port_follows_the_configured_url() {
        let cfg = RiverConfig::default();
        assert_eq!(cfg.node_port(), 7509);
        let cfg = RiverConfig {
            node_url: Some(
                "ws://127.0.0.1:9999/v1/contract/command?encodingProtocol=native".into(),
            ),
            ..Default::default()
        };
        assert_eq!(cfg.node_port(), 9999);
    }

    /// A riverctl that runs healthily and then exits cleanly when its own age
    /// bound fires: that is a recycle, not a failure.
    #[tokio::test]
    async fn a_clean_exit_at_the_age_bound_is_a_recycle() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-riverctl");
        std::fs::write(&script, "#!/bin/sh\nsleep 2\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut p = std::fs::metadata(&script).unwrap().permissions();
            p.set_mode(0o755);
            std::fs::set_permissions(&script, p).unwrap();
        }

        let (ctl, mut cfg) = test_config(&script.to_string_lossy());
        // Anything older than this counts as having reached the bound, so the
        // two-second run above is "an exit at the age bound".
        cfg.stream_max_age_secs = 1;
        let (tx, mut rx) = mpsc::channel(64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        StreamSupervisor::new(ctl, cfg, tx).spawn(spec(), shutdown_rx);

        let mut seen = None;
        while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await {
            if let StreamMsg::Exited {
                recycled, storm, ..
            } = msg
            {
                seen = Some((recycled, storm));
                break;
            }
        }
        let _ = shutdown_tx.send(true);

        let (recycled, storm) = seen.expect("an Exited message");
        assert!(recycled, "a clean exit at the age bound is a recycle");
        assert!(!storm, "a recycle must not be reported as a storm");
    }

    /// A clean exit long before the age bound is not a recycle: something
    /// ended the stream early, and the operator should see it as such.
    #[tokio::test]
    async fn a_clean_exit_that_is_not_at_the_age_bound_is_a_failure() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-riverctl");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut p = std::fs::metadata(&script).unwrap().permissions();
            p.set_mode(0o755);
            std::fs::set_permissions(&script, p).unwrap();
        }

        let (ctl, cfg) = test_config(&script.to_string_lossy());
        assert_eq!(cfg.stream_max_age_secs, 300, "a real bound by default");
        let (tx, mut rx) = mpsc::channel(64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        StreamSupervisor::new(ctl, cfg, tx).spawn(spec(), shutdown_rx);

        let mut seen = None;
        while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await {
            if let StreamMsg::Exited { recycled, .. } = msg {
                seen = Some(recycled);
                break;
            }
        }
        let _ = shutdown_tx.send(true);
        assert!(
            !seen.expect("an Exited message"),
            "an immediate exit is not the age bound firing"
        );
    }

    /// A riverctl that prints two events then exits 75, like a re-key.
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
