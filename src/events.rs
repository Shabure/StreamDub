use serde_json::{json, Value};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub enum UiEvent {
    Log {
        level: String,
        message: String,
    },
    Progress {
        stage: String,
        pct: f64,
        detail: String,
        overall_pct: Option<f64>,
        overall_detail: Option<String>,
    },
    Probe(Value),
    MergeReady(Value),
    Done(Value),
    Error(String),
    SetupDone {
        ok: bool,
        message: String,
    },
}

pub trait EventListener: Send + Sync {
    fn on_event(&self, ev: UiEvent);
}

pub struct ConsoleEmitter {
    pub json_mode: bool,
    lock: Mutex<()>,
}

impl ConsoleEmitter {
    pub fn new(json_mode: bool) -> Self {
        Self {
            json_mode,
            lock: Mutex::new(()),
        }
    }

    fn write_line(&self, line: &str) {
        let _g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut stdout = io::stdout().lock();
        let _ = writeln!(stdout, "{line}");
        let _ = stdout.flush();
    }
}

impl EventListener for ConsoleEmitter {
    fn on_event(&self, ev: UiEvent) {
        if self.json_mode {
            let val = match ev {
                UiEvent::Log { level, message } => {
                    json!({"event": "log", "level": level, "message": message})
                }
                UiEvent::Progress {
                    stage,
                    pct,
                    detail,
                    overall_pct,
                    overall_detail,
                } => {
                    let mut v = json!({
                        "event": "progress",
                        "stage": stage,
                        "pct": (pct * 10.0).round() / 10.0,
                        "detail": detail,
                    });
                    if let Some(op) = overall_pct {
                        v["overall_pct"] = json!((op * 10.0).round() / 10.0);
                    }
                    if let Some(od) = overall_detail {
                        v["overall_detail"] = json!(od);
                    }
                    v
                }
                UiEvent::Probe(payload) => json!({"event": "probe", "data": payload}),
                UiEvent::MergeReady(payload) => json!({"event": "merge_ready", "data": payload}),
                UiEvent::Done(payload) => json!({"event": "done", "data": payload}),
                UiEvent::Error(message) => json!({"event": "error", "message": message}),
                UiEvent::SetupDone { ok, message } => {
                    json!({"event": "setup_done", "ok": ok, "message": message})
                }
            };
            self.write_line(&val.to_string());
        } else {
            match ev {
                UiEvent::Log { level, message } => {
                    if level == "raw" {
                        self.write_line(&message);
                    } else {
                        self.write_line(&format!("[{level}] {message}"));
                    }
                }
                UiEvent::Progress {
                    stage,
                    pct,
                    detail,
                    overall_pct,
                    overall_detail,
                } => {
                    let mut v = json!({
                        "stage": stage,
                        "pct": (pct * 10.0).round() / 10.0,
                        "detail": detail,
                    });
                    if let Some(op) = overall_pct {
                        v["overall_pct"] = json!((op * 10.0).round() / 10.0);
                    }
                    if let Some(od) = overall_detail {
                        v["overall_detail"] = json!(od);
                    }
                    self.write_line(&format!("@@PROGRESS {v}"));
                }
                UiEvent::Probe(payload) => {
                    self.write_line(&format!("@@PROBE_JSON {payload}"));
                }
                UiEvent::MergeReady(payload) => {
                    self.write_line(&format!("@@MERGE_READY {payload}"));
                }
                UiEvent::Done(payload) => {
                    if let Some(msg) = payload.get("message").and_then(|x| x.as_str()) {
                        self.write_line(&format!("[DONE] {msg}"));
                    }
                }
                UiEvent::Error(message) => {
                    eprintln!("[ERROR] {message}");
                }
                UiEvent::SetupDone { ok, message } => {
                    self.write_line(&format!("[{}] {message}", if ok { "OK" } else { "ERROR" }));
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct EventSink {
    inner: Arc<dyn EventListener>,
}

impl EventSink {
    pub fn console(json_mode: bool) -> Self {
        Self {
            inner: Arc::new(ConsoleEmitter::new(json_mode)),
        }
    }

    pub fn channel(tx: std::sync::mpsc::Sender<UiEvent>) -> Self {
        struct ChannelEmitter(Mutex<std::sync::mpsc::Sender<UiEvent>>);
        impl EventListener for ChannelEmitter {
            fn on_event(&self, ev: UiEvent) {
                if let Ok(tx) = self.0.lock() {
                    let _ = tx.send(ev);
                }
            }
        }
        Self {
            inner: Arc::new(ChannelEmitter(Mutex::new(tx))),
        }
    }

    pub fn log(&self, level: &str, msg: impl Into<String>) {
        self.inner.on_event(UiEvent::Log {
            level: level.to_string(),
            message: msg.into(),
        });
    }

    pub fn info(&self, msg: impl Into<String>) {
        self.log("INFO", msg);
    }

    pub fn warn(&self, msg: impl Into<String>) {
        self.log("WARN", msg);
    }

    pub fn progress(
        &self,
        stage: &str,
        pct: f64,
        detail: impl Into<String>,
        overall_pct: Option<f64>,
        overall_detail: Option<String>,
    ) {
        self.inner.on_event(UiEvent::Progress {
            stage: stage.to_string(),
            pct,
            detail: detail.into(),
            overall_pct,
            overall_detail,
        });
    }

    pub fn probe(&self, payload: Value) {
        self.inner.on_event(UiEvent::Probe(payload));
    }

    pub fn merge_ready(&self, payload: Value) {
        self.inner.on_event(UiEvent::MergeReady(payload));
    }

    pub fn done(&self, payload: Value) {
        self.inner.on_event(UiEvent::Done(payload));
    }

    pub fn error(&self, msg: impl Into<String>) {
        self.inner.on_event(UiEvent::Error(msg.into()));
    }

    pub fn setup_done(&self, ok: bool, msg: impl Into<String>) {
        self.inner.on_event(UiEvent::SetupDone {
            ok,
            message: msg.into(),
        });
    }
}
