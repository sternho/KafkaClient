//! Browsing, live tail and searching messages.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::Ctx;
use super::widgets::{self, combo, combo_labeled, fmt_count, fmt_time};
use crate::kafka::codec::{DISPLAY_FORMATS, Decoded};
use crate::kafka::consume::{ConsumeReq, Event, Message, PartitionRange, Start};
use crate::kafka::filter::{FIELDS, Filter, FilterSet, OPS};

const STARTS: [(&str, &str); 5] = [
    ("lastN", "Latest N per partition"),
    ("earliest", "From the beginning"),
    ("latest", "New messages only (live)"),
    ("offset", "From an offset"),
    ("timestamp", "From a date / time"),
];

struct Running {
    rx: Receiver<Event>,
    stop: Arc<AtomicBool>,
}

pub struct MessagesPage {
    start: String,
    limit: usize,
    offset: i64,
    from: String,
    until: String,
    partitions: String,
    key_format: String,
    value_format: String,
    live: bool,
    search: String,
    show_filters: bool,
    filters: Vec<Filter>,
    or: bool,
    key_hint: bool,
    max_scan: String,

    running: Option<Running>,
    messages: Vec<Message>,
    ranges: Vec<PartitionRange>,
    status: String,
    error: String,
    scanned: u64,
    matched: u64,
    newest_first: bool,
    selected: Option<usize>,
    detail_tab: u8,
    table_filter: String,
}

impl Drop for MessagesPage {
    fn drop(&mut self) {
        if let Some(r) = &self.running {
            r.stop.store(true, Ordering::Relaxed);
        }
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl MessagesPage {
    pub fn new() -> Self {
        MessagesPage {
            start: "lastN".into(),
            limit: 50,
            offset: 0,
            from: widgets::fmt_input_time(now_ms() - 3_600_000),
            until: widgets::fmt_input_time(now_ms() + 60_000),
            partitions: String::new(),
            key_format: "auto".into(),
            value_format: "auto".into(),
            live: false,
            search: String::new(),
            show_filters: false,
            filters: vec![],
            or: false,
            key_hint: false,
            max_scan: String::new(),
            running: None,
            messages: vec![],
            ranges: vec![],
            status: String::new(),
            error: String::new(),
            scanned: 0,
            matched: 0,
            newest_first: true,
            selected: None,
            detail_tab: 0,
            table_filter: String::new(),
        }
    }

    fn is_search(&self) -> bool {
        !self.search.trim().is_empty() || !self.filters.is_empty()
    }

    fn build(&self) -> Result<ConsumeReq, String> {
        let mut fs = FilterSet {
            or: self.or,
            filters: self.filters.clone(),
        };
        if !self.search.trim().is_empty() {
            let text = Filter {
                field: "any".into(),
                op: "contains".into(),
                value: self.search.trim().to_string(),
                ..Default::default()
            };
            if fs.or && !fs.filters.is_empty() {
                // "text AND (a OR b)" cannot be expressed; keep it simple.
                return Err("use either the search box or OR conditions, not both".into());
            }
            fs.filters.insert(0, text);
        }
        let start = match self.start.as_str() {
            "earliest" => Start::Earliest,
            "latest" => Start::Latest,
            "offset" => Start::Offset,
            "timestamp" => Start::Timestamp,
            _ => Start::LastN,
        };
        let partitions: Vec<i32> = self
            .partitions
            .split([',', ' '])
            .filter(|s| !s.trim().is_empty())
            .map(|s| {
                s.trim()
                    .parse::<i32>()
                    .map_err(|_| format!("invalid partition {s:?}"))
            })
            .collect::<Result<_, _>>()?;
        let mut r = ConsumeReq {
            start,
            offset: self.offset,
            partitions,
            limit: self.limit.max(1),
            max_scan: self.max_scan.trim().parse().unwrap_or(0),
            live: self.live,
            key_format: self.key_format.clone(),
            value_format: self.value_format.clone(),
            filters: fs,
            key_partition_hint: self.key_hint,
            ..Default::default()
        };
        if start == Start::Timestamp {
            r.timestamp = widgets::parse_time(&self.from)
                .ok_or("enter the From date/time as YYYY-MM-DD HH:MM:SS")?;
            if !self.until.trim().is_empty() {
                r.end_timestamp = widgets::parse_time(&self.until)
                    .ok_or("enter the Until date/time as YYYY-MM-DD HH:MM:SS")?;
            }
        }
        r.validate().map_err(|e| format!("{e:#}"))?;
        Ok(r)
    }

    fn run(&mut self, cx: &Ctx, topic: &str) {
        self.stop();
        let req = match self.build() {
            Ok(r) => r,
            Err(e) => {
                self.error = e;
                return;
            }
        };
        self.error.clear();
        self.messages.clear();
        self.ranges.clear();
        self.selected = None;
        self.scanned = 0;
        self.matched = 0;
        self.status = "Starting…".into();
        let (tx, rx) = channel();
        let stop = Arc::new(AtomicBool::new(false));
        let conn = cx.conn.clone();
        let topic = topic.to_string();
        let stop2 = stop.clone();
        let ctx = cx.egui.clone();
        std::thread::spawn(move || {
            conn.consume(&topic, req, &stop2, &mut |e| {
                let _ = tx.send(e);
                ctx.request_repaint_after(Duration::from_millis(100));
            });
            ctx.request_repaint();
        });
        self.running = Some(Running { rx, stop });
    }

    fn stop(&mut self) {
        if let Some(r) = &self.running {
            r.stop.store(true, Ordering::Relaxed);
        }
    }

    fn poll(&mut self, ctx: &egui::Context) {
        let Some(r) = &self.running else { return };
        let mut finished = false;
        for _ in 0..20_000 {
            match r.rx.try_recv() {
                Ok(Event::Meta(m)) => self.ranges = m,
                Ok(Event::Message(m)) => {
                    self.messages.push(*m);
                    self.matched = self.messages.len() as u64;
                }
                Ok(Event::Progress {
                    scanned,
                    matched,
                    elapsed_ms,
                }) => {
                    self.scanned = scanned;
                    self.matched = matched;
                    self.status = format!(
                        "Reading… scanned {} · matched {} · {:.1}s",
                        fmt_count(scanned as i64),
                        fmt_count(matched as i64),
                        elapsed_ms as f64 / 1000.0
                    );
                }
                Ok(Event::Done {
                    reason,
                    scanned,
                    matched,
                    elapsed_ms,
                }) => {
                    self.scanned = scanned;
                    self.matched = matched;
                    let why = match reason.as_str() {
                        "limit" => "limit reached",
                        "maxScan" => "scan limit reached",
                        "timeout" => "stopped after 30 minutes",
                        "stopped" => "stopped",
                        _ => "end of range",
                    };
                    self.status = format!(
                        "Done ({why}): scanned {} · matched {} · {:.1}s",
                        fmt_count(scanned as i64),
                        fmt_count(matched as i64),
                        elapsed_ms as f64 / 1000.0
                    );
                    finished = true;
                }
                Ok(Event::Error(e)) => {
                    self.error = e;
                    self.status.clear();
                    finished = true;
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => break,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    finished = true;
                    break;
                }
            }
        }
        if finished {
            self.running = None;
        } else {
            ctx.request_repaint_after(Duration::from_millis(250));
        }
    }

    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx, topic: &str, partitions: usize) {
        self.poll(&cx.egui);
        let running = self.running.is_some();
        // ----- controls -----
        ui.horizontal_wrapped(|ui| {
            ui.label("Start");
            combo_labeled(ui, "start", &mut self.start, &STARTS, 190.0);
            match self.start.as_str() {
                "lastN" | "earliest" | "offset" | "latest" => {
                    ui.label(if self.start == "lastN" {
                        "N"
                    } else {
                        "Max messages"
                    });
                    ui.add(
                        egui::DragValue::new(&mut self.limit)
                            .range(1..=crate::kafka::consume::MAX_LIMIT),
                    );
                }
                _ => {}
            }
            if self.start == "offset" {
                ui.label("Offset");
                ui.add(egui::DragValue::new(&mut self.offset).range(0..=i64::MAX));
            }
            if self.start == "timestamp" {
                ui.label("Max messages");
                ui.add(
                    egui::DragValue::new(&mut self.limit)
                        .range(1..=crate::kafka::consume::MAX_LIMIT),
                );
            }
            ui.label("Partitions");
            ui.add(
                egui::TextEdit::singleline(&mut self.partitions)
                    .hint_text(if partitions > 0 {
                        format!("all (0–{})", partitions - 1)
                    } else {
                        "all".into()
                    })
                    .desired_width(90.0),
            );
            ui.label("Key");
            combo(ui, "kf", &mut self.key_format, &DISPLAY_FORMATS, 80.0);
            ui.label("Value");
            combo(ui, "vf", &mut self.value_format, &DISPLAY_FORMATS, 80.0);
            if self.start != "latest" && self.start != "timestamp" {
                ui.checkbox(&mut self.live, "Keep following")
                    .on_hover_text("Keep waiting for new messages (stops after 30 minutes)");
            }
        });
        let searching = self.is_search();
        if self.start == "timestamp" || searching {
            ui.horizontal_wrapped(|ui| {
                if self.start != "timestamp" && self.start != "latest" {
                    ui.label(
                        RichText::new("A search needs a date/time range:")
                            .color(widgets::warn_color(ui)),
                    );
                    if ui.small_button("Use From / Until").clicked() {
                        self.start = "timestamp".into();
                    }
                } else if self.start == "timestamp" {
                    ui.label("From");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.from)
                            .hint_text("YYYY-MM-DD HH:MM:SS")
                            .desired_width(150.0),
                    );
                    ui.label("Until");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.until)
                            .hint_text(if searching {
                                "required for a search"
                            } else {
                                "optional"
                            })
                            .desired_width(150.0),
                    );
                    for (label, ms) in [
                        ("15 min", 15 * 60_000),
                        ("1 h", 3_600_000),
                        ("24 h", 86_400_000),
                        ("7 d", 7 * 86_400_000),
                    ] {
                        if ui
                            .small_button(label)
                            .on_hover_text(format!("The last {label}"))
                            .clicked()
                        {
                            self.from = widgets::fmt_input_time(now_ms() - ms);
                            self.until = widgets::fmt_input_time(now_ms() + 60_000);
                        }
                    }
                    widgets::subtle(ui, "local time");
                }
            });
        }
        ui.horizontal(|ui| {
            let r = ui.add(
                egui::TextEdit::singleline(&mut self.search)
                    .hint_text("Search key, value and headers… (Enter)")
                    .desired_width(ui.available_width() - 260.0),
            );
            if r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) && !running {
                self.run(cx, topic);
            }
            let ftext = if self.filters.is_empty() {
                "Filters".to_string()
            } else {
                format!("Filters ({})", self.filters.len())
            };
            if ui.selectable_label(self.show_filters, ftext).clicked() {
                self.show_filters = !self.show_filters;
            }
            if running {
                if widgets::danger_button(ui, "Stop").clicked() {
                    self.stop();
                }
                ui.spinner();
            } else if widgets::primary_button(ui, "Start").clicked() {
                self.run(cx, topic);
            }
        });
        if self.show_filters {
            self.filters_ui(ui);
        }
        if !self.error.is_empty() {
            widgets::error_box(ui, &self.error.clone());
        }
        // ----- status and tools -----
        ui.horizontal(|ui| {
            if !self.status.is_empty() {
                ui.label(RichText::new(&self.status).color(widgets::muted(ui)));
            }
            if !self.ranges.is_empty() && running {
                let total: i64 = self.ranges.iter().map(|r| (r.end - r.start).max(0)).sum();
                widgets::subtle(
                    ui,
                    format!(
                        "· range {} message(s) in {} partition(s)",
                        fmt_count(total),
                        self.ranges.len()
                    ),
                );
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.add_enabled_ui(!self.messages.is_empty(), |ui| {
                    if ui.button("Export CSV").clicked() {
                        self.export(cx, topic, false);
                    }
                    if ui.button("Export JSON").clicked() {
                        self.export(cx, topic, true);
                    }
                });
                if ui
                    .button(if self.newest_first {
                        "Newest first"
                    } else {
                        "Oldest first"
                    })
                    .clicked()
                {
                    self.newest_first = !self.newest_first;
                }
                ui.add(
                    egui::TextEdit::singleline(&mut self.table_filter)
                        .hint_text("filter results")
                        .desired_width(140.0),
                );
            });
        });
        // ----- results -----
        let mut order: Vec<usize> = (0..self.messages.len()).collect();
        order.sort_by(|a, b| {
            let (x, y) = (&self.messages[*a], &self.messages[*b]);
            let o = x
                .timestamp
                .cmp(&y.timestamp)
                .then(x.partition.cmp(&y.partition))
                .then(x.offset.cmp(&y.offset));
            if self.newest_first { o.reverse() } else { o }
        });
        let tf = self.table_filter.to_lowercase();
        if !tf.is_empty() {
            order.retain(|i| {
                let m = &self.messages[*i];
                m.key.text.to_lowercase().contains(&tf) || m.value.text.to_lowercase().contains(&tf)
            });
        }
        if self.selected.is_some_and(|s| s >= self.messages.len()) {
            self.selected = None;
        }
        if let Some(sel) = self.selected {
            let m = self.messages[sel].clone();
            egui::Panel::bottom("msg-detail")
                .resizable(true)
                .default_size(260.0)
                .min_size(120.0)
                .show(ui, |ui| {
                    self.detail_ui(ui, &m);
                });
        }
        if self.messages.is_empty() && !running && self.status.is_empty() && self.error.is_empty() {
            widgets::info_box(
                ui,
                "Choose where to start and press Start. Browsing never joins a consumer group, so real consumers are not affected.",
            );
            return;
        }
        let mut clicked = None;
        let sel = self.selected;
        TableBuilder::new(ui)
            .id_salt("messages")
            .striped(true)
            .resizable(true)
            .sense(egui::Sense::click())
            .column(Column::initial(60.0))
            .column(Column::initial(90.0))
            .column(Column::initial(170.0))
            .column(Column::initial(180.0).clip(true))
            .column(Column::remainder().clip(true))
            .column(Column::initial(70.0))
            .header(22.0, |mut h| {
                for t in ["Part.", "Offset", "Timestamp", "Key", "Value", "Size"] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|body| {
                body.rows(21.0, order.len(), |mut r| {
                    let idx = order[r.index()];
                    let m = &self.messages[idx];
                    r.set_selected(sel == Some(idx));
                    r.col(|ui| {
                        ui.label(m.partition.to_string());
                    });
                    r.col(|ui| {
                        ui.monospace(m.offset.to_string());
                    });
                    r.col(|ui| {
                        ui.label(RichText::new(fmt_time(m.timestamp)).small());
                    });
                    r.col(|ui| cell(ui, &m.key, 60));
                    r.col(|ui| cell(ui, &m.value, 300));
                    r.col(|ui| {
                        ui.label(
                            RichText::new(widgets::fmt_bytes(m.size as i64))
                                .small()
                                .color(widgets::muted(ui)),
                        );
                    });
                    if r.response().clicked() {
                        clicked = Some(idx);
                    }
                });
            });
        if let Some(i) = clicked {
            self.selected = if self.selected == Some(i) {
                None
            } else {
                Some(i)
            };
        }
    }

    fn filters_ui(&mut self, ui: &mut Ui) {
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label("Match");
                ui.radio_value(&mut self.or, false, "all conditions (AND)");
                ui.radio_value(&mut self.or, true, "any condition (OR)");
            });
            let mut remove = None;
            let field_opts: Vec<(&str, &str)> = FIELDS.iter().map(|f| (*f, *f)).collect();
            for (i, f) in self.filters.iter_mut().enumerate() {
                ui.horizontal(|ui| {
                    combo_labeled(ui, ("ff", i), &mut f.field, &field_opts, 80.0);
                    if f.field == "header" {
                        ui.add(egui::TextEdit::singleline(&mut f.header).hint_text("header name (any)").desired_width(120.0));
                    }
                    combo_labeled(ui, ("fo", i), &mut f.op, &OPS, 150.0);
                    if f.op.starts_with("json") {
                        ui.add(egui::TextEdit::singleline(&mut f.path).hint_text("path e.g. user.id or items[0].sku").desired_width(180.0).font(egui::TextStyle::Monospace));
                    }
                    if !f.op.contains("xists") {
                        ui.add(egui::TextEdit::singleline(&mut f.value).hint_text("value").desired_width(220.0).font(egui::TextStyle::Monospace));
                        ui.checkbox(&mut f.case_sensitive, "Aa").on_hover_text("Case sensitive");
                    }
                    if ui.button("×").on_hover_text("Remove").clicked() {
                        remove = Some(i);
                    }
                });
            }
            if let Some(i) = remove {
                self.filters.remove(i);
            }
            ui.horizontal(|ui| {
                if ui.button("+ Add condition").clicked() {
                    self.filters.push(Filter::default());
                }
                ui.label("Stop after scanning");
                ui.add(egui::TextEdit::singleline(&mut self.max_scan).hint_text("no limit").desired_width(90.0));
                ui.label("messages");
                ui.checkbox(&mut self.key_hint, "Scan only the key's partition").on_hover_text(
                    "With a case-sensitive \"key equals\" condition, only scan the partition the key hashes to with the Java client's default partitioner (murmur2). Much faster, but only correct for producers that use that partitioner.",
                );
            });
        });
    }

    fn detail_ui(&mut self, ui: &mut Ui, m: &Message) {
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(format!(
                    "Partition {} · offset {} · {}",
                    m.partition,
                    m.offset,
                    fmt_time(m.timestamp)
                ))
                .strong(),
            );
            for (i, t) in ["Value", "Key", "Headers", "Metadata"].iter().enumerate() {
                let label = if i == 2 {
                    format!("Headers ({})", m.headers.len())
                } else {
                    t.to_string()
                };
                if ui
                    .selectable_label(self.detail_tab == i as u8, label)
                    .clicked()
                {
                    self.detail_tab = i as u8;
                }
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("×").clicked() {
                    self.selected = None;
                }
                if ui.button("Copy as JSON").clicked() {
                    ui.ctx().copy_text(
                        serde_json::to_string_pretty(&message_json(m)).unwrap_or_default(),
                    );
                }
                let d = if self.detail_tab == 1 {
                    &m.key
                } else {
                    &m.value
                };
                if ui.button("Copy").clicked() {
                    ui.ctx().copy_text(d.text.clone());
                }
            });
        });
        ui.separator();
        match self.detail_tab {
            0 | 1 => {
                let d = if self.detail_tab == 1 {
                    &m.key
                } else {
                    &m.value
                };
                let mut info = format!("format: {}", d.format);
                if let Some(id) = d.schema_id {
                    info.push_str(&format!(" · schema id {id}"));
                }
                if !d.schema_type.is_empty() {
                    info.push_str(&format!(" · {}", d.schema_type));
                }
                if !d.schema_info.is_empty() {
                    info.push_str(&format!(" · {}", d.schema_info));
                }
                widgets::subtle(ui, info);
                if !d.error.is_empty() {
                    ui.label(RichText::new(&d.error).color(widgets::warn_color(ui)));
                }
                let text = if d.null {
                    "(null)".to_string()
                } else if d.format == "json" {
                    widgets::pretty(&d.text)
                } else {
                    d.text.clone()
                };
                let mut s = text.as_str();
                egui::ScrollArea::both()
                    .id_salt("detail-text")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.add(
                            egui::TextEdit::multiline(&mut s)
                                .code_editor()
                                .desired_width(f32::INFINITY),
                        );
                    });
            }
            2 => {
                egui::ScrollArea::vertical()
                    .id_salt("detail-headers")
                    .show(ui, |ui| {
                        egui::Grid::new("hdrs")
                            .striped(true)
                            .num_columns(2)
                            .show(ui, |ui| {
                                for (k, v) in &m.headers {
                                    ui.monospace(k);
                                    ui.add(egui::Label::new(RichText::new(v).monospace()).wrap());
                                    ui.end_row();
                                }
                            });
                        if m.headers.is_empty() {
                            widgets::subtle(ui, "No headers");
                        }
                    });
            }
            _ => {
                egui::Grid::new("meta").num_columns(2).show(ui, |ui| {
                    widgets::kv(ui, "Partition", m.partition.to_string());
                    widgets::kv(ui, "Offset", m.offset.to_string());
                    widgets::kv(
                        ui,
                        "Timestamp",
                        format!("{} ({})", fmt_time(m.timestamp), m.timestamp),
                    );
                    widgets::kv(ui, "Size", widgets::fmt_bytes(m.size as i64));
                    widgets::kv(ui, "Key format", m.key.format);
                    widgets::kv(ui, "Value format", m.value.format);
                });
            }
        }
    }

    fn export(&self, cx: &mut Ctx, topic: &str, json: bool) {
        let ext = if json { "json" } else { "csv" };
        let safe: String = topic
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let Some(path) = rfd::FileDialog::new()
            .set_file_name(format!("{safe}.{ext}"))
            .add_filter(ext, &[ext])
            .save_file()
        else {
            return;
        };
        let res = if json {
            let arr: Vec<serde_json::Value> = self.messages.iter().map(message_json).collect();
            serde_json::to_string_pretty(&arr)
                .map_err(|e| e.to_string())
                .and_then(|s| std::fs::write(&path, s).map_err(|e| e.to_string()))
        } else {
            let mut s = String::from("partition,offset,timestamp,key,value,headers\n");
            for m in &self.messages {
                let h = serde_json::to_string(
                    &m.headers
                        .iter()
                        .map(|(k, v)| serde_json::json!({ "key": k, "value": v }))
                        .collect::<Vec<_>>(),
                )
                .unwrap_or_default();
                s.push_str(&format!(
                    "{},{},{},{},{},{}\n",
                    m.partition,
                    m.offset,
                    widgets::fmt_time(m.timestamp),
                    csv(if m.key.null { "" } else { &m.key.text }),
                    csv(if m.value.null { "" } else { &m.value.text }),
                    csv(&h)
                ));
            }
            // A BOM so Excel reads UTF-8 correctly.
            std::fs::write(&path, format!("\u{feff}{s}")).map_err(|e| e.to_string())
        };
        match res {
            Ok(()) => cx.toast(format!(
                "Saved {} message(s) to {}",
                self.messages.len(),
                path.display()
            )),
            Err(e) => cx.toast(format!("Export failed: {e}")),
        }
    }
}

fn csv(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn decoded_json(d: &Decoded) -> serde_json::Value {
    if d.null {
        return serde_json::Value::Null;
    }
    if d.format == "json"
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(&d.text)
    {
        return v;
    }
    serde_json::Value::String(d.text.clone())
}

fn message_json(m: &Message) -> serde_json::Value {
    serde_json::json!({
        "partition": m.partition,
        "offset": m.offset,
        "timestamp": m.timestamp,
        "key": decoded_json(&m.key),
        "value": decoded_json(&m.value),
        "headers": m.headers.iter().map(|(k, v)| serde_json::json!({ "key": k, "value": v })).collect::<Vec<_>>(),
    })
}

fn cell(ui: &mut Ui, d: &Decoded, max: usize) {
    if d.null {
        ui.label(RichText::new("null").italics().color(widgets::muted(ui)));
        return;
    }
    let mut t = RichText::new(widgets::ellipsis(&d.text, max)).monospace();
    if !d.error.is_empty() {
        t = t.color(widgets::warn_color(ui));
    }
    ui.add(egui::Label::new(t).truncate().selectable(false));
}
