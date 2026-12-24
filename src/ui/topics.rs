//! The topic list, and creating topics.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use egui::{Align, Layout, RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::task::Task;
use super::widgets::{self, fmt_count, fmt_opt_bytes};
use super::{Action, Ctx};
use crate::kafka::admin::{CreateTopicReq, TopicSummary};
use crate::kafka::groups::TopicPositions;

/// Height of one (collapsed) topic row.
const ROW_H: f32 = 24.0;
/// Space reserved for an expanded row before its contents were measured.
const PANEL_GUESS: f32 = 160.0;

#[derive(Default)]
pub struct TopicsPage {
    list: Task<Vec<TopicSummary>>,
    /// Consumer groups reading each topic (for the Consumers column).
    consumers: Task<BTreeMap<String, BTreeSet<String>>>,
    /// Expanded topics: their own offsets and each group's positions.
    expanded: BTreeMap<String, Task<TopicPositions>>,
    /// Measured height of each expanded row's panel.
    panel_h: HashMap<String, f32>,
    search: String,
    show_internal: bool,
    sort: (usize, bool),
    create: Option<CreateForm>,
}

/// Lays out a cell's normal one-line content in the row's top line, so
/// expanded (taller) rows keep their cells aligned with collapsed ones.
fn top_line<R>(ui: &mut Ui, add: impl FnOnce(&mut Ui) -> R) -> R {
    let w = ui.available_width();
    let h = ROW_H - 4.0;
    ui.allocate_ui_with_layout(egui::vec2(w, h), Layout::left_to_right(Align::Center), add)
        .inner
}

struct CreateForm {
    name: String,
    partitions: i32,
    rf: i32,
    configs: String,
    task: Task<()>,
}

impl TopicsPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.list.poll();
        self.consumers.poll();
        for t in self.expanded.values_mut() {
            t.poll();
        }
        if self.list.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            widgets::heading(ui, "Topics");
            if ui
                .add_enabled(!self.list.running(), egui::Button::new("Refresh"))
                .clicked()
            {
                self.refresh(cx);
            }
            if ui
                .add_enabled(!cx.read_only(), egui::Button::new("+ Create topic"))
                .on_disabled_hover_text("The cluster is read-only")
                .clicked()
            {
                self.create = Some(CreateForm {
                    name: String::new(),
                    partitions: 3,
                    rf: -1,
                    configs: String::new(),
                    task: Task::default(),
                });
            }
            if self.list.running() {
                ui.spinner();
            }
        });
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            widgets::search_box(ui, &mut self.search, "Search topics…", 280.0)
                .request_focus_once(ui);
            ui.checkbox(&mut self.show_internal, "Show internal topics");
        });
        ui.add_space(4.0);
        self.create_ui(ui, cx);
        if let Some(e) = self.list.err() {
            widgets::error_box(ui, e);
        }
        let Some(list) = self.list.ok() else {
            return;
        };
        let q = self.search.to_lowercase();
        let mut rows: Vec<&TopicSummary> = list
            .iter()
            .filter(|t| {
                (self.show_internal || !t.internal)
                    && (q.is_empty() || t.name.to_lowercase().contains(&q))
            })
            .collect();
        let (col, desc) = self.sort;
        rows.sort_by(|a, b| {
            let o = match col {
                1 => a.partitions.cmp(&b.partitions),
                2 => a.replication_factor.cmp(&b.replication_factor),
                3 => a.messages.cmp(&b.messages),
                4 => a.size.cmp(&b.size),
                5 => a.under_replicated.cmp(&b.under_replicated),
                6 => self
                    .consumer_count(&a.name)
                    .cmp(&self.consumer_count(&b.name)),
                _ => a.name.cmp(&b.name),
            };
            if desc { o.reverse() } else { o }
        });
        widgets::subtle(
            ui,
            format!(
                "{} of {} topics · click the arrow next to a topic to see which consumer groups read it and the offset each has reached",
                rows.len(),
                list.len()
            ),
        );
        let mut open = None;
        let mut produce = None;
        let mut toggle: Option<String> = None;
        let mut open_group: Option<String> = None;
        let mut refresh_one: Option<String> = None;
        let mut measured: Vec<(String, f32)> = vec![];
        let ro = cx.read_only();
        let headers = [
            "Name",
            "Partitions",
            "Replication",
            "Messages",
            "Size",
            "Under-replicated",
            "Consumers",
        ];
        let heights: Vec<f32> = rows
            .iter()
            .map(|t| {
                if self.expanded.contains_key(&t.name) {
                    ROW_H + self.panel_h.get(&t.name).copied().unwrap_or(PANEL_GUESS)
                } else {
                    ROW_H
                }
            })
            .collect();
        let pointer = ui.ctx().input(|i| i.pointer.interact_pos());
        TableBuilder::new(ui)
            .id_salt("topics")
            .striped(true)
            .resizable(true)
            .sense(egui::Sense::click())
            .cell_layout(Layout::left_to_right(Align::Min))
            .column(Column::initial(360.0).at_least(150.0).clip(true))
            .columns(Column::initial(100.0), 6)
            .column(Column::remainder())
            .header(24.0, |mut h| {
                for (i, t) in headers.iter().enumerate() {
                    h.col(|ui| {
                        let arrow = if self.sort.0 == i {
                            if self.sort.1 { " ▼" } else { " ▲" }
                        } else {
                            ""
                        };
                        if ui
                            .add(
                                egui::Button::new(RichText::new(format!("{t}{arrow}")).strong())
                                    .frame(false),
                            )
                            .clicked()
                        {
                            self.sort = if self.sort.0 == i {
                                (i, !self.sort.1)
                            } else {
                                (i, i != 0)
                            };
                        }
                    });
                }
                h.col(|_| {});
            })
            .body(|body| {
                body.heterogeneous_rows(heights.into_iter(), |mut r| {
                    let t = rows[r.index()];
                    let is_open = self.expanded.contains_key(&t.name);
                    let mut row_left = 0.0;
                    let mut row_top = 0.0;
                    r.col(|ui| {
                        row_left = ui.max_rect().left();
                        row_top = ui.max_rect().top();
                        top_line(ui, |ui| {
                            // Painted triangle (the default fonts have no ▶ glyph).
                            let (rect, resp) = ui
                                .allocate_exact_size(egui::vec2(16.0, 16.0), egui::Sense::click());
                            let resp = resp.on_hover_text(if is_open {
                                "Hide consumer groups"
                            } else {
                                "Show consumer groups and their offsets"
                            });
                            if ui.is_rect_visible(rect) {
                                let mut icon = resp.clone();
                                icon.rect = rect.shrink(2.0);
                                egui::collapsing_header::paint_default_icon(
                                    ui,
                                    if is_open { 1.0 } else { 0.0 },
                                    &icon,
                                );
                            }
                            if resp.clicked() {
                                toggle = Some(t.name.clone());
                            }
                            let mut txt = RichText::new(&t.name).monospace();
                            if t.internal {
                                txt = txt.color(widgets::muted(ui));
                            }
                            ui.add(egui::Label::new(txt).truncate().selectable(false));
                            if !t.error.is_empty() {
                                ui.label(RichText::new("(!)").color(widgets::err_color(ui)))
                                    .on_hover_text(&t.error);
                            }
                        });
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| ui.label(t.partitions.to_string()));
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| ui.label(t.replication_factor.to_string()));
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| {
                            ui.label(fmt_count(t.messages))
                                .on_hover_text("Approximate: end offset minus start offset")
                        });
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| ui.label(fmt_opt_bytes(t.size)));
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| {
                            if t.under_replicated > 0 {
                                ui.label(
                                    RichText::new(t.under_replicated.to_string())
                                        .color(widgets::warn_color(ui)),
                                )
                            } else {
                                ui.label(RichText::new("0").color(widgets::muted(ui)))
                            }
                        });
                    });
                    r.col(|ui| {
                        top_line(ui, |ui| self.consumer_count_ui(ui, &t.name));
                    });
                    // The last cell is drawn last, so the expanded panel is
                    // painted over the stripes of the cells to its left.
                    r.col(|ui| {
                        top_line(ui, |ui| {
                            if !ro && ui.small_button("Produce").clicked() {
                                produce = Some(t.name.clone());
                            }
                        });
                        if let Some(task) = self.expanded.get(&t.name) {
                            let cell = ui.max_rect();
                            let panel = egui::Rect::from_min_max(
                                egui::pos2(row_left, row_top + ROW_H),
                                egui::pos2(cell.right(), cell.bottom()),
                            );
                            let h = consumers_panel(
                                ui,
                                panel,
                                &t.name,
                                task,
                                &mut open_group,
                                &mut refresh_one,
                            );
                            measured.push((t.name.clone(), h));
                        }
                    });
                    // Clicks inside an expanded panel do not open the topic.
                    let on_top_line = pointer.is_none_or(|p| p.y <= row_top + ROW_H);
                    if r.response().clicked()
                        && produce.is_none()
                        && toggle.is_none()
                        && on_top_line
                    {
                        open = Some(t.name.clone());
                    }
                });
            });
        for (name, h) in measured {
            let old = self.panel_h.get(&name).copied().unwrap_or(PANEL_GUESS);
            if (old - h).abs() > 0.5 {
                self.panel_h.insert(name, h);
                cx.egui.request_repaint();
            }
        }
        if let Some(name) = toggle {
            if self.expanded.remove(&name).is_none() {
                let mut task = Task::default();
                Self::load_consumers(&mut task, cx, &name);
                self.expanded.insert(name, task);
            }
        }
        if let Some(name) = refresh_one {
            if let Some(task) = self.expanded.get_mut(&name) {
                Self::load_consumers(task, cx, &name);
            }
        }
        if let Some(g) = open_group {
            cx.actions.push(Action::OpenGroup(g));
            return;
        }
        if let Some(t) = produce {
            cx.actions.push(Action::ProduceTo(t));
        } else if let Some(t) = open {
            cx.actions.push(Action::OpenTopic(t));
        }
    }

    fn create_ui(&mut self, _ui: &mut Ui, cx: &mut Ctx) {
        let Some(f) = &mut self.create else { return };
        if f.task.poll() {
            match &f.task.result {
                Some(Ok(())) => {
                    cx.toast(format!("Topic {} created", f.name.trim()));
                    let name = f.name.trim().to_string();
                    self.create = None;
                    self.refresh(cx);
                    cx.actions.push(Action::OpenTopic(name));
                    return;
                }
                _ => {}
            }
        }
        let mut close = false;
        egui::Modal::new(egui::Id::unique("create-topic")).show(&cx.egui, |ui| {
            ui.set_width(420.0);
            ui.label(RichText::new("Create topic").strong().size(16.0));
            egui::Grid::new("ct").num_columns(2).spacing([12.0, 8.0]).show(ui, |ui| {
                ui.label("Name");
                ui.add(egui::TextEdit::singleline(&mut f.name).desired_width(280.0)).request_focus_once(ui);
                ui.end_row();
                ui.label("Partitions");
                ui.horizontal(|ui| {
                    ui.add(egui::DragValue::new(&mut f.partitions).range(-1..=10000));
                    widgets::subtle(ui, "-1 = broker default");
                });
                ui.end_row();
                ui.label("Replication factor");
                ui.horizontal(|ui| {
                    ui.add(egui::DragValue::new(&mut f.rf).range(-1..=32));
                    widgets::subtle(ui, "-1 = broker default");
                });
                ui.end_row();
                ui.label("Configs");
                ui.add(egui::TextEdit::multiline(&mut f.configs).hint_text("key=value per line, e.g.\nretention.ms=604800000\ncleanup.policy=compact").desired_rows(3).desired_width(280.0));
                ui.end_row();
            });
            if let Some(e) = f.task.err() {
                widgets::error_box(ui, e);
            }
            ui.horizontal(|ui| {
                if widgets::primary_button(ui, "Create").clicked() && !f.task.running() {
                    let req = CreateTopicReq {
                        name: f.name.trim().to_string(),
                        partitions: f.partitions,
                        replication_factor: f.rf as i16,
                        configs: f.configs.lines().filter_map(|l| l.split_once('=')).map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).collect(),
                    };
                    let conn = cx.conn.clone();
                    f.task = Task::spawn(&cx.egui, move || conn.create_topic(&req));
                }
                if ui.button("Cancel").clicked() {
                    close = true;
                }
                if f.task.running() {
                    ui.spinner();
                }
            });
        });
        if close {
            self.create = None;
        }
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        self.list.respawn(&cx.egui, move || conn.list_topics());
        let conn = cx.conn.clone();
        self.consumers
            .respawn(&cx.egui, move || conn.consumer_groups_by_topic());
        let names: Vec<String> = self.expanded.keys().cloned().collect();
        for name in names {
            if let Some(task) = self.expanded.get_mut(&name) {
                Self::load_consumers(task, cx, &name);
            }
        }
    }

    fn load_consumers(task: &mut Task<TopicPositions>, cx: &Ctx, topic: &str) {
        let conn = cx.conn.clone();
        let topic = topic.to_string();
        task.respawn(&cx.egui, move || conn.topic_positions(&topic));
    }

    /// Number of consumer groups reading a topic (0 while unknown).
    fn consumer_count(&self, topic: &str) -> usize {
        self.consumers
            .ok()
            .and_then(|m| m.get(topic))
            .map_or(0, |s| s.len())
    }

    fn consumer_count_ui(&self, ui: &mut Ui, topic: &str) {
        if let Some(e) = self.consumers.err() {
            ui.label(RichText::new("?").color(widgets::muted(ui)))
                .on_hover_text(format!("Consumer groups unavailable: {e}"));
            return;
        }
        let Some(m) = self.consumers.ok() else {
            if self.consumers.running() {
                ui.label(RichText::new("…").color(widgets::muted(ui)));
            }
            return;
        };
        match m.get(topic) {
            Some(gs) if !gs.is_empty() => {
                let names: Vec<&str> = gs.iter().take(15).map(|s| s.as_str()).collect();
                let more = gs.len().saturating_sub(names.len());
                let mut tip = names.join("\n");
                if more > 0 {
                    tip.push_str(&format!("\n… and {more} more"));
                }
                ui.label(RichText::new(gs.len().to_string()).strong())
                    .on_hover_text(tip);
            }
            _ => {
                ui.label(RichText::new("0").color(widgets::muted(ui)));
            }
        }
    }
}

/// Draws an expanded row's consumer groups inside `panel` (which spans the
/// whole table width) and returns the height the contents need.
fn consumers_panel(
    ui: &mut Ui,
    panel: egui::Rect,
    topic: &str,
    task: &Task<TopicPositions>,
    open_group: &mut Option<String>,
    refresh: &mut Option<String>,
) -> f32 {
    let inner = panel.shrink2(egui::vec2(10.0, 4.0));
    let clip = panel.intersect(ui.clip_rect().expand2(egui::vec2(panel.width(), 0.0)));
    // A layer above the table, so the table's column resize lines are not
    // drawn across the panel and cannot be dragged from inside it.
    let layer = egui::LayerId::new(
        egui::Order::Middle,
        egui::Id::unique(("topic-consumers", topic)),
    );
    let mut child = ui.new_child(
        egui::UiBuilder::new()
            .layer_id(layer)
            .max_rect(inner)
            .layout(Layout::top_down(Align::Min)),
    );
    child.set_clip_rect(clip);
    child
        .painter()
        .rect_filled(panel.shrink(1.0), 4.0, child.visuals().panel_fill);
    child
        .painter()
        .rect_filled(panel.shrink(1.0), 4.0, child.visuals().faint_bg_color);
    // Takes clicks and drags on the panel's empty space, so they neither
    // open the topic nor resize a column.
    let _ = child.interact(
        panel,
        child.scope_id().with("bg"),
        egui::Sense::click_and_drag(),
    );
    let ui = &mut child;
    ui.horizontal(|ui| {
        match task.ok() {
            Some(tp) => {
                let clients: usize = tp.groups.iter().map(|c| c.clients.len()).sum();
                ui.label(
                    RichText::new(format!(
                        "End offset {} · {} consumer group(s) · {} client(s) reading",
                        fmt_count(tp.end_total()),
                        tp.groups.len(),
                        clients
                    ))
                    .strong(),
                );
            }
            None => {
                ui.label(RichText::new("Offsets and consumer groups").strong());
            }
        }
        if ui
            .add_enabled(!task.running(), egui::Button::new("Refresh").small())
            .clicked()
        {
            *refresh = Some(topic.to_string());
        }
        if task.running() {
            ui.spinner();
        }
    });
    if let Some(e) = task.err() {
        widgets::error_box(ui, e);
    } else if let Some(tp) = task.ok() {
        topic_offsets(ui, topic, tp);
        let cs = &tp.groups;
        if cs.is_empty() {
            widgets::subtle(
                ui,
                "No consumer group is reading this topic. (Readers that do not use a consumer group are not visible to Kafka.)",
            );
        }
        for c in cs {
            super::consumers::group_card(ui, c, topic, open_group);
        }
    } else {
        widgets::subtle(ui, "Loading…");
    }
    ui.min_rect().height() + 12.0
}

trait FocusOnce {
    fn request_focus_once(self, ui: &Ui) -> Self;
}

impl FocusOnce for egui::Response {
    /// Focuses the widget the first time it is shown.
    fn request_focus_once(self, ui: &Ui) -> Self {
        let id = self.id.with("focused-once");
        if !ui.data(|d| d.get_temp::<bool>(id).unwrap_or(false)) {
            self.request_focus();
            ui.data_mut(|d| d.insert_temp(id, true));
        }
        self
    }
}

/// The topic's own offsets: where each partition starts and ends (the end
/// offset is the offset the next message will get).
fn topic_offsets(ui: &mut Ui, topic: &str, tp: &TopicPositions) {
    egui::Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.horizontal(|ui| {
            ui.label(RichText::new("Topic offsets").strong().monospace());
            widgets::subtle(
                ui,
                "end offset = offset of the next message; start offset = oldest message still kept",
            );
        });
        egui::Grid::new(("topic-offsets", topic))
            .striped(true)
            .num_columns(4)
            .spacing([24.0, 3.0])
            .show(ui, |ui| {
                for h in ["Partition", "Start offset", "End offset", "Messages"] {
                    ui.strong(h);
                }
                ui.end_row();
                for (p, start, end) in &tp.partitions {
                    ui.label(p.to_string());
                    ui.label(fmt_count(*start));
                    ui.label(RichText::new(fmt_count(*end)).monospace().strong());
                    ui.label(fmt_count((end - start).max(0)));
                    ui.end_row();
                }
                if tp.partitions.len() > 1 {
                    ui.label(RichText::new("Total").strong());
                    ui.label(fmt_count(tp.partitions.iter().map(|p| p.1).sum()));
                    ui.label(
                        RichText::new(fmt_count(tp.end_total()))
                            .monospace()
                            .strong(),
                    );
                    ui.label(fmt_count(
                        tp.partitions.iter().map(|p| (p.2 - p.1).max(0)).sum(),
                    ));
                    ui.end_row();
                }
            });
    });
}
