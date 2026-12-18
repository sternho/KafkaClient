//! The topic list, and creating topics.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::task::Task;
use super::widgets::{self, fmt_count, fmt_opt_bytes};
use super::{Action, Ctx};
use crate::kafka::admin::{CreateTopicReq, TopicSummary};

#[derive(Default)]
pub struct TopicsPage {
    list: Task<Vec<TopicSummary>>,
    search: String,
    show_internal: bool,
    sort: (usize, bool),
    create: Option<CreateForm>,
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
                _ => a.name.cmp(&b.name),
            };
            if desc { o.reverse() } else { o }
        });
        widgets::subtle(ui, format!("{} of {} topics", rows.len(), list.len()));
        let mut open = None;
        let mut produce = None;
        let ro = cx.read_only();
        let headers = [
            "Name",
            "Partitions",
            "Replication",
            "Messages",
            "Size",
            "Under-replicated",
        ];
        TableBuilder::new(ui)
            .id_salt("topics")
            .striped(true)
            .resizable(true)
            .sense(egui::Sense::click())
            .column(Column::initial(360.0).at_least(150.0).clip(true))
            .columns(Column::initial(100.0), 5)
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
                body.rows(24.0, rows.len(), |mut r| {
                    let t = rows[r.index()];
                    r.col(|ui| {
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
                    r.col(|ui| {
                        ui.label(t.partitions.to_string());
                    });
                    r.col(|ui| {
                        ui.label(t.replication_factor.to_string());
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(t.messages))
                            .on_hover_text("Approximate: end offset minus start offset");
                    });
                    r.col(|ui| {
                        ui.label(fmt_opt_bytes(t.size));
                    });
                    r.col(|ui| {
                        if t.under_replicated > 0 {
                            ui.label(
                                RichText::new(t.under_replicated.to_string())
                                    .color(widgets::warn_color(ui)),
                            );
                        } else {
                            ui.label(RichText::new("0").color(widgets::muted(ui)));
                        }
                    });
                    r.col(|ui| {
                        if !ro && ui.small_button("Produce").clicked() {
                            produce = Some(t.name.clone());
                        }
                    });
                    if r.response().clicked() && produce.is_none() {
                        open = Some(t.name.clone());
                    }
                });
            });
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
    }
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
