//! Consumer groups: list with lag, details, offset reset with preview, delete.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::task::Task;
use super::widgets::{self, combo_labeled, fmt_count};
use super::{Action, Ctx, Page};
use crate::kafka::groups::{GroupDetail, GroupSummary, ResetReq, ResetRow, ResetStrategy};

#[derive(Default)]
pub struct GroupsPage {
    list: Task<Vec<GroupSummary>>,
    search: String,
    sort: (usize, bool),
}

impl GroupsPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.list.poll();
        if self.list.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            widgets::heading(ui, "Consumer groups");
            if ui
                .add_enabled(!self.list.running(), egui::Button::new("Refresh"))
                .clicked()
            {
                self.refresh(cx);
            }
            if self.list.running() {
                ui.spinner();
            }
        });
        ui.horizontal(|ui| {
            widgets::search_box(ui, &mut self.search, "Search groups or topics…", 280.0);
        });
        if let Some(e) = self.list.err() {
            widgets::error_box(ui, e);
        }
        let Some(list) = self.list.ok() else { return };
        let q = self.search.to_lowercase();
        let mut rows: Vec<&GroupSummary> = list
            .iter()
            .filter(|g| {
                q.is_empty()
                    || g.name.to_lowercase().contains(&q)
                    || g.topics.iter().any(|t| t.to_lowercase().contains(&q))
            })
            .collect();
        let (col, desc) = self.sort;
        rows.sort_by(|a, b| {
            let o = match col {
                1 => a.state.cmp(&b.state),
                2 => a.members.cmp(&b.members),
                4 => a.total_lag.cmp(&b.total_lag),
                _ => a.name.cmp(&b.name),
            };
            if desc { o.reverse() } else { o }
        });
        widgets::subtle(ui, format!("{} of {} groups", rows.len(), list.len()));
        let mut open = None;
        let mut reset = None;
        TableBuilder::new(ui)
            .id_salt("groups")
            .striped(true)
            .resizable(true)
            .sense(egui::Sense::click())
            .column(Column::initial(320.0).clip(true))
            .column(Column::initial(130.0))
            .column(Column::initial(80.0))
            .column(Column::initial(300.0).clip(true))
            .column(Column::initial(110.0))
            .column(Column::remainder())
            .header(24.0, |mut h| {
                for (i, t) in ["Group", "State", "Members", "Topics", "Lag", ""]
                    .iter()
                    .enumerate()
                {
                    h.col(|ui| {
                        if i == 3 || i == 5 {
                            ui.strong(*t);
                            return;
                        }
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
                                (i, i == 4)
                            };
                        }
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, rows.len(), |mut r| {
                    let g = rows[r.index()];
                    r.col(|ui| {
                        ui.add(
                            egui::Label::new(RichText::new(&g.name).monospace())
                                .truncate()
                                .selectable(false),
                        );
                    });
                    r.col(|ui| state_label(ui, &g.state));
                    r.col(|ui| {
                        ui.label(g.members.to_string());
                    });
                    r.col(|ui| {
                        ui.add(
                            egui::Label::new(g.topics.join(", "))
                                .truncate()
                                .selectable(false),
                        );
                    });
                    r.col(|ui| match g.total_lag {
                        Some(l) => {
                            let t = RichText::new(fmt_count(l));
                            ui.label(if l > 0 {
                                t.color(widgets::warn_color(ui))
                            } else {
                                t
                            });
                        }
                        None => {
                            ui.label("–");
                        }
                    });
                    r.col(|ui| {
                        if ui.small_button("Reset offsets").clicked() {
                            reset = Some(g.name.clone());
                        }
                        if !g.error.is_empty() {
                            ui.label(RichText::new("(!)").color(widgets::err_color(ui)))
                                .on_hover_text(&g.error);
                        }
                    });
                    if r.response().clicked() && reset.is_none() {
                        open = Some(g.name.clone());
                    }
                });
            });
        if let Some(g) = reset {
            cx.actions.push(Action::ResetGroup(g));
        } else if let Some(g) = open {
            cx.actions.push(Action::OpenGroup(g));
        }
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        self.list.respawn(&cx.egui, move || conn.list_groups());
    }
}

fn state_label(ui: &mut Ui, s: &str) {
    let c = match s {
        "Stable" => widgets::ok_color(ui),
        "Dead" => widgets::err_color(ui),
        "PreparingRebalance" | "CompletingRebalance" | "Assigning" | "Reconciling" => {
            widgets::warn_color(ui)
        }
        _ => widgets::muted(ui),
    };
    ui.label(RichText::new(s).color(c));
}

const STRATEGIES: [(&str, &str); 5] = [
    ("earliest", "Earliest offset"),
    ("latest", "Latest offset"),
    ("timestamp", "Date / time"),
    ("offset", "Specific offset"),
    ("shift", "Shift by N"),
];

pub struct GroupPage {
    pub name: String,
    detail: Task<GroupDetail>,
    show_reset: bool,
    strategy: String,
    topic: String,
    partitions: String,
    offset: i64,
    time: String,
    shift: i64,
    preview: Task<Vec<ResetRow>>,
    apply: Task<Vec<ResetRow>>,
    delete: Task<()>,
    confirm_reset: widgets::Confirm,
    confirm_delete: widgets::Confirm,
}

impl GroupPage {
    pub fn new(name: &str) -> Self {
        GroupPage {
            name: name.to_string(),
            detail: Task::default(),
            show_reset: false,
            strategy: "latest".into(),
            topic: String::new(),
            partitions: String::new(),
            offset: 0,
            time: widgets::fmt_input_time(chrono::Utc::now().timestamp_millis() - 3_600_000),
            shift: 0,
            preview: Task::default(),
            apply: Task::default(),
            delete: Task::default(),
            confirm_reset: Default::default(),
            confirm_delete: Default::default(),
        }
    }

    /// Opens the page with the reset form showing.
    pub fn show_reset(&mut self) {
        self.show_reset = true;
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        let g = self.name.clone();
        self.detail.respawn(&cx.egui, move || conn.get_group(&g));
    }

    fn req(&self, dry_run: bool) -> Result<ResetReq, String> {
        let strategy = match self.strategy.as_str() {
            "earliest" => ResetStrategy::Earliest,
            "timestamp" => ResetStrategy::Timestamp,
            "offset" => ResetStrategy::Offset,
            "shift" => ResetStrategy::Shift,
            _ => ResetStrategy::Latest,
        };
        let timestamp = if strategy == ResetStrategy::Timestamp {
            widgets::parse_time(&self.time).ok_or("enter the date/time as YYYY-MM-DD HH:MM:SS")?
        } else {
            0
        };
        let partitions = self
            .partitions
            .split([',', ' '])
            .filter(|s| !s.trim().is_empty())
            .map(|s| {
                s.trim()
                    .parse::<i32>()
                    .map_err(|_| format!("invalid partition {s:?}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ResetReq {
            topics: if self.topic.is_empty() {
                vec![]
            } else {
                vec![self.topic.clone()]
            },
            partitions,
            strategy,
            offset: self.offset,
            timestamp,
            shift: self.shift,
            dry_run,
        })
    }

    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.detail.poll();
        self.preview.poll();
        if self.apply.poll() {
            if let Some(Ok(rows)) = &self.apply.result {
                let errors = rows.iter().filter(|r| !r.error.is_empty()).count();
                cx.toast(if errors == 0 {
                    format!("Offsets of {} partition(s) reset", rows.len())
                } else {
                    format!("{errors} partition(s) failed; see the table")
                });
            }
            self.refresh(cx);
        }
        if self.delete.poll() {
            match &self.delete.result {
                Some(Ok(())) => {
                    cx.toast(format!("Group {} deleted", self.name));
                    cx.actions.push(Action::Go(Page::Groups));
                    return;
                }
                Some(Err(e)) => cx.toast(e.clone()),
                None => {}
            }
        }
        if self.detail.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            if ui.button("← Groups").clicked() {
                cx.actions.push(Action::Go(Page::Groups));
            }
            ui.label(RichText::new(&self.name).size(19.0).strong().monospace());
            if ui.button("Refresh").clicked() {
                self.refresh(cx);
            }
            if self.detail.running() {
                ui.spinner();
            }
        });
        if let Some(e) = self.detail.err() {
            widgets::error_box(ui, e);
        }
        let Some(d) = self.detail.ok() else { return };
        ui.horizontal(|ui| {
            state_label(ui, &d.summary.state);
            widgets::subtle(
                ui,
                format!(
                    "· {} member(s) · coordinator broker {} · protocol {} {} · total lag {}",
                    d.summary.members,
                    d.summary.coordinator,
                    d.summary.protocol_type,
                    d.summary.protocol,
                    d.summary
                        .total_lag
                        .map(fmt_count)
                        .unwrap_or_else(|| "–".into())
                ),
            );
        });
        ui.add_space(4.0);
        let ro = cx.read_only();
        ui.horizontal(|ui| {
            let label = if self.show_reset {
                "Hide reset offsets"
            } else {
                "Reset offsets…"
            };
            if ui
                .add(egui::Button::new(label).selected(self.show_reset))
                .clicked()
            {
                self.show_reset = !self.show_reset;
            }
            if self.show_reset
                && self.topic.is_empty()
                && let Some(t) = d.summary.topics.first()
            {
                self.topic = t.clone();
            }
            if ui
                .add_enabled(
                    !ro,
                    egui::Button::new(RichText::new("Delete group…").color(widgets::err_color(ui))),
                )
                .on_disabled_hover_text("The cluster is read-only")
                .clicked()
            {
                self.confirm_delete.ask();
            }
        });
        let topics = d.summary.topics.clone();
        let members = d.summary.members;
        if self.show_reset {
            self.reset_ui(ui, cx, &topics, members, ro);
        }
        let d = self.detail.ok().unwrap();
        if !d.members.is_empty() {
            ui.add_space(6.0);
            ui.label(RichText::new("Members").strong());
            TableBuilder::new(ui)
                .id_salt("members")
                .striped(true)
                .resizable(true)
                .column(Column::initial(330.0).clip(true))
                .column(Column::initial(200.0).clip(true))
                .column(Column::initial(160.0))
                .column(Column::remainder().clip(true))
                .max_scroll_height(160.0)
                .header(22.0, |mut h| {
                    for t in ["Member ID", "Client ID", "Host", "Assigned"] {
                        h.col(|ui| {
                            ui.strong(t);
                        });
                    }
                })
                .body(|body| {
                    body.rows(22.0, d.members.len(), |mut r| {
                        let m = &d.members[r.index()];
                        r.col(|ui| {
                            let resp = ui.add(
                                egui::Label::new(RichText::new(&m.member_id).monospace().small())
                                    .truncate(),
                            );
                            if !m.instance_id.is_empty() {
                                resp.on_hover_text(format!(
                                    "static member (group.instance.id): {}",
                                    m.instance_id
                                ));
                            }
                        });
                        r.col(|ui| {
                            ui.add(egui::Label::new(&m.client_id).truncate());
                        });
                        r.col(|ui| {
                            ui.label(&m.client_host);
                        });
                        r.col(|ui| {
                            ui.add(egui::Label::new(m.assigned.join(", ")).truncate());
                        });
                    });
                });
        }
        ui.add_space(6.0);
        ui.label(RichText::new("Offsets").strong());
        let mut open_topic = None;
        TableBuilder::new(ui)
            .id_salt("goffsets")
            .striped(true)
            .resizable(true)
            .column(Column::initial(260.0).clip(true))
            .column(Column::initial(70.0))
            .columns(Column::initial(120.0), 4)
            .column(Column::remainder().clip(true))
            .header(22.0, |mut h| {
                for t in [
                    "Topic",
                    "Part.",
                    "Committed",
                    "Start",
                    "End",
                    "Lag",
                    "Consumer",
                ] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, d.offsets.len(), |mut r| {
                    let o = &d.offsets[r.index()];
                    r.col(|ui| {
                        if ui.link(RichText::new(&o.topic).monospace()).clicked() {
                            open_topic = Some(o.topic.clone());
                        }
                    });
                    r.col(|ui| {
                        ui.label(o.partition.to_string());
                    });
                    r.col(|ui| {
                        ui.label(if o.committed < 0 {
                            "–".into()
                        } else {
                            fmt_count(o.committed)
                        });
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(o.start_offset));
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(o.end_offset));
                    });
                    r.col(|ui| {
                        let t = RichText::new(fmt_count(o.lag));
                        ui.label(if o.lag > 0 {
                            t.color(widgets::warn_color(ui))
                        } else {
                            t
                        });
                    });
                    r.col(|ui| {
                        if !o.client_id.is_empty() {
                            ui.add(
                                egui::Label::new(format!("{} ({})", o.client_id, o.host))
                                    .truncate(),
                            )
                            .on_hover_text(format!("member {}", o.member_id));
                        }
                    });
                });
            });
        if let Some(t) = open_topic {
            cx.actions.push(Action::OpenTopic(t));
        }
        let name = self.name.clone();
        if self.confirm_delete.show(&cx.egui, "delete-group", "Delete consumer group", &format!("Delete {name} and all its committed offsets? The group must have no active members."), &name, "Delete group") {
            let conn = cx.conn.clone();
            self.delete = Task::spawn(&cx.egui, move || conn.delete_group(&name));
        }
    }

    fn reset_ui(&mut self, ui: &mut Ui, cx: &mut Ctx, topics: &[String], members: usize, ro: bool) {
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.label(RichText::new("Reset offsets").strong());
            if members > 0 {
                ui.label(RichText::new("The group has active members: stop all its consumers first. You can still preview.").color(widgets::warn_color(ui)));
            }
            ui.horizontal_wrapped(|ui| {
                ui.label("Topic");
                let mut opts: Vec<(&str, &str)> = vec![("", "all topics of the group")];
                for t in topics {
                    opts.push((t.as_str(), t.as_str()));
                }
                combo_labeled(ui, "rtopic", &mut self.topic, &opts, 240.0);
                if !self.topic.is_empty() {
                    ui.label("Partitions");
                    ui.add(egui::TextEdit::singleline(&mut self.partitions).hint_text("all").desired_width(80.0));
                } else {
                    ui.add(egui::TextEdit::singleline(&mut self.topic).hint_text("…or another topic").desired_width(160.0));
                }
                ui.label("To");
                combo_labeled(ui, "rstrat", &mut self.strategy, &STRATEGIES, 150.0);
                match self.strategy.as_str() {
                    "timestamp" => {
                        ui.add(egui::TextEdit::singleline(&mut self.time).hint_text("YYYY-MM-DD HH:MM:SS").desired_width(150.0));
                    }
                    "offset" => {
                        ui.add(egui::DragValue::new(&mut self.offset).range(0..=i64::MAX));
                    }
                    "shift" => {
                        ui.add(egui::DragValue::new(&mut self.shift)).on_hover_text("Negative moves back (re-reads), positive skips ahead");
                    }
                    _ => {}
                }
            });
            ui.horizontal(|ui| {
                if ui.add_enabled(!self.preview.running(), egui::Button::new("Preview")).clicked() {
                    match self.req(true) {
                        Ok(r) => {
                            let conn = cx.conn.clone();
                            let g = self.name.clone();
                            self.apply.clear();
                            self.preview = Task::spawn(&cx.egui, move || conn.reset_offsets(&g, &r));
                        }
                        Err(e) => self.preview.result = Some(Err(e)),
                    }
                }
                let can_apply = self.preview.ok().is_some() && !ro && members == 0;
                if ui.add_enabled(can_apply, egui::Button::new(RichText::new("Apply…").color(widgets::err_color(ui)))).on_disabled_hover_text("Preview first; the cluster must not be read-only and the group must have no members").clicked() {
                    self.confirm_reset.ask();
                }
                if self.preview.running() || self.apply.running() {
                    ui.spinner();
                }
            });
            if let Some(e) = self.preview.err().or(self.apply.err()) {
                widgets::error_box(ui, e);
            }
            let rows = self.apply.ok().or(self.preview.ok());
            if let Some(rows) = rows {
                let applied = self.apply.ok().is_some();
                widgets::subtle(ui, if applied { "Applied:" } else { "Preview (nothing changed yet):" });
                TableBuilder::new(ui)
                    .id_salt("reset-rows")
                    .striped(true)
                    .column(Column::initial(260.0).clip(true))
                    .column(Column::initial(70.0))
                    .columns(Column::initial(120.0), 3)
                    .column(Column::remainder())
                    .max_scroll_height(200.0)
                    .header(20.0, |mut h| {
                        for t in ["Topic", "Part.", "Current", "New", "Change", ""] {
                            h.col(|ui| {
                                ui.strong(t);
                            });
                        }
                    })
                    .body(|body| {
                        body.rows(20.0, rows.len(), |mut r| {
                            let x = &rows[r.index()];
                            r.col(|ui| {
                                ui.monospace(&x.topic);
                            });
                            r.col(|ui| {
                                ui.label(x.partition.to_string());
                            });
                            r.col(|ui| {
                                ui.label(if x.current < 0 { "–".into() } else { fmt_count(x.current) });
                            });
                            r.col(|ui| {
                                ui.label(fmt_count(x.new));
                            });
                            r.col(|ui| {
                                if x.current >= 0 {
                                    let d = x.new - x.current;
                                    ui.label(if d >= 0 { format!("+{}", fmt_count(d)) } else { fmt_count(d) });
                                }
                            });
                            r.col(|ui| {
                                if !x.error.is_empty() {
                                    ui.label(RichText::new(&x.error).color(widgets::err_color(ui)));
                                }
                            });
                        });
                    });
            }
        });
        let name = self.name.clone();
        let n = self.preview.ok().map(|r| r.len()).unwrap_or(0);
        if self.confirm_reset.show(
            &cx.egui,
            "reset",
            "Reset offsets",
            &format!("Commit the new offsets of {n} partition(s) for group {name}?"),
            &name,
            "Reset offsets",
        ) {
            match self.req(false) {
                Ok(r) => {
                    let conn = cx.conn.clone();
                    self.apply = Task::spawn(&cx.egui, move || conn.reset_offsets(&name, &r));
                }
                Err(e) => cx.toast(e),
            }
        }
    }
}
