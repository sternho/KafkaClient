//! One topic: messages, produce, partitions, configs, and admin actions.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::messages::MessagesPage;
use super::produce::ProducePage;
use super::task::Task;
use super::widgets::{self, fmt_count, fmt_opt_bytes};
use super::{Action, Ctx, Page};
use crate::kafka::admin::{ConfigEntry, TopicDetail};
use crate::kafka::groups::TopicConsumer;

/// How often the topic page refreshes offsets and consumers.
const AUTO_REFRESH: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Messages,
    Produce,
    Partitions,
    Consumers,
    Configs,
    Admin,
}

pub struct TopicPage {
    pub name: String,
    tab: Tab,
    detail: Task<TopicDetail>,
    consumers: Task<Vec<TopicConsumer>>,
    auto: bool,
    last_refresh: std::time::Instant,
    messages: MessagesPage,
    produce: ProducePage,
    configs: Task<Vec<ConfigEntry>>,
    cfg_search: String,
    cfg_non_default: bool,
    editing: Option<(String, String)>,
    op: Task<String>,
    new_partitions: i32,
    confirm_purge: widgets::Confirm,
    confirm_delete: widgets::Confirm,
    confirm_partitions: widgets::Confirm,
}

impl TopicPage {
    pub fn new(name: &str) -> Self {
        TopicPage {
            name: name.to_string(),
            tab: Tab::Messages,
            detail: Task::default(),
            consumers: Task::default(),
            auto: true,
            last_refresh: std::time::Instant::now(),
            messages: MessagesPage::new(),
            produce: ProducePage::new(name),
            configs: Task::default(),
            cfg_search: String::new(),
            cfg_non_default: false,
            editing: None,
            op: Task::default(),
            new_partitions: 0,
            confirm_purge: Default::default(),
            confirm_delete: Default::default(),
            confirm_partitions: Default::default(),
        }
    }

    pub fn show_produce(&mut self) {
        self.tab = Tab::Produce;
    }

    fn refresh(&mut self, cx: &Ctx) {
        self.last_refresh = std::time::Instant::now();
        let conn = cx.conn.clone();
        let t = self.name.clone();
        self.detail.respawn(&cx.egui, move || conn.get_topic(&t));
        if !self.consumers.running() {
            let conn = cx.conn.clone();
            let t = self.name.clone();
            self.consumers
                .respawn(&cx.egui, move || conn.topic_consumers(&t));
        }
    }

    fn refresh_configs(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        let t = self.name.clone();
        self.configs
            .respawn(&cx.egui, move || conn.topic_configs(&t));
    }

    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.detail.poll();
        self.consumers.poll();
        self.configs.poll();
        // Auto refresh only while this page is on screen: a few small
        // metadata and offset requests every few seconds.
        if self.auto {
            if self.last_refresh.elapsed() >= AUTO_REFRESH && !self.detail.running() {
                self.refresh(cx);
            }
            cx.egui.request_repaint_after(AUTO_REFRESH);
        }
        if self.op.poll() {
            match self.op.result.take() {
                Some(Ok(msg)) => {
                    let deleted = msg.starts_with("Deleted topic");
                    cx.toast(msg);
                    if deleted {
                        cx.actions.push(Action::Go(Page::Topics));
                        return;
                    }
                    self.refresh(cx);
                    self.refresh_configs(cx);
                }
                Some(Err(e)) => cx.toast(e),
                None => {}
            }
        }
        if self.detail.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            if ui.button("← Topics").clicked() {
                cx.actions.push(Action::Go(Page::Topics));
            }
            ui.label(RichText::new(&self.name).size(19.0).strong().monospace());
            if ui.small_button("Copy").clicked() {
                ui.ctx().copy_text(self.name.clone());
            }
            if let Some(d) = self.detail.ok() {
                widgets::subtle(
                    ui,
                    format!(
                        "{} partitions · RF {} · {} messages · {}",
                        d.partitions.len(),
                        d.replication_factor,
                        fmt_count(d.messages),
                        fmt_opt_bytes(d.size)
                    ),
                );
                if d.internal {
                    ui.label(
                        RichText::new("internal")
                            .small()
                            .color(widgets::warn_color(ui)),
                    );
                }
            }
            if let Some(cs) = self.consumers.ok() {
                let clients: usize = cs.iter().map(|c| c.clients.len()).sum();
                let resp = widgets::subtle_link(
                    ui,
                    format!(
                        "· {} consumer group(s) · {} client(s) reading",
                        cs.len(),
                        clients
                    ),
                );
                if resp.clicked() {
                    self.tab = Tab::Consumers;
                }
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Refresh").clicked() {
                    self.refresh(cx);
                }
                ui.checkbox(&mut self.auto, "Auto refresh (5 s)");
                if self.detail.running() {
                    ui.spinner();
                }
            });
        });
        if let Some(e) = self.detail.err() {
            widgets::error_box(ui, e);
        }
        ui.horizontal(|ui| {
            for (t, label) in [
                (Tab::Messages, "Messages"),
                (Tab::Produce, "Produce"),
                (Tab::Partitions, "Partitions"),
                (Tab::Consumers, "Consumers"),
                (Tab::Configs, "Configs"),
                (Tab::Admin, "Admin"),
            ] {
                if ui.selectable_label(self.tab == t, label).clicked() {
                    self.tab = t;
                }
            }
        });
        ui.separator();
        let partitions = self.detail.ok().map(|d| d.partitions.len()).unwrap_or(0);
        match self.tab {
            Tab::Messages => self.messages.ui(ui, cx, &self.name, partitions),
            Tab::Produce => self.produce.ui(ui, cx, partitions),
            Tab::Partitions => self.partitions_ui(ui, cx),
            Tab::Consumers => self.consumers_ui(ui, cx),
            Tab::Configs => self.configs_ui(ui, cx),
            Tab::Admin => self.admin_ui(ui, cx),
        }
    }

    fn consumers_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        widgets::subtle(
            ui,
            "Consumer groups with committed offsets on this topic, or members assigned to it. Consumed = committed offset minus the oldest offset still kept. Readers that do not use a consumer group (like this app's browsing) are not visible to Kafka.",
        );
        if let Some(e) = self.consumers.err() {
            widgets::error_box(ui, e);
        }
        let Some(cs) = self.consumers.ok() else {
            if self.consumers.running() {
                ui.spinner();
            }
            return;
        };
        if cs.is_empty() {
            widgets::info_box(ui, "No consumer group is reading this topic.");
            return;
        }
        let mut open = None;
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for c in cs {
                    egui::Frame::group(ui.style()).show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal(|ui| {
                            if ui
                                .link(RichText::new(&c.group).strong().monospace())
                                .clicked()
                            {
                                open = Some(c.group.clone());
                            }
                            widgets::subtle(ui, format!("{} · {} member(s)", c.state, c.members));
                            ui.label(format!("consumed {}", fmt_count(c.consumed())));
                            let lag = c.lag();
                            let t = RichText::new(format!("lag {}", fmt_count(lag)));
                            ui.label(if lag > 0 {
                                t.color(widgets::warn_color(ui))
                            } else {
                                t.color(widgets::ok_color(ui))
                            });
                        });
                        if !c.clients.is_empty() {
                            for (id, host, ps) in &c.clients {
                                widgets::subtle(
                                    ui,
                                    format!(
                                        "client {id} ({host}) reads partition(s) {}",
                                        ps.iter()
                                            .map(|p| p.to_string())
                                            .collect::<Vec<_>>()
                                            .join(", ")
                                    ),
                                );
                            }
                        }
                        egui::Grid::new(("tc", &c.group))
                            .striped(true)
                            .num_columns(5)
                            .spacing([24.0, 4.0])
                            .show(ui, |ui| {
                                for h in ["Partition", "Committed", "Consumed", "End offset", "Lag"]
                                {
                                    ui.strong(h);
                                }
                                ui.end_row();
                                for (p, committed, start, end) in &c.partitions {
                                    ui.label(p.to_string());
                                    ui.label(if *committed < 0 {
                                        "–".into()
                                    } else {
                                        fmt_count(*committed)
                                    });
                                    ui.label(if *committed < 0 {
                                        "0".into()
                                    } else {
                                        fmt_count((committed - start).max(0))
                                    });
                                    ui.label(fmt_count(*end));
                                    let lag = if *committed >= 0 {
                                        (end - committed).max(0)
                                    } else {
                                        (end - start).max(0)
                                    };
                                    let t = RichText::new(fmt_count(lag));
                                    ui.label(if lag > 0 {
                                        t.color(widgets::warn_color(ui))
                                    } else {
                                        t
                                    });
                                    ui.end_row();
                                }
                            });
                    });
                }
            });
        if let Some(g) = open {
            cx.actions.push(Action::OpenGroup(g));
        }
    }

    fn partitions_ui(&mut self, ui: &mut Ui, _cx: &mut Ctx) {
        let Some(d) = self.detail.ok() else { return };
        TableBuilder::new(ui)
            .id_salt("partitions")
            .striped(true)
            .resizable(true)
            .columns(Column::initial(80.0), 2)
            .columns(Column::initial(130.0), 3)
            .columns(Column::initial(120.0), 4)
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in [
                    "Partition",
                    "Leader",
                    "Replicas",
                    "In-sync",
                    "Offline",
                    "Start offset",
                    "End offset",
                    "Messages",
                    "Size",
                    "",
                ] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, d.partitions.len(), |mut r| {
                    let p = &d.partitions[r.index()];
                    let ids = |v: &[i32]| {
                        v.iter()
                            .map(|x| x.to_string())
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    r.col(|ui| {
                        ui.label(p.partition.to_string());
                    });
                    r.col(|ui| {
                        if p.leader < 0 {
                            ui.label(RichText::new("none").color(widgets::err_color(ui)));
                        } else {
                            ui.label(p.leader.to_string());
                        }
                    });
                    r.col(|ui| {
                        ui.label(ids(&p.replicas));
                    });
                    r.col(|ui| {
                        let t = RichText::new(ids(&p.isr));
                        ui.label(if p.isr.len() < p.replicas.len() {
                            t.color(widgets::warn_color(ui))
                        } else {
                            t
                        });
                    });
                    r.col(|ui| {
                        ui.label(ids(&p.offline));
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(p.start_offset));
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(p.end_offset));
                    });
                    r.col(|ui| {
                        ui.label(fmt_count(p.messages));
                    });
                    r.col(|ui| {
                        ui.label(fmt_opt_bytes(p.size));
                    });
                    r.col(|ui| {
                        if !p.error.is_empty() {
                            ui.label(RichText::new(&p.error).color(widgets::err_color(ui)));
                        }
                    });
                });
            });
    }

    fn configs_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        if self.configs.is_idle() {
            self.refresh_configs(cx);
        }
        ui.horizontal(|ui| {
            widgets::search_box(ui, &mut self.cfg_search, "Search configs…", 240.0);
            ui.checkbox(&mut self.cfg_non_default, "Only overridden");
            if ui.button("Refresh").on_hover_text("Refresh").clicked() {
                self.refresh_configs(cx);
            }
            if self.op.running() {
                ui.spinner();
            }
        });
        ui.add_space(4.0);
        let ro = cx.read_only();
        let mut edit = None;
        let mut reset = None;
        if let Some(list) = widgets::task_status(ui, &self.configs) {
            let mut action = |ui: &mut Ui, c: &ConfigEntry| {
                ui.horizontal(|ui| {
                    if c.read_only || ro {
                        return;
                    }
                    if ui.small_button("Edit").clicked() {
                        edit = Some((c.name.clone(), c.value.clone().unwrap_or_default()));
                    }
                    if !c.is_default
                        && c.source == "DYNAMIC_TOPIC_CONFIG"
                        && ui
                            .small_button("Reset")
                            .on_hover_text("Remove the override and use the default")
                            .clicked()
                    {
                        reset = Some(c.name.clone());
                    }
                });
            };
            super::brokers::configs_table(
                ui,
                "topic-configs",
                list,
                &self.cfg_search,
                self.cfg_non_default,
                Some(&mut action),
            );
        }
        if edit.is_some() {
            self.editing = edit;
        }
        if let Some(k) = reset {
            let conn = cx.conn.clone();
            let t = self.name.clone();
            self.op = Task::spawn(&cx.egui, move || {
                conn.alter_topic_configs(&t, &[], &[k.clone()])
                    .map(|_| format!("{k} reset to the default"))
            });
        }
        let mut close = false;
        if let Some((k, v)) = &mut self.editing {
            egui::Modal::new(egui::Id::unique("edit-config")).show(&cx.egui, |ui| {
                ui.set_width(420.0);
                ui.label(RichText::new(format!("Edit {k}")).strong());
                widgets::subtle(ui, "Only this config is changed (incremental alter); other configs are not touched.");
                ui.add(egui::TextEdit::singleline(v).desired_width(f32::INFINITY).font(egui::TextStyle::Monospace));
                ui.horizontal(|ui| {
                    if widgets::primary_button(ui, "Save").clicked() {
                        let conn = cx.conn.clone();
                        let t = self.name.clone();
                        let (k, v) = (k.clone(), v.clone());
                        self.op = Task::spawn(&cx.egui, move || conn.alter_topic_configs(&t, &[(k.clone(), v.clone())], &[]).map(|_| format!("{k} = {v}")));
                        close = true;
                    }
                    if ui.button("Cancel").clicked() {
                        close = true;
                    }
                });
            });
        }
        if close {
            self.editing = None;
        }
    }

    fn admin_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        let ro = cx.read_only();
        if ro {
            widgets::info_box(
                ui,
                "The cluster is read-only. Edit the cluster profile to allow changes.",
            );
            return;
        }
        let current = self
            .detail
            .ok()
            .map(|d| d.partitions.len() as i32)
            .unwrap_or(0);
        if self.new_partitions <= current {
            self.new_partitions = current + 1;
        }
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.label(RichText::new("Add partitions").strong());
            widgets::subtle(ui, "Partitions can only be added, never removed. Keys may map to different partitions afterwards.");
            ui.horizontal(|ui| {
                ui.label(format!("{current} →"));
                ui.add(egui::DragValue::new(&mut self.new_partitions).range(current + 1..=100_000));
                if ui.button("Add partitions").clicked() {
                    self.confirm_partitions.ask();
                }
            });
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.label(RichText::new("Empty topic").strong());
            widgets::subtle(ui, "Deletes every message currently in the topic (DeleteRecords). Compacted topics cannot be emptied.");
            if widgets::danger_button(ui, "Empty topic…").clicked() {
                self.confirm_purge.ask();
            }
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.label(RichText::new("Delete topic").strong());
            widgets::subtle(
                ui,
                "Deletes the topic and all its data. This cannot be undone.",
            );
            if widgets::danger_button(ui, "Delete topic…").clicked() {
                self.confirm_delete.ask();
            }
        });
        if self.op.running() {
            ui.spinner();
        }
        let name = self.name.clone();
        if self.confirm_partitions.show(
            &cx.egui,
            "partitions",
            "Add partitions",
            &format!(
                "Increase {name} from {current} to {} partitions?",
                self.new_partitions
            ),
            "",
            "Add partitions",
        ) {
            let conn = cx.conn.clone();
            let (t, n) = (name.clone(), self.new_partitions);
            self.op = Task::spawn(&cx.egui, move || {
                conn.set_partitions(&t, n)
                    .map(|_| format!("{t} now has {n} partitions"))
            });
        }
        if self.confirm_purge.show(
            &cx.egui,
            "purge",
            "Empty topic",
            &format!("Delete every message in {name}?"),
            &name,
            "Empty topic",
        ) {
            let conn = cx.conn.clone();
            let t = name.clone();
            self.op = Task::spawn(&cx.egui, move || {
                conn.purge_topic(&t, &[]).map(|_| format!("{t} emptied"))
            });
        }
        if self.confirm_delete.show(
            &cx.egui,
            "delete",
            "Delete topic",
            &format!("Delete {name} and all its data?"),
            &name,
            "Delete topic",
        ) {
            let conn = cx.conn.clone();
            let t = name.clone();
            self.op = Task::spawn(&cx.egui, move || {
                conn.delete_topic(&t).map(|_| format!("Deleted topic {t}"))
            });
        }
    }
}
