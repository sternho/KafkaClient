//! Cluster overview: brokers, controller, version, topic and partition counts.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::task::Task;
use super::widgets::{self, fmt_count};
use super::{Ctx, Page};
use crate::kafka::admin::Overview;

#[derive(Default)]
pub struct OverviewPage {
    data: Task<Overview>,
}

fn stat(ui: &mut Ui, label: &str, value: String, warn: bool) {
    egui::Frame::group(ui.style())
        .inner_margin(10.0)
        .show(ui, |ui| {
            ui.set_min_width(130.0);
            ui.vertical(|ui| {
                widgets::subtle(ui, label);
                let t = RichText::new(value).size(22.0).strong();
                ui.label(if warn {
                    t.color(widgets::warn_color(ui))
                } else {
                    t
                });
            });
        });
}

impl OverviewPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.data.poll();
        if self.data.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            widgets::heading(ui, "Overview");
            if ui
                .add_enabled(!self.data.running(), egui::Button::new("Refresh"))
                .clicked()
            {
                self.refresh(cx);
            }
            if self.data.running() {
                ui.spinner();
            }
        });
        ui.add_space(6.0);
        if let Some(e) = self.data.err() {
            widgets::error_box(
                ui,
                &crate::kafka::friendly_error(&anyhow::anyhow!(e.to_string())),
            );
        }
        let Some(o) = self.data.ok() else { return };
        ui.horizontal_wrapped(|ui| {
            stat(ui, "Brokers", o.brokers.len().to_string(), false);
            stat(
                ui,
                "Kafka version",
                if o.version.is_empty() {
                    "?".into()
                } else {
                    o.version.clone()
                },
                false,
            );
            stat(ui, "Topics", fmt_count(o.topics as i64), false);
            stat(ui, "Partitions", fmt_count(o.partitions as i64), false);
            stat(
                ui,
                "Under-replicated",
                fmt_count(o.under_replicated as i64),
                o.under_replicated > 0,
            );
            stat(
                ui,
                "Offline partitions",
                fmt_count(o.offline as i64),
                o.offline > 0,
            );
            stat(
                ui,
                "Consumer groups",
                o.consumer_groups
                    .map(|n| fmt_count(n as i64))
                    .unwrap_or_else(|| "?".into()),
                false,
            );
        });
        if !o.consumer_groups_error.is_empty() {
            widgets::subtle(ui, format!("Consumer groups: {}", o.consumer_groups_error));
        }
        ui.add_space(6.0);
        egui::Grid::new("ov").num_columns(2).show(ui, |ui| {
            widgets::kv(ui, "Cluster ID", RichText::new(&o.cluster_id).monospace());
            widgets::kv(ui, "Controller", format!("broker {}", o.controller));
            widgets::kv(ui, "Internal topics", o.internal_topics.to_string());
        });
        ui.add_space(10.0);
        ui.label(RichText::new("Brokers").strong());
        let mut open_broker = None;
        TableBuilder::new(ui)
            .id_salt("brokers")
            .striped(true)
            .column(Column::auto().at_least(60.0))
            .column(Column::auto().at_least(220.0))
            .column(Column::auto().at_least(80.0))
            .columns(Column::auto().at_least(90.0), 4)
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in [
                    "ID", "Host", "Rack", "Leaders", "Replicas", "Version", "Role", "",
                ] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|mut body| {
                for b in &o.brokers {
                    body.row(22.0, |mut r| {
                        r.col(|ui| {
                            ui.label(b.id.to_string());
                        });
                        r.col(|ui| {
                            ui.monospace(format!("{}:{}", b.host, b.port));
                        });
                        r.col(|ui| {
                            ui.label(if b.rack.is_empty() { "–" } else { &b.rack });
                        });
                        r.col(|ui| {
                            ui.label(fmt_count(b.leaders as i64));
                        });
                        r.col(|ui| {
                            ui.label(fmt_count(b.replicas as i64));
                        });
                        r.col(|ui| {
                            ui.label(&b.version);
                        });
                        r.col(|ui| {
                            if b.controller {
                                ui.label(RichText::new("controller").color(widgets::ok_color(ui)));
                            }
                        });
                        r.col(|ui| {
                            if ui.small_button("Configs").clicked() {
                                open_broker = Some(b.id);
                            }
                        });
                    });
                }
            });
        if let Some(_b) = open_broker {
            cx.actions.push(super::Action::Go(Page::Brokers));
        }
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        self.data.respawn(&cx.egui, move || conn.overview());
    }
}
