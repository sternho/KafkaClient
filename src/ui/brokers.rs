//! Broker configs: read-only on purpose, broker settings affect every client.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::Ctx;
use super::task::Task;
use super::widgets;
use crate::kafka::admin::ConfigEntry;

#[derive(Default)]
pub struct BrokersPage {
    brokers: Task<Vec<i32>>,
    broker: Option<i32>,
    configs: Task<Vec<ConfigEntry>>,
    search: String,
    non_default: bool,
}

/// Shared configs table (also used for topic configs).
pub fn configs_table(
    ui: &mut Ui,
    id: &str,
    list: &[ConfigEntry],
    search: &str,
    non_default: bool,
    mut action: Option<&mut dyn FnMut(&mut Ui, &ConfigEntry)>,
) {
    let q = search.to_lowercase();
    let rows: Vec<&ConfigEntry> = list
        .iter()
        .filter(|c| {
            (q.is_empty()
                || c.name.to_lowercase().contains(&q)
                || c.value.as_deref().unwrap_or("").to_lowercase().contains(&q))
                && (!non_default || !c.is_default)
        })
        .collect();
    let mut tb = TableBuilder::new(ui)
        .id_salt(id)
        .striped(true)
        .resizable(true)
        .column(Column::initial(300.0).at_least(160.0))
        .column(Column::initial(300.0).at_least(120.0).clip(true))
        .column(Column::initial(200.0).at_least(100.0));
    if action.is_some() {
        tb = tb.column(Column::initial(90.0));
    }
    tb = tb.column(Column::remainder());
    tb.header(22.0, |mut h| {
        for t in ["Name", "Value", "Source"] {
            h.col(|ui| {
                ui.strong(t);
            });
        }
        if action.is_some() {
            h.col(|_| {});
        }
        h.col(|_| {});
    })
    .body(|body| {
        body.rows(22.0, rows.len(), |mut r| {
            let c = rows[r.index()];
            r.col(|ui| {
                let t = RichText::new(&c.name).monospace();
                ui.label(if c.is_default { t } else { t.strong() });
            });
            r.col(|ui| {
                let v = if c.sensitive {
                    "(sensitive)".to_string()
                } else {
                    c.value.clone().unwrap_or_else(|| "null".into())
                };
                let resp = ui.add(
                    egui::Label::new(RichText::new(widgets::ellipsis(&v, 80)).monospace())
                        .truncate(),
                );
                let resp = if let Some(d) = &c.default {
                    resp.on_hover_text(format!("{v}\n\ndefault: {d}"))
                } else {
                    resp.on_hover_text(&v)
                };
                resp.context_menu(|ui| {
                    if ui.button("Copy value").clicked() {
                        ui.ctx().copy_text(v.clone());
                        ui.close();
                    }
                });
            });
            r.col(|ui| {
                ui.label(RichText::new(&c.source).small().color(if c.is_default {
                    widgets::muted(ui)
                } else {
                    ui.visuals().text_color()
                }));
            });
            if let Some(a) = action.as_mut() {
                r.col(|ui| a(ui, c));
            }
            r.col(|_| {});
        });
    });
}

impl BrokersPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.brokers.poll();
        self.configs.poll();
        if self.brokers.is_idle() {
            let conn = cx.conn.clone();
            self.brokers = Task::spawn(&cx.egui, move || {
                let md = conn.client.metadata(Some(&[]))?;
                let mut ids: Vec<i32> = md.brokers.iter().map(|b| b.node_id.0).collect();
                ids.sort();
                Ok(ids)
            });
        }
        widgets::heading(ui, "Broker configs");
        widgets::subtle(
            ui,
            "Read-only on purpose: broker settings affect every client.",
        );
        ui.add_space(6.0);
        let Some(ids) = widgets::task_status(ui, &self.brokers).cloned() else {
            return;
        };
        if self.broker.is_none()
            && let Some(first) = ids.first()
        {
            self.select(cx, *first);
        }
        ui.horizontal(|ui| {
            ui.label("Broker");
            for id in &ids {
                if ui
                    .selectable_label(self.broker == Some(*id), id.to_string())
                    .clicked()
                {
                    self.select(cx, *id);
                }
            }
            ui.separator();
            widgets::search_box(ui, &mut self.search, "Search configs…", 220.0);
            ui.checkbox(&mut self.non_default, "Only non-default");
            if ui.button("Refresh").on_hover_text("Refresh").clicked()
                && let Some(b) = self.broker
            {
                self.select(cx, b);
            }
        });
        ui.add_space(4.0);
        if let Some(list) = widgets::task_status(ui, &self.configs) {
            configs_table(
                ui,
                "broker-configs",
                list,
                &self.search,
                self.non_default,
                None,
            );
        }
    }

    fn select(&mut self, cx: &Ctx, b: i32) {
        self.broker = Some(b);
        let conn = cx.conn.clone();
        self.configs = Task::spawn(&cx.egui, move || conn.broker_configs(b));
    }
}
