//! How consumer groups are doing on one topic: shared by the topic list
//! (expanded rows) and the topic page's Consumers tab.

use std::collections::HashMap;

use egui::{RichText, Ui};

use super::widgets::{self, fmt_count};
use crate::kafka::groups::TopicConsumer;

/// Lag of one partition: from the committed offset, or from the oldest kept
/// offset when the group has not committed on it yet.
fn partition_lag(committed: i64, start: i64, end: i64) -> i64 {
    if committed >= 0 {
        (end - committed).max(0)
    } else {
        (end - start).max(0)
    }
}

fn lag_text(ui: &Ui, lag: i64) -> RichText {
    let t = RichText::new(fmt_count(lag));
    if lag > 0 {
        t.color(widgets::warn_color(ui))
    } else {
        t.color(widgets::ok_color(ui))
    }
}

/// One group: a summary line, then each partition's committed offset (the
/// position the group has read up to), end offset, lag and assigned client.
/// Clicking the group name sets `open`.
pub fn group_card(ui: &mut Ui, c: &TopicConsumer, salt: &str, open: &mut Option<String>) {
    egui::Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.horizontal(|ui| {
            if ui
                .link(RichText::new(&c.group).strong().monospace())
                .on_hover_text("Open this consumer group")
                .clicked()
            {
                *open = Some(c.group.clone());
            }
            widgets::subtle(
                ui,
                format!(
                    "{} · {} member(s)",
                    if c.state.is_empty() {
                        "unknown"
                    } else {
                        &c.state
                    },
                    c.members
                ),
            );
            ui.label(format!("consumed {}", fmt_count(c.consumed())));
            let lag = c.lag();
            let t = RichText::new(format!("lag {}", fmt_count(lag)));
            ui.label(if lag > 0 {
                t.color(widgets::warn_color(ui))
            } else {
                t.color(widgets::ok_color(ui))
            });
        });
        let mut owner: HashMap<i32, String> = HashMap::new();
        for (id, host, ps) in &c.clients {
            for p in ps {
                owner.insert(*p, format!("{id} ({host})"));
            }
        }
        egui::Grid::new(("tc", salt, &c.group))
            .striped(true)
            .num_columns(6)
            .spacing([24.0, 3.0])
            .show(ui, |ui| {
                for h in [
                    "Partition",
                    "Committed offset",
                    "End offset",
                    "Lag",
                    "Consumed",
                    "Client",
                ] {
                    ui.strong(h);
                }
                ui.end_row();
                for (p, committed, start, end) in &c.partitions {
                    ui.label(p.to_string());
                    if *committed < 0 {
                        ui.label(RichText::new("none").color(widgets::muted(ui)))
                            .on_hover_text(
                                "The group has not committed an offset on this partition",
                            );
                    } else {
                        ui.label(RichText::new(fmt_count(*committed)).monospace());
                    }
                    ui.label(fmt_count(*end));
                    ui.label(lag_text(ui, partition_lag(*committed, *start, *end)));
                    ui.label(if *committed < 0 {
                        "0".into()
                    } else {
                        fmt_count((committed - start).max(0))
                    });
                    match owner.get(p) {
                        Some(o) => ui.label(RichText::new(o).monospace()),
                        None => ui.label(RichText::new("unassigned").color(widgets::muted(ui))),
                    };
                    ui.end_row();
                }
            });
    });
}
