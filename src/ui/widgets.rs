//! Small shared UI pieces and formatting helpers.

use egui::{Color32, RichText, Ui};

use super::task::Task;

pub fn ok_color(ui: &Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(110, 200, 120)
    } else {
        Color32::from_rgb(20, 130, 50)
    }
}
pub fn warn_color(ui: &Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(235, 180, 80)
    } else {
        Color32::from_rgb(170, 100, 0)
    }
}
pub fn err_color(ui: &Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(255, 120, 110)
    } else {
        Color32::from_rgb(190, 30, 30)
    }
}
pub fn muted(ui: &Ui) -> Color32 {
    ui.visuals().weak_text_color()
}

pub fn error_box(ui: &mut Ui, msg: &str) {
    egui::Frame::new()
        .fill(err_color(ui).gamma_multiply(0.12))
        .stroke(egui::Stroke::new(1.0, err_color(ui).gamma_multiply(0.6)))
        .corner_radius(4.0)
        .inner_margin(8.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.add(egui::Label::new(RichText::new(msg.to_string()).color(err_color(ui))).wrap());
        });
}

pub fn info_box(ui: &mut Ui, msg: &str) {
    egui::Frame::new()
        .fill(ui.visuals().faint_bg_color)
        .stroke(ui.visuals().widgets.noninteractive.bg_stroke)
        .corner_radius(4.0)
        .inner_margin(8.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.add(egui::Label::new(msg).wrap());
        });
}

/// Shows a spinner while running and the error if it failed. Returns the
/// value if there is one.
pub fn task_status<'a, T: Send + 'static>(ui: &mut Ui, t: &'a Task<T>) -> Option<&'a T> {
    if t.running() && t.result.is_none() {
        ui.horizontal(|ui| {
            ui.spinner();
            ui.label("Loading…");
        });
    }
    if let Some(e) = t.err() {
        error_box(ui, e);
    }
    t.ok()
}

pub fn fmt_count(n: i64) -> String {
    let s = n.abs().to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

pub fn fmt_bytes(n: i64) -> String {
    let n = n as f64;
    const U: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

pub fn fmt_opt_bytes(n: Option<i64>) -> String {
    n.map(fmt_bytes).unwrap_or_else(|| "–".into())
}

/// Local date and time of unix millis.
pub fn fmt_time(ms: i64) -> String {
    use chrono::TimeZone;
    match chrono::Local.timestamp_millis_opt(ms) {
        chrono::LocalResult::Single(t) => t.format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
        _ => ms.to_string(),
    }
}

pub fn fmt_input_time(ms: i64) -> String {
    use chrono::TimeZone;
    match chrono::Local.timestamp_millis_opt(ms) {
        chrono::LocalResult::Single(t) => t.format("%Y-%m-%d %H:%M:%S").to_string(),
        _ => String::new(),
    }
}

/// Parses "YYYY-MM-DD HH:MM[:SS]" (local time) or unix millis.
pub fn parse_time(s: &str) -> Option<i64> {
    use chrono::{Local, NaiveDateTime, TimeZone};
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(n) = s.parse::<i64>()
        && n > 100_000_000_000
    {
        return Some(n);
    }
    for f in [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
    ] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, f) {
            return Local
                .from_local_datetime(&t)
                .earliest()
                .map(|t| t.timestamp_millis());
        }
    }
    if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Local
            .from_local_datetime(&d.and_hms_opt(0, 0, 0)?)
            .earliest()
            .map(|t| t.timestamp_millis());
    }
    None
}

/// Pretty-prints JSON text; other text is returned unchanged.
pub fn pretty(text: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(v) if v.is_object() || v.is_array() => {
            serde_json::to_string_pretty(&v).unwrap_or_else(|_| text.to_string())
        }
        _ => text.to_string(),
    }
}

/// Shortens one-line text for table cells.
pub fn ellipsis(s: &str, max: usize) -> String {
    let one: String = s
        .chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c == '\t' {
                ' '
            } else {
                c
            }
        })
        .take(max + 1)
        .collect();
    if one.chars().count() > max {
        format!("{}…", one.chars().take(max).collect::<String>())
    } else {
        one
    }
}

pub fn search_box(ui: &mut Ui, text: &mut String, hint: &str, width: f32) -> egui::Response {
    ui.add(
        egui::TextEdit::singleline(text)
            .hint_text(hint)
            .desired_width(width),
    )
}

pub fn heading(ui: &mut Ui, text: &str) {
    ui.label(RichText::new(text).size(20.0).strong());
}

/// Small muted text that can be clicked.
pub fn subtle_link(ui: &mut Ui, text: impl Into<String>) -> egui::Response {
    ui.add(
        egui::Label::new(RichText::new(text.into()).color(muted(ui)).small())
            .sense(egui::Sense::click()),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
}

pub fn subtle(ui: &mut Ui, text: impl Into<String>) {
    ui.label(RichText::new(text.into()).color(muted(ui)).small());
}

/// A key/value row in a Grid.
pub fn kv(ui: &mut Ui, k: &str, v: impl Into<egui::WidgetText>) {
    ui.label(RichText::new(k).color(muted(ui)));
    ui.label(v);
    ui.end_row();
}

/// A destructive action confirmed by typing a word.
#[derive(Default)]
pub struct Confirm {
    pub open: bool,
    pub typed: String,
}

impl Confirm {
    pub fn ask(&mut self) {
        self.open = true;
        self.typed.clear();
    }

    /// Shows the dialog; returns true when confirmed.
    pub fn show(
        &mut self,
        ctx: &egui::Context,
        id: &str,
        title: &str,
        body: &str,
        word: &str,
        button: &str,
    ) -> bool {
        if !self.open {
            return false;
        }
        let mut confirmed = false;
        let resp = egui::Modal::new(egui::Id::unique(("confirm", id))).show(ctx, |ui| {
            ui.set_max_width(440.0);
            ui.label(RichText::new(title).strong().size(16.0));
            ui.add_space(6.0);
            ui.add(egui::Label::new(body).wrap());
            ui.add_space(6.0);
            if !word.is_empty() {
                ui.label(format!("Type {word:?} to confirm:"));
                let r = ui
                    .add(egui::TextEdit::singleline(&mut self.typed).desired_width(f32::INFINITY));
                r.request_focus();
            }
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                let ok = word.is_empty() || self.typed.trim() == word;
                let b = egui::Button::new(RichText::new(button).color(Color32::WHITE))
                    .fill(err_color(ui));
                if ui.add_enabled(ok, b).clicked()
                    || (ok && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                {
                    confirmed = true;
                    self.open = false;
                }
                if ui.button("Cancel").clicked() {
                    self.open = false;
                }
            });
        });
        if resp.should_close() {
            self.open = false;
        }
        confirmed
    }
}

/// A combo box over string options.
pub fn combo(
    ui: &mut Ui,
    id: impl std::hash::Hash + std::fmt::Debug,
    value: &mut String,
    options: &[&str],
    width: f32,
) -> bool {
    let mut changed = false;
    egui::ComboBox::from_id_salt(id)
        .selected_text(value.as_str())
        .width(width)
        .show_ui(ui, |ui| {
            for o in options {
                if ui.selectable_label(value == o, *o).clicked() {
                    *value = o.to_string();
                    changed = true;
                }
            }
        });
    changed
}

/// A combo box over (value, label) options.
pub fn combo_labeled(
    ui: &mut Ui,
    id: impl std::hash::Hash + std::fmt::Debug,
    value: &mut String,
    options: &[(&str, &str)],
    width: f32,
) -> bool {
    let mut changed = false;
    let label = options
        .iter()
        .find(|(v, _)| v == value)
        .map(|(_, l)| *l)
        .unwrap_or(value.as_str())
        .to_string();
    egui::ComboBox::from_id_salt(id)
        .selected_text(label)
        .width(width)
        .show_ui(ui, |ui| {
            for (v, l) in options {
                if ui.selectable_label(value == v, *l).clicked() {
                    *value = v.to_string();
                    changed = true;
                }
            }
        });
    changed
}

/// A clickable colored circle (hollow when there is no color).
pub fn color_dot(ui: &mut Ui, color: Option<Color32>, size: f32) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(size, size), egui::Sense::click());
    let r = size / 2.0 - 1.0;
    match color {
        Some(c) => {
            ui.painter().circle_filled(rect.center(), r, c);
        }
        None => {
            ui.painter().circle_stroke(
                rect.center(),
                r - 0.5,
                ui.visuals().widgets.inactive.fg_stroke,
            );
        }
    }
    resp
}

pub fn primary_button(ui: &mut Ui, text: &str) -> egui::Response {
    let fill = ui.visuals().selection.bg_fill;
    ui.add(egui::Button::new(RichText::new(text).color(Color32::WHITE)).fill(fill))
}

pub fn danger_button(ui: &mut Ui, text: &str) -> egui::Response {
    let c = err_color(ui);
    ui.add(
        egui::Button::new(RichText::new(text).color(c))
            .stroke(egui::Stroke::new(1.0, c.gamma_multiply(0.7))),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn formats() {
        assert_eq!(super::fmt_count(1234567), "1,234,567");
        assert_eq!(super::fmt_count(-12), "-12");
        assert_eq!(super::fmt_bytes(1536), "1.5 KB");
        assert!(super::parse_time("2024-01-02 03:04").is_some());
        assert!(super::parse_time("nonsense").is_none());
        assert_eq!(super::ellipsis("a\nbcdef", 3), "a b…");
    }
}
