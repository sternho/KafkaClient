//! Schema Registry: subjects, versions, diff, compatibility, register, delete.

use std::sync::Arc;

use egui::{Color32, RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::task::Task;
use super::widgets::{self, combo};
use super::{Action, Ctx, Page};
use crate::schemareg::{Reference, Schema};

#[derive(Clone)]
struct SubjectRow {
    name: String,
    latest: Option<Schema>,
}

#[derive(Default)]
pub struct SchemasPage {
    list: Task<Vec<SubjectRow>>,
    search: String,
}

impl SchemasPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        widgets::heading(ui, "Schema Registry");
        if cx.conn.registry.is_none() {
            widgets::info_box(
                ui,
                "No Schema Registry is configured for this cluster. Edit the cluster (Clusters page) and enter the registry URL to browse subjects and decode Avro, Protobuf and JSON Schema messages.",
            );
            return;
        }
        self.list.poll();
        if self.list.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            widgets::search_box(ui, &mut self.search, "Search subjects…", 280.0);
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
        if let Some(e) = self.list.err() {
            widgets::error_box(ui, e);
        }
        let Some(list) = self.list.ok() else { return };
        let q = self.search.to_lowercase();
        let rows: Vec<&SubjectRow> = list
            .iter()
            .filter(|s| q.is_empty() || s.name.to_lowercase().contains(&q))
            .collect();
        widgets::subtle(ui, format!("{} of {} subjects", rows.len(), list.len()));
        let mut open = None;
        TableBuilder::new(ui)
            .id_salt("subjects")
            .striped(true)
            .resizable(true)
            .sense(egui::Sense::click())
            .column(Column::initial(380.0).clip(true))
            .column(Column::initial(100.0))
            .column(Column::initial(100.0))
            .column(Column::initial(100.0))
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in ["Subject", "Type", "Latest", "Schema ID", "References"] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, rows.len(), |mut r| {
                    let s = rows[r.index()];
                    r.col(|ui| {
                        ui.add(
                            egui::Label::new(RichText::new(&s.name).monospace())
                                .truncate()
                                .selectable(false),
                        );
                    });
                    let l = s.latest.as_ref();
                    r.col(|ui| {
                        ui.label(l.map(|x| x.kind().to_string()).unwrap_or_default());
                    });
                    r.col(|ui| {
                        ui.label(l.map(|x| format!("v{}", x.version)).unwrap_or_default());
                    });
                    r.col(|ui| {
                        ui.label(l.map(|x| x.id.to_string()).unwrap_or_default());
                    });
                    r.col(|ui| {
                        ui.label(
                            l.map(|x| x.references.len().to_string())
                                .unwrap_or_default(),
                        );
                    });
                    if r.response().clicked() {
                        open = Some(s.name.clone());
                    }
                });
            });
        if let Some(s) = open {
            cx.actions.push(Action::OpenSubject(s));
        }
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        self.list.respawn(&cx.egui, move || {
            let reg = conn.registry()?;
            let names = reg.subjects(false)?;
            let latest = reg.latest_schemas().unwrap_or(None).unwrap_or_default();
            let mut rows: Vec<SubjectRow> = names
                .into_iter()
                .map(|n| SubjectRow {
                    latest: latest.iter().find(|s| s.subject == n).cloned(),
                    name: n,
                })
                .collect();
            rows.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(rows)
        });
    }
}

const LEVELS: [&str; 7] = [
    "BACKWARD",
    "BACKWARD_TRANSITIVE",
    "FORWARD",
    "FORWARD_TRANSITIVE",
    "FULL",
    "FULL_TRANSITIVE",
    "NONE",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Schema,
    Diff,
    Register,
}

pub struct SubjectPage {
    pub subject: String,
    tab: Tab,
    versions: Task<Vec<i32>>,
    version: Option<i32>,
    schema: Task<Arc<Schema>>,
    compat: Task<(String, bool)>,
    new_level: String,
    diff_a: Option<i32>,
    diff_b: Option<i32>,
    diff: Task<(Arc<Schema>, Arc<Schema>)>,
    reg_text: String,
    reg_type: String,
    reg_refs: String,
    check: Task<(bool, Vec<String>)>,
    op: Task<String>,
    confirm_register: widgets::Confirm,
    confirm_delete_version: widgets::Confirm,
    confirm_delete_subject: widgets::Confirm,
}

impl SubjectPage {
    pub fn new(subject: &str) -> Self {
        SubjectPage {
            subject: subject.to_string(),
            tab: Tab::Schema,
            versions: Task::default(),
            version: None,
            schema: Task::default(),
            compat: Task::default(),
            new_level: String::new(),
            diff_a: None,
            diff_b: None,
            diff: Task::default(),
            reg_text: String::new(),
            reg_type: "AVRO".into(),
            reg_refs: String::new(),
            check: Task::default(),
            op: Task::default(),
            confirm_register: Default::default(),
            confirm_delete_version: Default::default(),
            confirm_delete_subject: Default::default(),
        }
    }

    fn load(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        let s = self.subject.clone();
        self.versions
            .respawn(&cx.egui, move || conn.registry()?.versions(&s));
        let conn = cx.conn.clone();
        let s = self.subject.clone();
        self.compat
            .respawn(&cx.egui, move || conn.registry()?.compatibility(&s));
    }

    fn select(&mut self, cx: &Ctx, v: i32) {
        self.version = Some(v);
        let conn = cx.conn.clone();
        let s = self.subject.clone();
        self.schema = Task::spawn(&cx.egui, move || {
            conn.registry()?.subject_version(&s, &v.to_string())
        });
    }

    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        if cx.conn.registry.is_none() {
            cx.actions.push(Action::Go(Page::Schemas));
            return;
        }
        self.versions.poll();
        self.schema.poll();
        self.compat.poll();
        self.diff.poll();
        self.check.poll();
        if self.op.poll() {
            match self.op.result.take() {
                Some(Ok(m)) => {
                    let gone = m.starts_with("Deleted subject");
                    cx.toast(m);
                    if gone {
                        cx.actions.push(Action::Go(Page::Schemas));
                        return;
                    }
                    self.version = None;
                    self.load(cx);
                }
                Some(Err(e)) => cx.toast(e),
                None => {}
            }
        }
        if self.versions.is_idle() {
            self.load(cx);
        }
        if self.version.is_none()
            && let Some(vs) = self.versions.ok().cloned()
            && let Some(last) = vs.last().copied()
        {
            self.select(cx, last);
            self.diff_b = Some(last);
            self.diff_a = vs.iter().rev().nth(1).copied().or(Some(last));
        }
        ui.horizontal(|ui| {
            if ui.button("← Subjects").clicked() {
                cx.actions.push(Action::Go(Page::Schemas));
            }
            ui.label(RichText::new(&self.subject).size(19.0).strong().monospace());
            if let Some((level, global)) = self.compat.ok() {
                widgets::subtle(
                    ui,
                    format!(
                        "compatibility: {level}{}",
                        if *global { " (global default)" } else { "" }
                    ),
                );
            }
            if self.versions.running() || self.op.running() {
                ui.spinner();
            }
        });
        if let Some(e) = self.versions.err() {
            widgets::error_box(ui, e);
        }
        ui.horizontal(|ui| {
            for (t, l) in [
                (Tab::Schema, "Schema"),
                (Tab::Diff, "Compare versions"),
                (Tab::Register, "Register new version"),
            ] {
                if ui.selectable_label(self.tab == t, l).clicked() {
                    self.tab = t;
                    if t == Tab::Register
                        && self.reg_text.is_empty()
                        && let Some(s) = self.schema.ok()
                    {
                        self.reg_text = widgets::pretty(&s.schema);
                        self.reg_type = s.kind().to_string();
                        self.reg_refs = if s.references.is_empty() {
                            String::new()
                        } else {
                            serde_json::to_string_pretty(&s.references).unwrap_or_default()
                        };
                    }
                }
            }
        });
        ui.separator();
        match self.tab {
            Tab::Schema => self.schema_ui(ui, cx),
            Tab::Diff => self.diff_ui(ui, cx),
            Tab::Register => self.register_ui(ui, cx),
        }
        let subject = self.subject.clone();
        if self.confirm_delete_subject.show(
            &cx.egui,
            "del-subject",
            "Delete subject",
            &format!(
                "Soft-delete subject {subject} and all its versions? Producers using it may fail."
            ),
            &subject,
            "Delete subject",
        ) {
            let conn = cx.conn.clone();
            let s = subject.clone();
            self.op = Task::spawn(&cx.egui, move || {
                conn.registry()?
                    .delete_subject(&s)
                    .map(|_| format!("Deleted subject {s}"))
            });
        }
        if let Some(v) = self.version
            && self.confirm_delete_version.show(
                &cx.egui,
                "del-version",
                "Delete version",
                &format!("Soft-delete version {v} of {subject}?"),
                "",
                "Delete version",
            )
        {
            let conn = cx.conn.clone();
            let s = subject.clone();
            self.op = Task::spawn(&cx.egui, move || {
                conn.registry()?
                    .delete_version(&s, v)
                    .map(|_| format!("Deleted version {v} of {s}"))
            });
        }
    }

    fn schema_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        let versions = self.versions.ok().cloned().unwrap_or_default();
        ui.horizontal_wrapped(|ui| {
            ui.label("Version");
            for v in versions.iter().rev() {
                if ui
                    .selectable_label(self.version == Some(*v), format!("v{v}"))
                    .clicked()
                {
                    self.select(cx, *v);
                }
            }
        });
        let ro = cx.read_only();
        ui.horizontal(|ui| {
            ui.label("Compatibility");
            if self.new_level.is_empty()
                && let Some((l, _)) = self.compat.ok()
            {
                self.new_level = l.clone();
            }
            combo(ui, "compat", &mut self.new_level, &LEVELS, 200.0);
            let changed = self.compat.ok().is_some_and(|(l, _)| *l != self.new_level);
            if ui
                .add_enabled(changed && !ro, egui::Button::new("Set"))
                .clicked()
            {
                let conn = cx.conn.clone();
                let (s, l) = (self.subject.clone(), self.new_level.clone());
                self.op = Task::spawn(&cx.egui, move || {
                    conn.registry()?
                        .set_compatibility(&s, &l)
                        .map(|_| format!("Compatibility of {s} set to {l}"))
                });
            }
            ui.separator();
            if ui
                .add_enabled(
                    !ro && self.version.is_some(),
                    egui::Button::new(
                        RichText::new("Delete version…").color(widgets::err_color(ui)),
                    ),
                )
                .clicked()
            {
                self.confirm_delete_version.ask();
            }
            if ui
                .add_enabled(
                    !ro,
                    egui::Button::new(
                        RichText::new("Delete subject…").color(widgets::err_color(ui)),
                    ),
                )
                .clicked()
            {
                self.confirm_delete_subject.ask();
            }
        });
        let Some(s) = widgets::task_status(ui, &self.schema) else {
            return;
        };
        ui.horizontal(|ui| {
            widgets::subtle(
                ui,
                format!("{} · schema id {} · version {}", s.kind(), s.id, s.version),
            );
            if ui.small_button("Copy").clicked() {
                ui.ctx().copy_text(widgets::pretty(&s.schema));
            }
        });
        if !s.references.is_empty() {
            ui.label(RichText::new("References").strong());
            let mut open = None;
            for r in &s.references {
                ui.horizontal(|ui| {
                    ui.monospace(&r.name);
                    ui.label("→");
                    if ui.link(format!("{} v{}", r.subject, r.version)).clicked() {
                        open = Some(r.subject.clone());
                    }
                });
            }
            if let Some(o) = open {
                cx.actions.push(Action::OpenSubject(o));
            }
        }
        let text = widgets::pretty(&s.schema);
        let mut t = text.as_str();
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                ui.add(
                    egui::TextEdit::multiline(&mut t)
                        .code_editor()
                        .desired_width(f32::INFINITY),
                );
            });
    }

    fn diff_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        let versions = self.versions.ok().cloned().unwrap_or_default();
        let mut changed = false;
        ui.horizontal(|ui| {
            for (label, slot) in [("Old", &mut self.diff_a), ("New", &mut self.diff_b)] {
                ui.label(label);
                let text = slot.map(|v| format!("v{v}")).unwrap_or_default();
                egui::ComboBox::from_id_salt(label)
                    .selected_text(text)
                    .width(80.0)
                    .show_ui(ui, |ui| {
                        for v in versions.iter().rev() {
                            if ui
                                .selectable_label(*slot == Some(*v), format!("v{v}"))
                                .clicked()
                            {
                                *slot = Some(*v);
                                changed = true;
                            }
                        }
                    });
            }
        });
        if (changed || self.diff.is_idle())
            && let (Some(a), Some(b)) = (self.diff_a, self.diff_b)
        {
            let conn = cx.conn.clone();
            let s = self.subject.clone();
            self.diff = Task::spawn(&cx.egui, move || {
                let r = conn.registry()?;
                Ok((
                    r.subject_version(&s, &a.to_string())?,
                    r.subject_version(&s, &b.to_string())?,
                ))
            });
        }
        let Some((a, b)) = widgets::task_status(ui, &self.diff) else {
            return;
        };
        let old = widgets::pretty(&a.schema);
        let new = widgets::pretty(&b.schema);
        let lines = diff_lines(&old, &new);
        let (add, del) = (
            lines.iter().filter(|l| l.0 == '+').count(),
            lines.iter().filter(|l| l.0 == '-').count(),
        );
        widgets::subtle(ui, format!("+{add} -{del} lines"));
        let dark = ui.visuals().dark_mode;
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for (kind, line) in &lines {
                    let (bg, prefix) = match kind {
                        '+' => (
                            if dark {
                                Color32::from_rgb(20, 60, 30)
                            } else {
                                Color32::from_rgb(220, 250, 225)
                            },
                            "+ ",
                        ),
                        '-' => (
                            if dark {
                                Color32::from_rgb(75, 25, 25)
                            } else {
                                Color32::from_rgb(255, 225, 225)
                            },
                            "- ",
                        ),
                        _ => (Color32::TRANSPARENT, "  "),
                    };
                    ui.add(
                        egui::Label::new(
                            RichText::new(format!("{prefix}{line}"))
                                .monospace()
                                .background_color(bg),
                        )
                        .extend(),
                    );
                }
            });
    }

    fn register_ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        let ro = cx.read_only();
        ui.horizontal(|ui| {
            ui.label("Type");
            combo(
                ui,
                "regtype",
                &mut self.reg_type,
                &["AVRO", "PROTOBUF", "JSON"],
                110.0,
            );
            if ui.small_button("Format JSON").clicked() {
                self.reg_text = widgets::pretty(&self.reg_text);
            }
        });
        ui.add(
            egui::TextEdit::multiline(&mut self.reg_text)
                .code_editor()
                .desired_rows(14)
                .desired_width(f32::INFINITY)
                .hint_text("schema"),
        );
        egui::CollapsingHeader::new("References (optional)").default_open(!self.reg_refs.is_empty()).show(ui, |ui| {
            ui.add(egui::TextEdit::multiline(&mut self.reg_refs).code_editor().desired_rows(3).desired_width(f32::INFINITY).hint_text("[{\"name\": \"common.proto\", \"subject\": \"common\", \"version\": 1}]"));
        });
        let parse = |s: &Self| -> Result<Schema, String> {
            let references: Vec<Reference> = if s.reg_refs.trim().is_empty() {
                vec![]
            } else {
                serde_json::from_str(&s.reg_refs).map_err(|e| format!("references: {e}"))?
            };
            Ok(Schema {
                schema: s.reg_text.clone(),
                schema_type: s.reg_type.clone(),
                references,
                ..Default::default()
            })
        };
        ui.horizontal(|ui| {
            if ui
                .add_enabled(
                    !self.check.running(),
                    egui::Button::new("Check compatibility"),
                )
                .clicked()
            {
                match parse(self) {
                    Ok(sc) => {
                        let conn = cx.conn.clone();
                        let s = self.subject.clone();
                        self.check = Task::spawn(&cx.egui, move || {
                            conn.registry()?.check_compatibility(&s, &sc)
                        });
                    }
                    Err(e) => self.check.result = Some(Err(e)),
                }
            }
            let ok = self.check.ok().is_some_and(|(c, _)| *c);
            if ui
                .add_enabled(ok && !ro, egui::Button::new("Register…"))
                .on_disabled_hover_text(
                    "Check compatibility first; the cluster must not be read-only",
                )
                .clicked()
            {
                self.confirm_register.ask();
            }
            if self.check.running() {
                ui.spinner();
            }
        });
        if let Some(e) = self.check.err() {
            widgets::error_box(ui, e);
        }
        if let Some((ok, msgs)) = self.check.ok() {
            if *ok {
                ui.label(
                    RichText::new("Compatible with the latest version")
                        .color(widgets::ok_color(ui)),
                );
            } else {
                ui.label(RichText::new("Not compatible").color(widgets::err_color(ui)));
            }
            for m in msgs {
                ui.add(egui::Label::new(RichText::new(m).small()).wrap());
            }
        }
        let subject = self.subject.clone();
        if self.confirm_register.show(&cx.egui, "register", "Register schema", &format!("Register a new version of {subject}? Producers using \"latest\" will start using it."), "", "Register") {
            match parse(self) {
                Ok(sc) => {
                    let conn = cx.conn.clone();
                    self.check.clear();
                    self.op = Task::spawn(&cx.egui, move || conn.registry()?.register(&subject, &sc).map(|id| format!("Registered: schema id {id}")));
                }
                Err(e) => cx.toast(e),
            }
        }
    }
}

/// A line diff (LCS); large inputs fall back to a plain before/after list.
fn diff_lines(a: &str, b: &str) -> Vec<(char, String)> {
    let a: Vec<&str> = a.lines().collect();
    let b: Vec<&str> = b.lines().collect();
    if a.len() * b.len() > 4_000_000 {
        let mut out: Vec<(char, String)> = a.iter().map(|l| ('-', l.to_string())).collect();
        out.extend(b.iter().map(|l| ('+', l.to_string())));
        return out;
    }
    let (n, m) = (a.len(), b.len());
    let mut dp = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            dp[i][j] = if a[i] == b[j] {
                dp[i + 1][j + 1] + 1
            } else {
                dp[i + 1][j].max(dp[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let mut out = vec![];
    while i < n && j < m {
        if a[i] == b[j] {
            out.push((' ', a[i].to_string()));
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            out.push(('-', a[i].to_string()));
            i += 1;
        } else {
            out.push(('+', b[j].to_string()));
            j += 1;
        }
    }
    out.extend(a[i..].iter().map(|l| ('-', l.to_string())));
    out.extend(b[j..].iter().map(|l| ('+', l.to_string())));
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn diff() {
        let d = super::diff_lines("a\nb\nc", "a\nx\nc");
        assert_eq!(d.iter().map(|x| x.0).collect::<String>(), " -+ ");
    }
}
