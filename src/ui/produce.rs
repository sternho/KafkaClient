//! Producing messages, with templates and Schema Registry serialization.

use egui::{RichText, Ui};

use super::task::Task;
use super::widgets::{self, combo};
use super::{Action, Ctx};
use crate::config::{Header, SchemaRef, Template};
use crate::kafka::codec::{FMT_SCHEMA, PRODUCE_FORMATS};
use crate::kafka::produce::{ProduceReq, ProduceResult};

pub struct ProducePage {
    topic: String,
    key: String,
    key_null: bool,
    key_format: String,
    key_schema: SchemaRef,
    value: String,
    value_null: bool,
    value_format: String,
    value_schema: SchemaRef,
    headers: Vec<(String, String)>,
    partition: i32,
    count: usize,
    interpolate: bool,
    task: Task<ProduceResult>,
    template_name: String,
    template_id: String,
    subjects: Task<Vec<String>>,
    messages: Task<Vec<String>>,
}

impl ProducePage {
    pub fn new(topic: &str) -> Self {
        ProducePage {
            topic: topic.to_string(),
            key: String::new(),
            key_null: false,
            key_format: "string".into(),
            key_schema: SchemaRef {
                subject: format!("{topic}-key"),
                ..Default::default()
            },
            value: String::new(),
            value_null: false,
            value_format: "string".into(),
            value_schema: SchemaRef {
                subject: format!("{topic}-value"),
                ..Default::default()
            },
            headers: vec![],
            partition: -1,
            count: 1,
            interpolate: true,
            task: Task::default(),
            template_name: String::new(),
            template_id: String::new(),
            subjects: Task::default(),
            messages: Task::default(),
        }
    }

    fn load_template(&mut self, t: &Template) {
        self.template_id = t.id.clone();
        self.template_name = t.name.clone();
        self.key = t.key.clone();
        self.key_null = t.key_format == "null";
        self.key_format = if t.key_format.is_empty() || t.key_format == "null" {
            "string".into()
        } else {
            t.key_format.clone()
        };
        self.value = t.value.clone();
        self.value_null = t.value_format == "null";
        self.value_format = if t.value_format.is_empty() || t.value_format == "null" {
            "string".into()
        } else {
            t.value_format.clone()
        };
        self.headers = t
            .headers
            .iter()
            .map(|h| (h.key.clone(), h.value.clone()))
            .collect();
        if let Some(s) = &t.key_schema {
            self.key_schema = s.clone();
        }
        if let Some(s) = &t.value_schema {
            self.value_schema = s.clone();
        }
    }

    fn to_template(&self) -> Template {
        Template {
            id: self.template_id.clone(),
            name: self.template_name.trim().to_string(),
            topic: self.topic.clone(),
            key: self.key.clone(),
            key_format: if self.key_null {
                "null".into()
            } else {
                self.key_format.clone()
            },
            value: self.value.clone(),
            value_format: if self.value_null {
                "null".into()
            } else {
                self.value_format.clone()
            },
            headers: self
                .headers
                .iter()
                .map(|(k, v)| Header {
                    key: k.clone(),
                    value: v.clone(),
                })
                .collect(),
            key_schema: (self.key_format == FMT_SCHEMA).then(|| self.key_schema.clone()),
            value_schema: (self.value_format == FMT_SCHEMA).then(|| self.value_schema.clone()),
        }
    }

    fn schema_ui(
        ui: &mut Ui,
        id: &str,
        s: &mut SchemaRef,
        subjects: Option<&Vec<String>>,
        messages: Option<&Vec<String>>,
    ) {
        ui.horizontal(|ui| {
            ui.label("Subject");
            egui::ComboBox::from_id_salt((id, "subj"))
                .selected_text(s.subject.as_str())
                .width(260.0)
                .show_ui(ui, |ui| {
                    ui.add(egui::TextEdit::singleline(&mut s.subject).hint_text("subject"));
                    if let Some(list) = subjects {
                        for x in list {
                            if ui.selectable_label(&s.subject == x, x).clicked() {
                                s.subject = x.clone();
                            }
                        }
                    }
                });
            ui.label("Version");
            ui.add(
                egui::TextEdit::singleline(&mut s.version)
                    .hint_text("latest")
                    .desired_width(60.0),
            );
            if let Some(ms) = messages
                && !ms.is_empty()
            {
                ui.label("Message");
                let mut m = if s.message.is_empty() {
                    ms[0].clone()
                } else {
                    s.message.clone()
                };
                let opts: Vec<&str> = ms.iter().map(String::as_str).collect();
                if combo(ui, (id, "msg"), &mut m, &opts, 200.0) {
                    s.message = m;
                }
            }
        });
    }

    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx, partitions: usize) {
        self.task.poll();
        self.subjects.poll();
        self.messages.poll();
        if cx.read_only() {
            widgets::info_box(
                ui,
                "The cluster is read-only. Edit the cluster profile to allow producing.",
            );
            return;
        }
        let uses_schema = self.key_format == FMT_SCHEMA || self.value_format == FMT_SCHEMA;
        if uses_schema && self.subjects.is_idle() && cx.conn.registry.is_some() {
            let conn = cx.conn.clone();
            self.subjects = Task::spawn(&cx.egui, move || conn.registry()?.subjects(false));
        }
        if self.value_format == FMT_SCHEMA
            && self.messages.is_idle()
            && cx.conn.registry.is_some()
            && !self.value_schema.subject.is_empty()
        {
            let conn = cx.conn.clone();
            let s = self.value_schema.clone();
            self.messages = Task::spawn(&cx.egui, move || {
                Ok(conn.registry()?.subject_messages(&s.subject, &s.version)?.1)
            });
        }

        egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
            // Templates
            ui.horizontal(|ui| {
                ui.label("Template");
                let mine: Vec<Template> = cx.templates.to_vec();
                let current = mine.iter().find(|t| t.id == self.template_id).map(|t| t.name.clone()).unwrap_or_else(|| "(none)".into());
                let mut load = None;
                egui::ComboBox::from_id_salt("tpl").selected_text(current).width(220.0).show_ui(ui, |ui| {
                    if ui.selectable_label(self.template_id.is_empty(), "(none)").clicked() {
                        self.template_id.clear();
                        self.template_name.clear();
                    }
                    for t in &mine {
                        let label = if t.topic.is_empty() || t.topic == self.topic { t.name.clone() } else { format!("{}  ({})", t.name, t.topic) };
                        if ui.selectable_label(t.id == self.template_id, label).clicked() {
                            load = Some(t.clone());
                        }
                    }
                });
                if let Some(t) = load {
                    self.load_template(&t);
                }
                ui.add(egui::TextEdit::singleline(&mut self.template_name).hint_text("template name").desired_width(160.0));
                if ui.button("Save template").clicked() {
                    if self.template_name.trim().is_empty() {
                        cx.toast("Enter a template name first");
                    } else {
                        cx.actions.push(Action::SaveTemplate(self.to_template()));
                    }
                }
                if !self.template_id.is_empty() && ui.button("Save as new").clicked() {
                    let mut t = self.to_template();
                    t.id.clear();
                    cx.actions.push(Action::SaveTemplate(t));
                }
                if !self.template_id.is_empty() && widgets::danger_button(ui, "Delete template").clicked() {
                    cx.actions.push(Action::DeleteTemplate(self.template_id.clone()));
                    self.template_id.clear();
                }
            });
            ui.separator();

            // Key
            ui.horizontal(|ui| {
                ui.label(RichText::new("Key").strong());
                ui.checkbox(&mut self.key_null, "null");
                if !self.key_null {
                    combo(ui, "pkf", &mut self.key_format, &PRODUCE_FORMATS[..PRODUCE_FORMATS.len() - 1], 90.0);
                }
            });
            if !self.key_null {
                if self.key_format == FMT_SCHEMA {
                    Self::schema_ui(ui, "key", &mut self.key_schema, self.subjects.ok(), None);
                }
                ui.add(egui::TextEdit::singleline(&mut self.key).font(egui::TextStyle::Monospace).desired_width(f32::INFINITY).hint_text("key (e.g. order-{{i}})"));
            }
            ui.add_space(6.0);

            // Value
            ui.horizontal(|ui| {
                ui.label(RichText::new("Value").strong());
                ui.checkbox(&mut self.value_null, "null (tombstone)");
                if !self.value_null {
                    let before = self.value_schema.clone();
                    combo(ui, "pvf", &mut self.value_format, &PRODUCE_FORMATS[..PRODUCE_FORMATS.len() - 1], 90.0);
                    if self.value_format == "json" && ui.small_button("Format JSON").clicked() {
                        self.value = widgets::pretty(&self.value);
                    }
                    let _ = before;
                }
            });
            if !self.value_null {
                if self.value_format == FMT_SCHEMA {
                    if cx.conn.registry.is_none() {
                        widgets::error_box(ui, "No Schema Registry is configured for this cluster (edit the cluster to add one).");
                    }
                    let before = self.value_schema.clone();
                    Self::schema_ui(ui, "value", &mut self.value_schema, self.subjects.ok(), self.messages.ok());
                    if before.subject != self.value_schema.subject || before.version != self.value_schema.version {
                        self.messages.clear();
                    }
                    widgets::subtle(ui, "Write the value as JSON; it is serialized with the registered schema. The registry is never written to.");
                }
                ui.add(
                    egui::TextEdit::multiline(&mut self.value)
                        .code_editor()
                        .desired_rows(10)
                        .desired_width(f32::INFINITY)
                        .hint_text("{\"id\": \"{{uuid}}\", \"n\": {{i}}, \"at\": {{now}}}"),
                );
            }
            ui.add_space(6.0);

            // Headers
            ui.horizontal(|ui| {
                ui.label(RichText::new("Headers").strong());
                if ui.small_button("+ Add header").clicked() {
                    self.headers.push((String::new(), String::new()));
                }
            });
            let mut remove = None;
            for (i, (k, v)) in self.headers.iter_mut().enumerate() {
                ui.horizontal(|ui| {
                    ui.add(egui::TextEdit::singleline(k).hint_text("name").desired_width(180.0));
                    ui.add(egui::TextEdit::singleline(v).hint_text("value").desired_width(320.0));
                    if ui.button("×").clicked() {
                        remove = Some(i);
                    }
                });
            }
            if let Some(i) = remove {
                self.headers.remove(i);
            }
            ui.add_space(6.0);

            // Options
            ui.horizontal(|ui| {
                ui.label("Partition");
                let label = if self.partition < 0 { "auto (key hash / round robin)".to_string() } else { self.partition.to_string() };
                egui::ComboBox::from_id_salt("ppart").selected_text(label).width(200.0).show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.partition, -1, "auto (key hash / round robin)");
                    for p in 0..partitions as i32 {
                        ui.selectable_value(&mut self.partition, p, p.to_string());
                    }
                });
                ui.label("Copies");
                ui.add(egui::DragValue::new(&mut self.count).range(1..=crate::kafka::produce::MAX_PRODUCE_COUNT));
                ui.checkbox(&mut self.interpolate, "Replace placeholders")
                    .on_hover_text("{{i}} = copy number, {{uuid}} = random UUID, {{now}} = time in ms, {{random}} = random number");
            });
            widgets::subtle(ui, "Keys are hashed with murmur2 like the Java client, so a key goes to the same partition as with Java producers. Topics are never created automatically.");
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let label = if self.count > 1 { format!("Send {} messages", self.count) } else { "Send".to_string() };
                if ui.add_enabled(!self.task.running(), egui::Button::new(RichText::new(label).color(egui::Color32::WHITE)).fill(ui.visuals().selection.bg_fill)).clicked() {
                    let req = ProduceReq {
                        key: (!self.key_null).then(|| self.key.clone()),
                        key_format: self.key_format.clone(),
                        key_schema: (self.key_format == FMT_SCHEMA).then(|| self.key_schema.clone()),
                        value: (!self.value_null).then(|| self.value.clone()),
                        value_format: self.value_format.clone(),
                        value_schema: (self.value_format == FMT_SCHEMA).then(|| self.value_schema.clone()),
                        headers: self.headers.clone(),
                        partition: self.partition,
                        count: self.count,
                        interpolate: self.interpolate,
                    };
                    let conn = cx.conn.clone();
                    let t = self.topic.clone();
                    self.task = Task::spawn(&cx.egui, move || conn.produce(&t, &req));
                }
                if self.task.running() {
                    ui.spinner();
                }
            });
            if let Some(e) = self.task.err() {
                widgets::error_box(ui, e);
            }
            if let Some(r) = self.task.ok() {
                let first: Vec<String> = r.records.iter().take(10).map(|(p, o)| format!("p{p}@{o}")).collect();
                ui.label(
                    RichText::new(format!("Sent {} message(s) in {} ms: {}{}", r.count, r.elapsed_ms, first.join(", "), if r.records.len() > 10 { ", …" } else { "" }))
                        .color(widgets::ok_color(ui)),
                );
            }
        });
    }
}
