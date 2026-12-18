//! The Clusters page: saved connection profiles and the profile editor.

use egui::{RichText, Ui};

use super::task::Task;
use super::widgets::{self, combo, combo_labeled};
use crate::config::{self, Cluster, Store};
use crate::kafka::{self, Env, TestResult};

const COLORS: [&str; 8] = [
    "", "#e5484d", "#f76b15", "#ffc53d", "#46a758", "#0090ff", "#8e4ec6", "#8d8d8d",
];

#[derive(Default)]
pub struct ClustersPage {
    editing: Option<Editor>,
    confirm_delete: widgets::Confirm,
    delete_id: String,
}

struct Editor {
    c: Cluster,
    bootstrap: String,
    extensions: String,
    test: Task<TestResult>,
    error: String,
    is_new: bool,
}

pub struct Outcome {
    pub open: Option<String>,
    /// Clusters that were saved or deleted.
    pub changed: Vec<String>,
    pub toast: Option<String>,
}

fn editor(c: Cluster, is_new: bool) -> Editor {
    Editor {
        bootstrap: c.bootstrap_servers.join(", "),
        extensions: c
            .sasl
            .oauth
            .extensions
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("\n"),
        c,
        test: Task::default(),
        error: String::new(),
        is_new,
    }
}

impl ClustersPage {
    pub fn edit(&mut self, store: &Store, id: &str) {
        if let Some(c) = store.cluster(id) {
            self.editing = Some(editor(c.clone(), false));
        }
    }

    pub fn ui(&mut self, ui: &mut Ui, store: &mut Store, env: &Env) -> Outcome {
        let mut out = Outcome {
            open: None,
            changed: vec![],
            toast: None,
        };
        if let Some(ed) = &mut self.editing {
            match edit_ui(ui, ed, env) {
                EditResult::None => {}
                EditResult::Cancel => self.editing = None,
                EditResult::Save => {
                    let mut c = ed.c.clone();
                    c.bootstrap_servers = vec![ed.bootstrap.clone()];
                    c.sasl.oauth.extensions = parse_ext(&ed.extensions);
                    match store.save_cluster(c) {
                        Ok(saved) => {
                            out.changed.push(saved.id.clone());
                            out.toast = Some(format!("Saved {}", saved.name));
                            if ed.is_new {
                                out.open = Some(saved.id);
                            }
                            self.editing = None;
                        }
                        Err(e) => ed.error = format!("{e:#}"),
                    }
                }
            }
            return out;
        }

        widgets::heading(ui, "Clusters");
        ui.add_space(4.0);
        for w in &store.warnings {
            widgets::error_box(ui, w);
        }
        ui.horizontal(|ui| {
            if widgets::primary_button(ui, "+ Add cluster").clicked() {
                self.editing = Some(editor(Cluster::new_default(), true));
            }
        });
        ui.add_space(8.0);
        if store.clusters().is_empty() {
            widgets::info_box(
                ui,
                "No clusters yet. Click “+ Add cluster”, enter the bootstrap servers (e.g. localhost:9092), then Test connection and Save.",
            );
        }
        let clusters = store.clusters().to_vec();
        egui::ScrollArea::vertical()
            .auto_shrink([false, true])
            .max_height(ui.available_height() - 40.0)
            .show(ui, |ui| {
                for c in &clusters {
                    egui::Frame::group(ui.style()).show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal(|ui| {
                            if let Some(col) = super::parse_color(&c.color) {
                                widgets::color_dot(ui, Some(col), 14.0);
                            }
                            ui.vertical(|ui| {
                                ui.horizontal(|ui| {
                                    ui.label(RichText::new(&c.name).strong().size(15.0));
                                    if c.read_only {
                                        ui.label(
                                            RichText::new("read-only")
                                                .small()
                                                .color(widgets::warn_color(ui)),
                                        );
                                    }
                                    if c.schema_registry.enabled() {
                                        ui.label(
                                            RichText::new("schema registry")
                                                .small()
                                                .color(widgets::muted(ui)),
                                        );
                                    }
                                });
                                let mut sec = c.security.clone();
                                if c.uses_sasl() {
                                    sec = format!("{sec} / {}", c.sasl.mechanism);
                                }
                                widgets::subtle(
                                    ui,
                                    format!("{}  ·  {sec}", c.bootstrap_servers.join(", ")),
                                );
                            });
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if widgets::danger_button(ui, "Delete").clicked() {
                                        self.delete_id = c.id.clone();
                                        self.confirm_delete.ask();
                                    }
                                    if ui.button("Duplicate").clicked() {
                                        let mut d = c.clone();
                                        d.id.clear();
                                        d.name = format!("{} (copy)", c.name);
                                        self.editing = Some(editor(d, true));
                                    }
                                    if ui.button("Edit").clicked() {
                                        self.editing = Some(editor(c.clone(), false));
                                    }
                                    if widgets::primary_button(ui, "Open").clicked() {
                                        out.open = Some(c.id.clone());
                                    }
                                },
                            );
                        });
                    });
                }
            });
        let name = store
            .cluster(&self.delete_id)
            .map(|c| c.name.clone())
            .unwrap_or_default();
        if self.confirm_delete.show(
            ui.ctx(),
            "delete-cluster",
            "Delete cluster profile",
            &format!("Delete the saved profile {name:?}? The Kafka cluster itself is not touched."),
            "",
            "Delete",
        ) {
            match store.delete_cluster(&self.delete_id) {
                Ok(()) => out.changed.push(self.delete_id.clone()),
                Err(e) => out.toast = Some(format!("{e:#}")),
            }
        }
        ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
            ui.horizontal(|ui| {
                widgets::subtle(ui, format!("Settings: {}", store.path().display()));
                widgets::subtle(ui, "·");
                widgets::subtle(ui, format!("Kafka client.id: {}", store.client_id()));
                if ui.small_button("Copy").on_hover_text("Give this to your Kafka admins if they want to identify this tool or set a quota for it.").clicked() {
                    ui.ctx().copy_text(store.client_id().to_string());
                }
            });
        });
        out
    }
}

fn parse_ext(s: &str) -> indexmap::IndexMap<String, String> {
    s.lines()
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .filter(|(k, _)| !k.is_empty())
        .collect()
}

enum EditResult {
    None,
    Cancel,
    Save,
}

fn field(ui: &mut Ui, label: &str) {
    ui.label(RichText::new(label).color(widgets::muted(ui)));
}

fn text(ui: &mut Ui, v: &mut String, hint: &str) {
    ui.add(
        egui::TextEdit::singleline(v)
            .hint_text(hint)
            .desired_width(380.0),
    );
}

fn secret(ui: &mut Ui, v: &mut config::Secret, hint: &str) {
    ui.add(
        egui::TextEdit::singleline(&mut v.0)
            .password(true)
            .hint_text(hint)
            .desired_width(380.0),
    );
}

/// A PEM: paste it, or pick a file.
fn pem(ui: &mut Ui, id: &str, pem: &mut String, file: &mut String) {
    ui.vertical(|ui| {
        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(file)
                    .hint_text("file path (absolute, or relative to the exe)")
                    .desired_width(300.0),
            );
            if ui.button("Browse…").clicked()
                && let Some(p) = rfd::FileDialog::new()
                    .add_filter("PEM", &["pem", "crt", "cer", "key"])
                    .add_filter("All files", &["*"])
                    .pick_file()
            {
                *file = p.to_string_lossy().into_owned();
            }
        });
        egui::CollapsingHeader::new("…or paste PEM")
            .id_salt(id)
            .default_open(!pem.is_empty())
            .show(ui, |ui| {
                ui.add(
                    egui::TextEdit::multiline(pem)
                        .code_editor()
                        .desired_rows(3)
                        .desired_width(380.0)
                        .hint_text("-----BEGIN CERTIFICATE-----"),
                );
            });
    });
}

fn edit_ui(ui: &mut Ui, ed: &mut Editor, env: &Env) -> EditResult {
    ed.test.poll();
    let mut res = EditResult::None;
    widgets::heading(
        ui,
        if ed.is_new {
            "Add cluster"
        } else {
            "Edit cluster"
        },
    );
    ui.add_space(6.0);
    egui::ScrollArea::vertical().auto_shrink([false, false]).max_height(ui.available_height() - 50.0).show(ui, |ui| {
        let c = &mut ed.c;
        egui::Grid::new("cluster-form").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
            field(ui, "Name");
            text(ui, &mut c.name, "e.g. prod");
            ui.end_row();
            field(ui, "Color");
            ui.horizontal(|ui| {
                for col in COLORS {
                    let selected = c.color == col;
                    let r = widgets::color_dot(ui, super::parse_color(col), 18.0).on_hover_text(if col.is_empty() { "no color" } else { col });
                    if selected {
                        ui.painter().rect_stroke(r.rect.expand(3.0), 4.0, ui.visuals().selection.stroke, egui::StrokeKind::Outside);
                    }
                    if r.clicked() {
                        c.color = col.to_string();
                    }
                }
            });
            ui.end_row();
            field(ui, "Bootstrap servers");
            ui.add(egui::TextEdit::singleline(&mut ed.bootstrap).hint_text("host1:9092, host2:9092").desired_width(380.0));
            ui.end_row();
            field(ui, "Security protocol");
            combo(ui, "sec", &mut c.security, &config::SECURITY_PROTOCOLS, 200.0);
            ui.end_row();
        });

        if c.uses_sasl() {
            ui.add_space(8.0);
            ui.label(RichText::new("SASL").strong());
            egui::Grid::new("sasl-form").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
                field(ui, "Mechanism");
                if c.sasl.mechanism.is_empty() {
                    c.sasl.mechanism = config::MECH_PLAIN.into();
                }
                combo(ui, "mech", &mut c.sasl.mechanism, &config::SASL_MECHANISMS, 200.0);
                ui.end_row();
                match c.sasl.mechanism.as_str() {
                    config::MECH_OAUTH => {
                        let o = &mut c.sasl.oauth;
                        if o.mode.is_empty() {
                            o.mode = "static".into();
                        }
                        field(ui, "Token");
                        combo_labeled(ui, "oauth-mode", &mut o.mode, &[("static", "A fixed token"), ("clientCredentials", "OAuth 2 client credentials")], 240.0);
                        ui.end_row();
                        if o.mode == "static" {
                            field(ui, "Access token");
                            secret(ui, &mut o.token, "token");
                            ui.end_row();
                        } else {
                            field(ui, "Token URL");
                            text(ui, &mut o.token_url, "https://idp.example.com/oauth2/token");
                            ui.end_row();
                            field(ui, "Client ID");
                            text(ui, &mut o.client_id, "");
                            ui.end_row();
                            field(ui, "Client secret");
                            secret(ui, &mut o.client_secret, "");
                            ui.end_row();
                            field(ui, "Scope");
                            text(ui, &mut o.scope, "optional, space separated");
                            ui.end_row();
                        }
                        field(ui, "SASL extensions");
                        ui.add(egui::TextEdit::multiline(&mut ed.extensions).hint_text("key=value, one per line (e.g. logicalCluster=lkc-123)").desired_rows(2).desired_width(380.0));
                        ui.end_row();
                    }
                    config::MECH_AWS => {
                        let a = &mut c.sasl.aws;
                        if a.mode.is_empty() {
                            a.mode = "default".into();
                        }
                        field(ui, "Credentials");
                        combo_labeled(ui, "aws-mode", &mut a.mode, &[("default", "AWS profile / environment"), ("static", "Access keys")], 240.0);
                        ui.end_row();
                        if a.mode == "default" {
                            field(ui, "Profile");
                            text(ui, &mut a.profile, "default (from ~/.aws/config, SSO works after `aws sso login`)");
                            ui.end_row();
                        } else {
                            field(ui, "Access key ID");
                            text(ui, &mut a.access_key_id, "AKIA…");
                            ui.end_row();
                            field(ui, "Secret access key");
                            secret(ui, &mut a.secret_access_key, "");
                            ui.end_row();
                            field(ui, "Session token");
                            secret(ui, &mut a.session_token, "optional");
                            ui.end_row();
                        }
                    }
                    _ => {
                        field(ui, "Username");
                        text(ui, &mut c.sasl.username, "");
                        ui.end_row();
                        field(ui, "Password");
                        secret(ui, &mut c.sasl.password, "");
                        ui.end_row();
                    }
                }
            });
        }

        if c.uses_tls() {
            ui.add_space(8.0);
            ui.label(RichText::new("TLS").strong());
            egui::Grid::new("tls-form").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
                field(ui, "CA certificate");
                pem(ui, "ca", &mut c.tls.ca_pem, &mut c.tls.ca_file);
                ui.end_row();
                field(ui, "Client certificate");
                pem(ui, "cert", &mut c.tls.cert_pem, &mut c.tls.cert_file);
                ui.end_row();
                field(ui, "Client key");
                ui.vertical(|ui| {
                    ui.horizontal(|ui| {
                        ui.add(egui::TextEdit::singleline(&mut c.tls.key_file).hint_text("file path").desired_width(300.0));
                        if ui.button("Browse…").clicked()
                            && let Some(p) = rfd::FileDialog::new().pick_file()
                        {
                            c.tls.key_file = p.to_string_lossy().into_owned();
                        }
                    });
                    egui::CollapsingHeader::new("…or paste PEM").id_salt("key").default_open(!c.tls.key_pem.is_empty()).show(ui, |ui| {
                        ui.add(egui::TextEdit::multiline(&mut c.tls.key_pem.0).password(true).desired_rows(3).desired_width(380.0));
                    });
                });
                ui.end_row();
                field(ui, "");
                ui.checkbox(&mut c.tls.insecure_skip_verify, "Skip certificate verification (testing only)");
                ui.end_row();
            });
            widgets::subtle(ui, "Without a CA certificate, the Windows certificate store is used.");
        }

        ui.add_space(8.0);
        ui.label(RichText::new("Schema Registry (optional)").strong());
        egui::Grid::new("sr-form").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
            let r = &mut c.schema_registry;
            field(ui, "URL");
            text(ui, &mut r.url, "https://registry:8081");
            ui.end_row();
            if !r.url.is_empty() {
                field(ui, "Username");
                text(ui, &mut r.username, "optional");
                ui.end_row();
                field(ui, "Password");
                secret(ui, &mut r.password, "optional");
                ui.end_row();
                field(ui, "Bearer token");
                secret(ui, &mut r.token, "optional, instead of username/password");
                ui.end_row();
                field(ui, "");
                ui.horizontal(|ui| {
                    ui.checkbox(&mut r.use_cluster_tls, "Use the cluster's CA and client certificate");
                    ui.checkbox(&mut r.insecure_skip_verify, "Skip certificate verification");
                });
                ui.end_row();
            }
        });

        ui.add_space(8.0);
        ui.label(RichText::new("Safety").strong());
        egui::Grid::new("safety-form").num_columns(2).spacing([16.0, 8.0]).show(ui, |ui| {
            field(ui, "");
            ui.checkbox(&mut c.read_only, "Read-only (no produce, delete, purge, offset reset or config changes)");
            ui.end_row();
            field(ui, "Max read speed");
            ui.horizontal(|ui| {
                let mut v = if c.max_read_mbps <= 0 { config::DEFAULT_MAX_READ_MBPS } else { c.max_read_mbps };
                if ui.add(egui::DragValue::new(&mut v).range(1..=200).suffix(" MB/s")).changed() {
                    c.max_read_mbps = v;
                }
                widgets::subtle(ui, "caps how fast messages are read when browsing or searching");
            });
            ui.end_row();
        });

        ui.add_space(8.0);
        if let Some(r) = ed.test.ok() {
            if r.ok {
                let mut s = format!("Connected: {} broker(s), cluster id {}, Kafka {}, {} ms", r.brokers, r.cluster_id, r.version, r.latency_ms);
                match &r.registry {
                    Some(Ok(n)) => s.push_str(&format!("\nSchema Registry: {n} subject(s)")),
                    Some(Err(e)) => s.push_str(&format!("\nSchema Registry error: {e}")),
                    None => {}
                }
                ui.label(RichText::new(s).color(widgets::ok_color(ui)));
            } else {
                widgets::error_box(ui, &r.error);
            }
        }
        if let Some(e) = ed.test.err() {
            widgets::error_box(ui, e);
        }
        if !ed.error.is_empty() {
            widgets::error_box(ui, &ed.error.clone());
        }
    });
    ui.separator();
    ui.horizontal(|ui| {
        if widgets::primary_button(ui, "Save").clicked() {
            res = EditResult::Save;
        }
        let testing = ed.test.running();
        if ui
            .add_enabled(!testing, egui::Button::new("Test connection"))
            .clicked()
        {
            let mut c = ed.c.clone();
            c.bootstrap_servers = vec![ed.bootstrap.clone()];
            c.sasl.oauth.extensions = parse_ext(&ed.extensions);
            if c.name.trim().is_empty() {
                c.name = "test".into();
            }
            match c.validate() {
                Ok(()) => {
                    let env = env.clone();
                    ed.test = Task::spawn(ui.ctx(), move || Ok(kafka::test(&c, &env)));
                }
                Err(e) => ed.test.result = Some(Err(format!("{e:#}"))),
            }
        }
        if testing {
            ui.spinner();
        }
        if ui.button("Cancel").clicked() {
            res = EditResult::Cancel;
        }
    });
    res
}
