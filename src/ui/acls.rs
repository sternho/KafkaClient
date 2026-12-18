//! ACLs: list, search, add, delete one exactly.

use egui::{RichText, Ui};
use egui_extras::{Column, TableBuilder};

use super::Ctx;
use super::task::Task;
use super::widgets::{self, combo};
use crate::kafka::acl::{self, Acl};

pub struct AclsPage {
    list: Task<Vec<Acl>>,
    search: String,
    adding: Option<Acl>,
    op: Task<String>,
    confirm: widgets::Confirm,
    pending_delete: Option<Acl>,
}

impl Default for AclsPage {
    fn default() -> Self {
        AclsPage {
            list: Task::default(),
            search: String::new(),
            adding: None,
            op: Task::default(),
            confirm: Default::default(),
            pending_delete: None,
        }
    }
}

fn names(t: &[(&'static str, i8)]) -> Vec<&'static str> {
    t.iter().map(|(n, _)| *n).collect()
}

impl AclsPage {
    pub fn ui(&mut self, ui: &mut Ui, cx: &mut Ctx) {
        self.list.poll();
        if self.op.poll() {
            match self.op.result.take() {
                Some(Ok(msg)) => {
                    cx.toast(msg);
                    self.adding = None;
                    self.refresh(cx);
                }
                Some(Err(e)) => cx.toast(format!("ACL: {e}")),
                None => {}
            }
        }
        if self.list.is_idle() {
            self.refresh(cx);
        }
        ui.horizontal(|ui| {
            widgets::heading(ui, "ACLs");
            if ui.button("Refresh").clicked() {
                self.refresh(cx);
            }
            if ui
                .add_enabled(!cx.read_only(), egui::Button::new("+ Add ACL"))
                .on_disabled_hover_text("The cluster is read-only")
                .clicked()
            {
                self.adding = Some(Acl {
                    resource_type: "TOPIC".into(),
                    pattern_type: "LITERAL".into(),
                    principal: "User:".into(),
                    host: "*".into(),
                    operation: "READ".into(),
                    permission: "ALLOW".into(),
                    ..Default::default()
                });
            }
            widgets::search_box(ui, &mut self.search, "Search principal, resource…", 260.0);
        });
        ui.add_space(4.0);
        if let Some(mut a) = self.adding.take() {
            let mut keep = true;
            egui::Frame::group(ui.style()).show(ui, |ui| {
                ui.label(RichText::new("New ACL").strong());
                egui::Grid::new("acl-form")
                    .num_columns(2)
                    .spacing([12.0, 6.0])
                    .show(ui, |ui| {
                        ui.label("Principal");
                        ui.add(
                            egui::TextEdit::singleline(&mut a.principal)
                                .hint_text("User:alice")
                                .desired_width(260.0),
                        );
                        ui.end_row();
                        ui.label("Resource");
                        ui.horizontal(|ui| {
                            combo(
                                ui,
                                "acl-rt",
                                &mut a.resource_type,
                                &names(&acl::RESOURCE_TYPES),
                                150.0,
                            );
                            combo(
                                ui,
                                "acl-pt",
                                &mut a.pattern_type,
                                &names(&acl::PATTERN_TYPES),
                                100.0,
                            );
                            ui.add(
                                egui::TextEdit::singleline(&mut a.resource_name)
                                    .hint_text("name (kafka-cluster for CLUSTER)")
                                    .desired_width(220.0),
                            );
                        });
                        ui.end_row();
                        ui.label("Operation");
                        combo(
                            ui,
                            "acl-op",
                            &mut a.operation,
                            &names(&acl::OPERATIONS),
                            170.0,
                        );
                        ui.end_row();
                        ui.label("Permission");
                        combo(
                            ui,
                            "acl-perm",
                            &mut a.permission,
                            &names(&acl::PERMISSIONS),
                            100.0,
                        );
                        ui.end_row();
                        ui.label("Host");
                        ui.add(
                            egui::TextEdit::singleline(&mut a.host)
                                .hint_text("* for any host")
                                .desired_width(160.0),
                        );
                        ui.end_row();
                    });
                ui.horizontal(|ui| {
                    if widgets::primary_button(ui, "Create").clicked() && !self.op.running() {
                        let conn = cx.conn.clone();
                        let a = a.clone();
                        self.op = Task::spawn(&cx.egui, move || {
                            conn.create_acl(&a).map(|_| "ACL created".to_string())
                        });
                    }
                    if ui.button("Cancel").clicked() {
                        keep = false;
                    }
                    if self.op.running() {
                        ui.spinner();
                    }
                });
            });
            if keep {
                self.adding = Some(a);
            }
        }
        let Some(list) = widgets::task_status(ui, &self.list) else {
            return;
        };
        let q = self.search.to_lowercase();
        let rows: Vec<&Acl> = list
            .iter()
            .filter(|a| {
                q.is_empty()
                    || format!(
                        "{} {} {} {} {} {}",
                        a.principal,
                        a.resource_type,
                        a.resource_name,
                        a.operation,
                        a.permission,
                        a.host
                    )
                    .to_lowercase()
                    .contains(&q)
            })
            .collect();
        widgets::subtle(ui, format!("{} ACL(s)", rows.len()));
        let mut delete = None;
        let ro = cx.read_only();
        TableBuilder::new(ui)
            .id_salt("acls")
            .striped(true)
            .resizable(true)
            .column(Column::initial(200.0))
            .column(Column::initial(130.0))
            .column(Column::initial(220.0))
            .column(Column::initial(90.0))
            .column(Column::initial(140.0))
            .column(Column::initial(80.0))
            .column(Column::initial(80.0))
            .column(Column::remainder())
            .header(22.0, |mut h| {
                for t in [
                    "Principal",
                    "Resource type",
                    "Resource",
                    "Pattern",
                    "Operation",
                    "Permission",
                    "Host",
                    "",
                ] {
                    h.col(|ui| {
                        ui.strong(t);
                    });
                }
            })
            .body(|body| {
                body.rows(22.0, rows.len(), |mut r| {
                    let a = rows[r.index()];
                    r.col(|ui| {
                        ui.monospace(&a.principal);
                    });
                    r.col(|ui| {
                        ui.label(&a.resource_type);
                    });
                    r.col(|ui| {
                        ui.monospace(&a.resource_name);
                    });
                    r.col(|ui| {
                        ui.label(&a.pattern_type);
                    });
                    r.col(|ui| {
                        ui.label(&a.operation);
                    });
                    r.col(|ui| {
                        let c = if a.permission == "DENY" {
                            widgets::err_color(ui)
                        } else {
                            widgets::ok_color(ui)
                        };
                        ui.label(RichText::new(&a.permission).color(c));
                    });
                    r.col(|ui| {
                        ui.monospace(&a.host);
                    });
                    r.col(|ui| {
                        if ui
                            .add_enabled(!ro, egui::Button::new("Delete").small())
                            .clicked()
                        {
                            delete = Some(a.clone());
                        }
                    });
                });
            });
        if let Some(a) = delete {
            self.pending_delete = Some(a);
            self.confirm.ask();
        }
        if let Some(a) = &self.pending_delete {
            let body = format!(
                "Delete this ACL?\n\n{} {} {} on {} {} ({}) from host {}",
                a.permission,
                a.principal,
                a.operation,
                a.resource_type,
                a.resource_name,
                a.pattern_type,
                a.host
            );
            if self.confirm.show(
                &cx.egui,
                "acl-delete",
                "Delete ACL",
                &body,
                "delete",
                "Delete ACL",
            ) {
                let conn = cx.conn.clone();
                let a = a.clone();
                self.op = Task::spawn(&cx.egui, move || {
                    conn.delete_acl(&a).map(|n| format!("Deleted {n} ACL(s)"))
                });
            }
        }
    }

    fn refresh(&mut self, cx: &Ctx) {
        let conn = cx.conn.clone();
        self.list.respawn(&cx.egui, move || conn.list_acls());
    }
}
