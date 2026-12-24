//! The native window: cluster tabs, navigation and pages.

mod acls;
mod brokers;
mod clusters;
mod consumers;
mod groups;
mod messages;
mod overview;
mod produce;
mod schemas;
mod task;
mod topic;
mod topics;
mod widgets;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use egui::{Color32, RichText};

use crate::config::{Store, Template};
use crate::kafka::{Conn, Env};

/// A page inside a cluster tab.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Page {
    Overview,
    Topics,
    Topic,
    Groups,
    Group,
    Schemas,
    Subject,
    Acls,
    Brokers,
}

/// What a page asks the app to do.
pub enum Action {
    Go(Page),
    OpenTopic(String),
    /// Opens a topic on its Produce tab.
    ProduceTo(String),
    OpenGroup(String),
    /// Opens a group with the offset reset form showing.
    ResetGroup(String),
    OpenSubject(String),
    Toast(String),
    SaveTemplate(Template),
    DeleteTemplate(String),
}

/// What every page gets.
pub struct Ctx<'a> {
    pub conn: Arc<Conn>,
    pub egui: egui::Context,
    pub actions: &'a mut Vec<Action>,
    pub templates: &'a [Template],
}

impl Ctx<'_> {
    pub fn toast(&mut self, s: impl Into<String>) {
        self.actions.push(Action::Toast(s.into()));
    }
    pub fn read_only(&self) -> bool {
        self.conn.cluster.read_only
    }
}

pub struct ClusterTab {
    pub id: String,
    pub name: String,
    pub page: Page,
    overview: overview::OverviewPage,
    topics: topics::TopicsPage,
    topic: Option<topic::TopicPage>,
    groups: groups::GroupsPage,
    group: Option<groups::GroupPage>,
    schemas: schemas::SchemasPage,
    subject: Option<schemas::SubjectPage>,
    acls: acls::AclsPage,
    brokers: brokers::BrokersPage,
}

impl ClusterTab {
    fn new(id: &str, name: &str) -> Self {
        ClusterTab {
            id: id.to_string(),
            name: name.to_string(),
            page: Page::Overview,
            overview: Default::default(),
            topics: Default::default(),
            topic: None,
            groups: Default::default(),
            group: None,
            schemas: Default::default(),
            subject: None,
            acls: Default::default(),
            brokers: Default::default(),
        }
    }
}

struct Toast {
    text: String,
    at: Instant,
}

pub struct App {
    store: Store,
    env: Env,
    conns: HashMap<String, Arc<Conn>>,
    tabs: Vec<ClusterTab>,
    /// None = the Clusters page.
    active: Option<usize>,
    clusters: clusters::ClustersPage,
    toasts: Vec<Toast>,
    load_error: Option<String>,
}

pub const THEMES: [(&str, &str); 3] = [
    ("system", "Theme: system"),
    ("light", "Theme: light"),
    ("dark", "Theme: dark"),
];

fn apply_theme(ctx: &egui::Context, t: &str) {
    ctx.set_theme(match t {
        "light" => egui::ThemePreference::Light,
        "dark" => egui::ThemePreference::Dark,
        _ => egui::ThemePreference::System,
    });
}

/// Adds a Windows font with Chinese / Japanese / Korean glyphs as a
/// fallback, so such topic names and messages are readable.
fn install_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    let windir = std::env::var("WINDIR").unwrap_or_else(|_| "C:\\Windows".into());
    for (name, file) in [
        ("cjk", "msjh.ttc"),
        ("cjk", "msyh.ttc"),
        ("cjk", "YuGothM.ttc"),
        ("cjk", "malgun.ttf"),
    ] {
        let path = std::path::Path::new(&windir).join("Fonts").join(file);
        if let Ok(bytes) = std::fs::read(&path) {
            fonts
                .font_data
                .insert(name.to_owned(), Arc::new(egui::FontData::from_owned(bytes)));
            for fam in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
                fonts.families.entry(fam).or_default().push(name.to_owned());
            }
            break;
        }
    }
    ctx.set_fonts(fonts);
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, store: Result<Store, String>) -> App {
        install_fonts(&cc.egui_ctx);
        cc.egui_ctx.all_styles_mut(|s| {
            s.spacing.item_spacing = egui::vec2(8.0, 6.0);
            s.spacing.button_padding = egui::vec2(8.0, 3.0);
        });
        let (store, load_error) = match store {
            Ok(s) => (s, None),
            Err(e) => {
                // Fall back to an in-memory store next to the exe so the window opens.
                let p = std::env::temp_dir()
                    .join(format!("kafkaclient-{}.yaml", crate::config::new_id()));
                (Store::load(&p).expect("temp config"), Some(e))
            }
        };
        apply_theme(&cc.egui_ctx, store.theme());
        let env = Env {
            client_id: store.client_id().to_string(),
            config_dir: store.dir(),
        };
        App {
            store,
            env,
            conns: HashMap::new(),
            tabs: vec![],
            active: None,
            clusters: Default::default(),
            toasts: vec![],
            load_error,
        }
    }

    fn conn(&mut self, id: &str) -> Result<Arc<Conn>, String> {
        if let Some(c) = self.conns.get(id) {
            return Ok(c.clone());
        }
        let cl = self.store.cluster(id).ok_or("cluster not found")?.clone();
        let c = Conn::open(&cl, &self.env).map_err(|e| format!("{e:#}"))?;
        self.conns.insert(id.to_string(), c.clone());
        Ok(c)
    }

    /// Opens (or switches to) a cluster tab.
    fn open_cluster(&mut self, id: &str) {
        if let Some(i) = self.tabs.iter().position(|t| t.id == id) {
            self.active = Some(i);
            return;
        }
        let Some(c) = self.store.cluster(id) else {
            return;
        };
        self.tabs.push(ClusterTab::new(id, &c.name));
        self.active = Some(self.tabs.len() - 1);
    }

    /// Drops the cached connection and page state after a profile changed.
    fn cluster_changed(&mut self, id: &str) {
        if let Some(c) = self.conns.remove(id) {
            std::thread::spawn(move || c.client.close());
        }
        if let Some(i) = self.tabs.iter().position(|t| t.id == id) {
            let name = self
                .store
                .cluster(id)
                .map(|c| c.name.clone())
                .unwrap_or_default();
            let page = self.tabs[i].page;
            self.tabs[i] = ClusterTab::new(id, &name);
            self.tabs[i].page = match page {
                Page::Topic => Page::Topics,
                Page::Group => Page::Groups,
                Page::Subject => Page::Schemas,
                p => p,
            };
        }
    }

    fn close_tab(&mut self, i: usize) {
        self.tabs.remove(i);
        self.active = match self.active {
            Some(a) if a == i => {
                if self.tabs.is_empty() {
                    None
                } else {
                    Some(i.min(self.tabs.len() - 1))
                }
            }
            Some(a) if a > i => Some(a - 1),
            a => a,
        };
    }

    fn toast(&mut self, s: impl Into<String>) {
        self.toasts.push(Toast {
            text: s.into(),
            at: Instant::now(),
        });
    }

    fn top_bar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label(RichText::new("KafkaClient").strong().size(16.0));
            ui.add_space(8.0);
            if ui
                .selectable_label(self.active.is_none(), "Clusters")
                .clicked()
            {
                self.active = None;
            }
            let mut close = None;
            for (i, t) in self.tabs.iter().enumerate() {
                let color = self
                    .store
                    .cluster(&t.id)
                    .map(|c| c.color.clone())
                    .unwrap_or_default();
                let selected = self.active == Some(i);
                ui.scope(|ui| {
                    egui::Frame::new()
                        .fill(if selected {
                            ui.visuals().selection.bg_fill.gamma_multiply(0.35)
                        } else {
                            ui.visuals().faint_bg_color
                        })
                        .corner_radius(4.0)
                        .inner_margin(egui::Margin::symmetric(6, 2))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                if let Some(c) = parse_color(&color) {
                                    widgets::color_dot(ui, Some(c), 10.0);
                                }
                                if ui
                                    .add(
                                        egui::Label::new(RichText::new(&t.name).strong())
                                            .sense(egui::Sense::click()),
                                    )
                                    .clicked()
                                {
                                    self.active = Some(i);
                                }
                                if ui
                                    .add(egui::Button::new("×").frame(false))
                                    .on_hover_text("Close tab")
                                    .clicked()
                                {
                                    close = Some(i);
                                }
                            });
                        });
                });
            }
            if let Some(i) = close {
                self.close_tab(i);
            }
            if ui
                .button("+")
                .on_hover_text("Open another cluster")
                .clicked()
            {
                self.active = None;
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let mut theme = self.store.theme().to_string();
                if theme.is_empty() {
                    theme = "system".into();
                }
                if widgets::combo_labeled(ui, "theme", &mut theme, &THEMES, 90.0) {
                    apply_theme(ui.ctx(), &theme);
                    if let Err(e) = self.store.set_theme(&theme) {
                        self.toast(format!("cannot save settings: {e:#}"));
                    }
                }
            });
        });
    }

    fn cluster_ui(&mut self, ui: &mut egui::Ui, i: usize) {
        let id = self.tabs[i].id.clone();
        let conn = match self.conn(&id) {
            Ok(c) => c,
            Err(e) => {
                egui::CentralPanel::default().show(ui, |ui| {
                    widgets::error_box(ui, &format!("Cannot open this cluster: {e}"));
                    if ui.button("Edit cluster").clicked() {
                        self.clusters.edit(&self.store, &id);
                        self.active = None;
                    }
                });
                return;
            }
        };
        let read_only = conn.cluster.read_only;
        let has_registry = conn.registry.is_some();
        let tab = &mut self.tabs[i];
        egui::Panel::left("nav").resizable(false).exact_size(170.0).show(ui, |ui| {
          ui.with_layout(egui::Layout::top_down_justified(egui::Align::LEFT), |ui| {
            ui.add_space(6.0);
            ui.label(RichText::new(&tab.name).strong().size(15.0));
            if read_only {
                ui.label(RichText::new("read-only").small().color(widgets::warn_color(ui)))
                    .on_hover_text("Produce, delete, purge, offset reset and config changes are disabled. Edit the cluster to allow them.");
            }
            ui.add_space(8.0);
            let items = [
                (Page::Overview, "Overview", &[Page::Overview][..]),
                (Page::Topics, "Topics", &[Page::Topics, Page::Topic][..]),
                (Page::Groups, "Consumer groups", &[Page::Groups, Page::Group][..]),
                (Page::Schemas, "Schema Registry", &[Page::Schemas, Page::Subject][..]),
                (Page::Acls, "ACLs", &[Page::Acls][..]),
                (Page::Brokers, "Brokers", &[Page::Brokers][..]),
            ];
            for (p, label, group) in items {
                let selected = group.contains(&tab.page);
                let text = if p == Page::Schemas && !has_registry { RichText::new(label).color(widgets::muted(ui)) } else { RichText::new(label) };
                if ui.add(egui::Button::selectable(selected, text).min_size(egui::vec2(0.0, 26.0))).clicked() {
                    tab.page = p;
                }
            }
            if let Some(t) = &tab.topic {
                ui.add_space(10.0);
                widgets::subtle(ui, "Open topic");
                if ui.add(egui::Button::selectable(tab.page == Page::Topic, widgets::ellipsis(&t.name, 22))).on_hover_text(&t.name).clicked() {
                    tab.page = Page::Topic;
                }
            }
            if let Some(g) = &tab.group {
                widgets::subtle(ui, "Open group");
                if ui.add(egui::Button::selectable(tab.page == Page::Group, widgets::ellipsis(&g.name, 22))).on_hover_text(&g.name).clicked() {
                    tab.page = Page::Group;
                }
            }
            if let Some(s) = &tab.subject {
                widgets::subtle(ui, "Open subject");
                if ui.add(egui::Button::selectable(tab.page == Page::Subject, widgets::ellipsis(&s.subject, 22))).on_hover_text(&s.subject).clicked() {
                    tab.page = Page::Subject;
                }
            }
        });
        });
        let mut actions = vec![];
        let templates = self.store.templates().to_vec();
        egui::CentralPanel::default().show(ui, |ui| {
            let mut cx = Ctx {
                conn: conn.clone(),
                egui: ui.ctx().clone(),
                actions: &mut actions,
                templates: &templates,
            };
            match tab.page {
                Page::Overview => tab.overview.ui(ui, &mut cx),
                Page::Topics => tab.topics.ui(ui, &mut cx),
                Page::Topic => match &mut tab.topic {
                    Some(t) => t.ui(ui, &mut cx),
                    None => tab.page = Page::Topics,
                },
                Page::Groups => tab.groups.ui(ui, &mut cx),
                Page::Group => match &mut tab.group {
                    Some(g) => g.ui(ui, &mut cx),
                    None => tab.page = Page::Groups,
                },
                Page::Schemas => tab.schemas.ui(ui, &mut cx),
                Page::Subject => match &mut tab.subject {
                    Some(s) => s.ui(ui, &mut cx),
                    None => tab.page = Page::Schemas,
                },
                Page::Acls => tab.acls.ui(ui, &mut cx),
                Page::Brokers => tab.brokers.ui(ui, &mut cx),
            }
        });
        for a in actions {
            let tab = &mut self.tabs[i];
            match a {
                Action::Go(p) => tab.page = p,
                Action::OpenTopic(t) => {
                    if tab.topic.as_ref().is_none_or(|x| x.name != t) {
                        tab.topic = Some(topic::TopicPage::new(&t));
                    }
                    tab.page = Page::Topic;
                }
                Action::ProduceTo(t) => {
                    if tab.topic.as_ref().is_none_or(|x| x.name != t) {
                        tab.topic = Some(topic::TopicPage::new(&t));
                    }
                    if let Some(tp) = &mut tab.topic {
                        tp.show_produce();
                    }
                    tab.page = Page::Topic;
                }
                Action::OpenGroup(g) => {
                    if tab.group.as_ref().is_none_or(|x| x.name != g) {
                        tab.group = Some(groups::GroupPage::new(&g));
                    }
                    tab.page = Page::Group;
                }
                Action::ResetGroup(g) => {
                    if tab.group.as_ref().is_none_or(|x| x.name != g) {
                        tab.group = Some(groups::GroupPage::new(&g));
                    }
                    if let Some(gp) = &mut tab.group {
                        gp.show_reset();
                    }
                    tab.page = Page::Group;
                }
                Action::OpenSubject(s) => {
                    if tab.subject.as_ref().is_none_or(|x| x.subject != s) {
                        tab.subject = Some(schemas::SubjectPage::new(&s));
                    }
                    tab.page = Page::Subject;
                }
                Action::Toast(s) => self.toast(s),
                Action::SaveTemplate(t) => match self.store.save_template(t) {
                    Ok(t) => self.toast(format!("Template {:?} saved", t.name)),
                    Err(e) => self.toast(format!("Cannot save template: {e:#}")),
                },
                Action::DeleteTemplate(id) => {
                    if let Err(e) = self.store.delete_template(&id) {
                        self.toast(format!("Cannot delete template: {e:#}"));
                    }
                }
            }
        }
    }

    fn toasts_ui(&mut self, ctx: &egui::Context) {
        self.toasts
            .retain(|t| t.at.elapsed() < Duration::from_secs(5));
        if self.toasts.is_empty() {
            return;
        }
        egui::Area::new(egui::Id::unique("toasts"))
            .anchor(egui::Align2::RIGHT_BOTTOM, [-16.0, -16.0])
            .show(ctx, |ui| {
                for t in &self.toasts {
                    egui::Frame::popup(ui.style()).show(ui, |ui| {
                        ui.set_max_width(380.0);
                        ui.add(egui::Label::new(&t.text).wrap());
                    });
                }
            });
        ctx.request_repaint_after(Duration::from_millis(500));
    }
}

pub fn parse_color(s: &str) -> Option<Color32> {
    let h = s.strip_prefix('#')?;
    if h.len() != 6 {
        return None;
    }
    let v = u32::from_str_radix(h, 16).ok()?;
    Some(Color32::from_rgb((v >> 16) as u8, (v >> 8) as u8, v as u8))
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::Panel::top("top").show(ui, |ui| {
            ui.add_space(4.0);
            self.top_bar(ui);
            ui.add_space(2.0);
        });
        if let Some(e) = &self.load_error {
            let e = e.clone();
            egui::Panel::top("load-error").show(ui, |ui| {
                widgets::error_box(
                    ui,
                    &format!("Cannot read the settings file: {e}. Changes will not be saved."),
                );
            });
        }
        match self.active {
            Some(i) if i < self.tabs.len() => self.cluster_ui(ui, i),
            _ => {
                self.active = None;
                let mut open = None;
                let mut changed = vec![];
                egui::CentralPanel::default().show(ui, |ui| {
                    let r = self.clusters.ui(ui, &mut self.store, &self.env);
                    open = r.open;
                    changed = r.changed;
                    if let Some(t) = r.toast {
                        self.toasts.push(Toast {
                            text: t,
                            at: Instant::now(),
                        });
                    }
                });
                for id in changed {
                    if self.store.cluster(&id).is_none() {
                        if let Some(i) = self.tabs.iter().position(|t| t.id == id) {
                            self.close_tab(i);
                        }
                        self.conns.remove(&id);
                    } else {
                        self.cluster_changed(&id);
                    }
                }
                if let Some(id) = open {
                    self.open_cluster(&id);
                }
            }
        }
        let ctx = ui.ctx().clone();
        self.toasts_ui(&ctx);
    }
}
