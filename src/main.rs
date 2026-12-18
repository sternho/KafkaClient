//! KafkaClient: a portable, native Kafka GUI for Windows.
// No console window in release builds.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod kafka;
mod schemareg;
mod secret;
mod ui;

use std::path::PathBuf;

/// The release version (set by the build script from the git tag), or the
/// crate version for local builds.
pub const VERSION: &str = match option_env!("KAFKACLIENT_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

fn icon() -> egui::IconData {
    // A simple round icon drawn at startup: no image files to ship.
    let n = 64usize;
    let mut rgba = vec![0u8; n * n * 4];
    let c = (n as f32 - 1.0) / 2.0;
    for y in 0..n {
        for x in 0..n {
            let d = ((x as f32 - c).powi(2) + (y as f32 - c).powi(2)).sqrt();
            let i = (y * n + x) * 4;
            if d <= c {
                let ring = (d - c * 0.55).abs() < c * 0.12 || d < c * 0.2;
                let (r, g, b) = if ring {
                    (255, 255, 255)
                } else {
                    (35, 110, 230)
                };
                rgba[i..i + 4].copy_from_slice(&[r, g, b, 255]);
            }
        }
    }
    egui::IconData {
        rgba,
        width: n as u32,
        height: n as u32,
    }
}

fn main() -> eframe::Result {
    let mut config_path: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--config" => config_path = args.next().map(PathBuf::from),
            "--version" | "-v" => {
                println!("kafkaclient {VERSION}");
                return Ok(());
            }
            _ => {}
        }
    }
    let path = config_path.unwrap_or_else(config::default_path);
    let store = config::Store::load(&path).map_err(|e| format!("{e:#}"));
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title(format!("KafkaClient {VERSION}"))
            .with_inner_size([1280.0, 780.0])
            .with_min_inner_size([900.0, 560.0])
            .with_icon(icon()),
        // Keep everything next to the exe: no window state in %APPDATA%.
        persist_window: false,
        ..Default::default()
    };
    eframe::run_native(
        "KafkaClient",
        options,
        Box::new(move |cc| Ok(Box::new(ui::App::new(cc, store)))),
    )
}
