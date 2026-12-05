//! tbridge-app: double-click desktop application.
//! A native window (WebView2 / WKWebView / WebKitGTK) showing the local tbridge GUI.
#![cfg_attr(all(target_os = "windows", not(debug_assertions)), windows_subsystem = "windows")]

use tao::{
    dpi::LogicalSize,
    event::{Event, WindowEvent},
    event_loop::{ControlFlow, EventLoop},
    window::WindowBuilder,
};
use wry::WebViewBuilder;

#[cfg(target_os = "macos")]
fn install_menu() {
    use muda::{Menu, PredefinedMenuItem, Submenu};
    let menu = Menu::new();
    let app = Submenu::new("tbridge", true);
    let _ = app.append_items(&[
        &PredefinedMenuItem::about(None, None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::hide(None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::quit(None),
    ]);
    let edit = Submenu::new("Edit", true);
    let _ = edit.append_items(&[
        &PredefinedMenuItem::undo(None),
        &PredefinedMenuItem::redo(None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::cut(None),
        &PredefinedMenuItem::copy(None),
        &PredefinedMenuItem::paste(None),
        &PredefinedMenuItem::select_all(None),
    ]);
    let _ = menu.append_items(&[&app, &edit]);
    menu.init_for_nsapp();
    // keep the menu alive for the whole process
    std::mem::forget(menu);
}

fn main() -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    // key is loaded from ~/.tbridge/key if remembered; otherwise it is set in the GUI
    let (url, _server) = rt.block_on(tbridge::gui::start(None, true, 0))?;
    let origin = url.split('?').next().unwrap_or(&url).trim_end_matches('/').to_string();
    let origin_nav = origin.clone();

    let event_loop = EventLoop::new();
    #[cfg(target_os = "macos")]
    install_menu();

    let window = WindowBuilder::new()
        .with_title("tbridge")
        .with_inner_size(LogicalSize::new(1180.0, 780.0))
        .with_min_inner_size(LogicalSize::new(820.0, 560.0))
        .build(&event_loop)?;

    let builder = WebViewBuilder::new()
        .with_url(url)
        .with_navigation_handler(move |u| u.starts_with(&origin_nav))
        .with_new_window_req_handler(|u, _| {
            if u.starts_with("http://") || u.starts_with("https://") {
                tbridge::gui::open_browser(&u);
            }
            wry::NewWindowResponse::Deny
        });

    #[cfg(any(target_os = "windows", target_os = "macos"))]
    let _webview = builder.build(&window)?;
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    let _webview = {
        use tao::platform::unix::WindowExtUnix;
        use wry::WebViewBuilderExtUnix;
        let vbox = window.default_vbox().ok_or_else(|| anyhow::anyhow!("no gtk window"))?;
        builder.build_gtk(vbox)?
    };
    let _ = &origin;

    event_loop.run(move |event, _, flow| {
        *flow = ControlFlow::Wait;
        let _keep = (&rt, &_webview, &_server);
        if let Event::WindowEvent { event: WindowEvent::CloseRequested, .. } = event {
            *flow = ControlFlow::Exit;
        }
    });
}
