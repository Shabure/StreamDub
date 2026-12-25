#![cfg_attr(not(test), windows_subsystem = "windows")]

mod cli;
mod config;
mod events;
mod gui;
mod media;
mod pipeline;
mod proc_job;
mod setup;
mod upload_vot;
mod vod_engine;
mod youtube;

#[cfg(windows)]
fn ensure_cli_console() {
    use windows_sys::Win32::Storage::FileSystem::GetFileType;
    use windows_sys::Win32::System::Console::{
        AttachConsole, GetStdHandle, STD_OUTPUT_HANDLE,
    };
    unsafe {
        let h = GetStdHandle(STD_OUTPUT_HANDLE);
        if h.is_null() || GetFileType(h) == 0 {
            let _ = AttachConsole(u32::MAX);
        }
    }
}

fn main() {
    let has_args = std::env::args_os().nth(1).is_some();
    if has_args {
        #[cfg(windows)]
        ensure_cli_console();
        if let Err(err) = cli::run_cli() {
            eprintln!("[ERROR] {err:#}");
            std::process::exit(1);
        }
    } else if let Err(err) = gui::run_gui() {
        eprintln!("[ERROR] GUI failed: {err}");
        std::process::exit(1);
    }
}
