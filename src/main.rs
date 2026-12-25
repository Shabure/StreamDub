mod cli;
mod config;
mod events;
mod gui;
mod media;
mod pipeline;
mod proc_job;
mod setup;
mod upload_vot;
mod youtube;

#[cfg(windows)]
fn detach_console_if_standalone() {
    use windows_sys::Win32::System::Console::{FreeConsole, GetConsoleProcessList};
    let mut pids = [0u32; 4];
    let count = unsafe { GetConsoleProcessList(pids.as_mut_ptr(), pids.len() as u32) };
    if count == 1 {
        unsafe {
            let _ = FreeConsole();
        }
    }
}

fn main() {
    let has_args = std::env::args_os().nth(1).is_some();
    if has_args {
        if let Err(err) = cli::run_cli() {
            eprintln!("[ERROR] {err:#}");
            std::process::exit(1);
        }
    } else {
        #[cfg(windows)]
        detach_console_if_standalone();
        if let Err(err) = gui::run_gui() {
            eprintln!("[ERROR] GUI failed: {err}");
            std::process::exit(1);
        }
    }
}
