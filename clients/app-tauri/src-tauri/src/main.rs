// 桌面端可执行入口：默认拉起 Tauri v2 原生窗口；支持 `--smoke-check [--endpoint URL]` 无头冒烟验证。
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--smoke-check") {
        let endpoint = args
            .windows(2)
            .find(|w| w[0] == "--endpoint")
            .map(|w| w[1].clone());
        match nerv_desktop_lib::run_smoke_check(endpoint) {
            Ok(report) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("serialize smoke report")
                );
                std::process::exit(0);
            }
            Err(err) => {
                eprintln!("smoke-check failed: {err}");
                std::process::exit(1);
            }
        }
    }

    nerv_desktop_lib::run();
}
