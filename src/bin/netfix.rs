use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

fn log_file() -> PathBuf {
    let base = std::env::var("ProgramData").map(PathBuf::from)
        .or_else(|_| std::env::var("APPDATA").map(PathBuf::from))
        .unwrap_or_else(|_| std::env::temp_dir());
    base.join("p2p_messenger").join("netfix.log")
}

fn log(s: &str) {
    let p = log_file();
    if let Some(d) = p.parent() { let _ = fs::create_dir_all(d); }
    if let Ok(mut f) = OpenOptions::new().append(true).create(true).open(&p) {
        let _ = writeln!(f, "{}", s);
        let _ = f.flush();
    }
    eprintln!("[NETFIX-LOG] {}", s);
}

fn main() {
    std::panic::set_hook(Box::new(|info| {
        log(&format!("PANIC: {}", info));
    }));

    log("netfix: start");
    log(&format!("netfix: exe={:?}", std::env::current_exe().ok()));

    let zapret_dirs = find_zapret_dirs();
    log(&format!("netfix: zapret_dirs={:?}", zapret_dirs));

    if zapret_dirs.is_empty() {
        log("netfix: zapret not found");
    } else {
        for zapret_dir in &zapret_dirs {
            add_iroh_exclusions(zapret_dir);
        }
    }

    if !dns_works() {
        log("netfix: DNS broken -> setting public DNS");
        fix_system_dns();
    }

    log(&format!("netfix: done, dns_works={}", dns_works()));
}

fn find_zapret_dirs() -> Vec<PathBuf> {
    let mut found = Vec::new();

    for candidate in [
        "C:\\Zapret",
        "C:\\zapret",
        "C:\\Program Files\\Zapret",
        "C:\\Program Files (x86)\\Zapret",
    ] {
        let p = PathBuf::from(candidate);
        if p.exists() && p.is_dir() && !found.contains(&p) {
            found.push(p);
        }
    }

    for root in [
        std::env::var("ProgramFiles").ok(),
        std::env::var("ProgramData").ok(),
    ].into_iter().flatten() {
        let root = PathBuf::from(root);
        if let Some(z) = find_dir_with_file(&root, "winws2.exe", 4) {
            if !found.contains(&z) {
                found.push(z);
            }
        }
    }

    found
}

fn find_dir_with_file(dir: &Path, name: &str, depth: usize) -> Option<PathBuf> {
    if depth == 0 { return None; }
    let rd = fs::read_dir(dir).ok()?;
    for e in rd.flatten() {
        let p = e.path();
        if p.is_file() && p.file_name().and_then(|n| n.to_str()) == Some(name) {
            return p.parent().map(|d| d.to_path_buf());
        }
        if p.is_dir() {
            if let Some(r) = find_dir_with_file(&p, name, depth - 1) {
                return Some(r);
            }
        }
    }
    None
}

fn add_iroh_exclusions(zapret_root: &Path) {
    log(&format!("netfix: processing {:?}", zapret_root));
    let lists_dirs = find_lists_dirs(zapret_root);
    log(&format!("netfix: lists_dirs={:?}", lists_dirs));

    for lists_dir in lists_dirs {
        // 1. list-exclude.txt — домены-исключения (основной файл в этой сборке)
        let exclude_file = lists_dir.join("list-exclude.txt");
        if exclude_file.exists() {
            for d in ["dns.iroh.link", "relay.iroh.network", "*.iroh.link"] {
                if !has_line(&exclude_file, d) {
                    append(&exclude_file, d);
                    log(&format!("netfix: added {} to {:?}", d, exclude_file));
                }
            }
        } else {
            log(&format!("netfix: no list-exclude.txt in {:?}", lists_dir));
        }

        // 2. list-app-exclude-user.txt — попытка исключить процесс
        //    (в этой сборке файла нет — создастся, но zapret может его игнорировать)
        let app_exclude = lists_dir.join("list-app-exclude-user.txt");
        let app_exe = main_exe_name();
        if !has_line(&app_exclude, &app_exe) {
            append(&app_exclude, &app_exe);
            log(&format!("netfix: added {} to {:?}", app_exe, app_exclude));
        }
    }
}

fn find_lists_dirs(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();

    fn walk(dir: &Path, depth: usize, max: usize, found: &mut Vec<PathBuf>) {
        if depth > max { return; }
        let rd = match fs::read_dir(dir) { Ok(r) => r, Err(_) => return };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                if p.file_name().and_then(|n| n.to_str()) == Some("lists") {
                    found.push(p);
                } else {
                    walk(&p, depth + 1, max, found);
                }
            }
        }
    }

    walk(root, 0, 2, &mut found);
    found
}

fn main_exe_name() -> String {
    std::env::var("P2P_MAIN_EXE").unwrap_or_else(|_| "p2p_messenger.exe".into())
}

fn has_line(file: &Path, needle: &str) -> bool {
    fs::read_to_string(file)
        .map(|s| s.lines().any(|l| l.trim().eq_ignore_ascii_case(needle.trim())))
        .unwrap_or(false)
}

fn append(file: &Path, line: &str) {
    if let Ok(mut f) = OpenOptions::new().append(true).create(true).open(file) {
        let _ = writeln!(f, "\n{}", line);
        let _ = f.flush();
    }
}

fn fix_system_dns() {
    let ps = r#"
        Get-NetAdapter | Where-Object Status -eq 'Up' | ForEach-Object {
            Set-DnsClientServerAddress -InterfaceIndex $_.ifIndex `
                -ServerAddresses ('8.8.8.8','1.1.1.1')
        }
        ipconfig /flushdns | Out-Null
    "#;
    let _ = Command::new("powershell").args(["-NoProfile", "-Command", ps]).status();
}

fn dns_works() -> bool {
    Command::new("nslookup")
        .arg("dns.iroh.link")
        .output()
        .map(|o| {
            let s = String::from_utf8_lossy(&o.stdout);
            o.status.success() && (s.contains("49.13.207.244") || s.contains("2a01:4f8"))
        })
        .unwrap_or(false)
}