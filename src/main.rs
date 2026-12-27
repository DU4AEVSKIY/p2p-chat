#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod audio;
mod channels;
mod crypto;
mod models;
mod network;
mod storage;

use eframe::egui;
use tokio::sync::mpsc;

use app::MessengerApp;
use audio::{start_audio_engine, AudioFlags};
use channels::create_channels;
use network::run_network;
use storage::Storage;

fn ensure_network_ready() {
    use std::path::PathBuf;
    use std::process::Command;

    let marker = std::env::var("APPDATA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir())
        .join("p2p_messenger")
        .join(".netfix_done");

    // Свежая проверка DNS через nslookup (обходит кэш Windows)
    let dns_ok = || -> bool {
        match Command::new("nslookup").arg("dns.iroh.link").output() {
            Ok(output) => {
                let stdout = String::from_utf8_lossy(&output.stdout);
                // iroh DNS отдаёт 49.13.207.244 (IPv4) или 2a01:4f8:...
                output.status.success()
                    && (stdout.contains("49.13.207.244") || stdout.contains("2a01:4f8"))
            }
            Err(_) => false,
        }
    };

    eprintln!("[NETFIX] enter: dns_ok={} marker_exists={}", dns_ok(), marker.exists());

    if dns_ok() || marker.exists() {
        eprintln!("[NETFIX] early return");
        return;
    }

    let ps_ask = "Add-Type -AssemblyName PresentationFramework; \
        $r = [System.Windows.MessageBox]::Show(\
            'Для работы приложения нужно однократно настроить сеть (zapret/DNS). Продолжить?',\
            'p2p-chat', 'OKCancel', 'Question'); \
        if ($r -eq 'OK') { exit 0 } else { exit 1 }";

    let ok = Command::new("powershell")
        .args(["-NoProfile", "-Command", ps_ask])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);

    eprintln!("[NETFIX] dialog result: {}", ok);
    if !ok {
        return;
    }

    let Some(helper) = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("p2p_chat_netfix.exe")))
    else {
        eprintln!("[NETFIX] helper path not resolved");
        return;
    };
    eprintln!("[NETFIX] helper path: {:?}, exists={}", helper, helper.exists());
    if !helper.exists() {
        eprintln!("[NETFIX] p2p_chat_netfix.exe not found");
        return;
    }

    let ps_run = format!(
        "Start-Process -FilePath '{}' -Verb RunAs -Wait",
        helper.display().to_string().replace('\'', "''")
    );
    let res = Command::new("powershell")
        .args(["-NoProfile", "-Command", &ps_run])
        .status();
    eprintln!("[NETFIX] helper launch status: {:?}", res);
    eprintln!("[NETFIX] after helper: dns_ok={}", dns_ok());

    if dns_ok() {
        if let Some(parent) = marker.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(&marker, b"ok");
        eprintln!("[NETFIX] marker written");
    }
}

fn main() -> eframe::Result<()> {
    ensure_network_ready();

    tracing_subscriber::fmt::init();

    let (secret_key, input_device, output_device, output_vol, noise_gate, mic_gain, echo_cancel) = {
        let mut st = Storage::open_default().expect("не удалось открыть storage");
        let sk = st
            .get_or_init_secret_key()
            .expect("не удалось инициализировать secret_key");
        let in_dev = st.input_device();
        let out_dev = st.output_device();
        let vol = st.output_volume();
        let gate = st.noise_gate();
        let gain = st.mic_gain();
        let echo = st.echo_cancel();
        (sk, in_dev, out_dev, vol, gate, gain, echo)
    };

    let (ui_tx, ui_rx, net_tx, net_rx) = create_channels();

    let (voice_tx, voice_rx) = mpsc::channel::<Vec<u8>>(64);
    let audio_flags = AudioFlags::new();
    audio_flags.set_output_volume(output_vol);
    audio_flags.set_noise_gate(noise_gate);
    audio_flags.set_mic_gain(mic_gain);
    audio_flags.set_echo_cancel(echo_cancel);

    let audio_handle =
        start_audio_engine(voice_tx, audio_flags, input_device, output_device);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("не удалось создать tokio runtime");

    let audio_for_net = audio_handle.clone();
    rt.spawn(async move {
        run_network(secret_key, ui_rx, net_tx, audio_for_net, voice_rx).await;
    });

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([920.0, 620.0])
            .with_min_inner_size([640.0, 420.0])
            .with_title("P2P Messenger"),
        ..Default::default()
    };

    eframe::run_native(
        "P2P Messenger",
        options,
        Box::new(move |_cc| {
            let app = MessengerApp::new(ui_tx, net_rx, audio_handle, secret_key)
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
            Ok(Box::new(app))
        }),
    )
}
