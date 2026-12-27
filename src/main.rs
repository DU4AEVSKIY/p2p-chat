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

fn main() -> eframe::Result<()> {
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
