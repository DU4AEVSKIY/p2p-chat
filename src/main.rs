//! Точка входа приложения.
//!
//! Поднимает tokio-runtime в фоновом потоке, запускает `run_network`
//! с постоянным `SecretKey` из `Storage`, а на главном потоке — `eframe::run_native`.
//! Дополнительно инициализирует аудио-движок (rodio + cpal) и передаёт
//! его handle и канал голосовых кадров в сеть и UI.

mod app;
mod audio;
mod channels;
mod models;
mod network;
mod storage;

use std::time::Duration;

use anyhow::Result;
use eframe::egui;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

use crate::app::MessengerApp;
use crate::audio::{start_audio_engine, AudioFlags};
use crate::channels::create_channels;
use crate::network::run_network;
use crate::storage::Storage;

fn main() -> Result<()> {
    // --- 1. Постоянный SecretKey из Storage ---------------------------------
    let secret_key: [u8; 32] = {
        let mut storage = Storage::open_default()?;
        storage.get_or_init_secret_key()?
    };

    // --- 2. Каналы UI ↔ сеть -------------------------------------------------
    let (ui_tx, ui_rx, net_tx, net_rx) = create_channels();

    // --- 3. Аудио-движок -----------------------------------------------------
    // Канал, по которому cpal-колбэк шлёт готовые голосовые кадры (640 байт).
    // Буфер 64 — достаточно для 1.28 сек запаса (20 мс × 64), не копит лишнего.
    let (voice_tx, voice_rx) = mpsc::channel::<Vec<u8>>(64);
    let audio_flags = AudioFlags::new();
    let audio_handle = start_audio_engine(voice_tx, audio_flags.clone());

    // --- 4. Tokio runtime в фоне ---------------------------------------------
    let rt = Runtime::new()?;
    let network_handle = rt.spawn(run_network(
        secret_key,
        ui_rx,
        net_tx,
        audio_handle.clone(),
        voice_rx,
    ));

    // --- 5. Графическое окно -------------------------------------------------
    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1100.0, 720.0])
            .with_min_inner_size([800.0, 500.0])
            .with_title("P2P Messenger"),
        ..Default::default()
    };

    let app_creator = Box::new(
        move |_cc: &eframe::CreationContext<'_>| -> Result<
            Box<dyn eframe::App>,
            Box<dyn std::error::Error + Send + Sync>,
        > {
            Ok(Box::new(MessengerApp::new(ui_tx, net_rx, audio_handle)?)
                as Box<dyn eframe::App>)
        },
    );

    eframe::run_native("P2P Messenger", native_options, app_creator)?;

    // --- 6. Аккуратная остановка ---------------------------------------------
    let _ = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), network_handle)
            .await
            .ok();
    });
    rt.shutdown_timeout(Duration::from_secs(1));

    Ok(())
}