//! Аудио-движок: захват микрофона через `cpal` и воспроизведение
//! входящих голосовых кадров через `rodio`.
//!
//! Архитектура:
//! - `AudioHandle` владеет `OutputStream` и `Sink` (rodio). Пока жив
//!   `AudioHandle`, жив и поток вывода — `Sink` не «замолчит» из-за
//!   дропа `OutputStream`.
//! - `play_pcm16` добавляет в `Sink` новый `SamplesBuffer` (моно, 16 кГц,
//!   i16). `rodio` сам микширует все источники и сам ресемплирует под
//!   частоту звуковой карты Windows.
//! - Захват микрофона работает в отдельном потоке `cpal`. Внутри
//!   колбэка сэмплы приводятся к `f32`, ресемплируются в 16 кГц
//!   (линейный ресемплер), преобразуются в `i16` и нарезаются на
//!   фреймы по 20 мс (320 сэмплов = 640 байт).
//! - Флаги `in_voice`, `mic_muted`, `deafened` — `Arc<AtomicBool>`,
//!   читаются в колбэке без блокировок.
//!
//! Воспроизведение при `deafened == true` пропускается (в `play_pcm16`
//! проверяется флаг). Захват при `in_voice == false` или
//! `mic_muted == true` пропускается.
//!
//! Никаких `unwrap()`/`expect()` — только `tracing::warn!` при ошибках.
//! Если микрофон/динамики недоступны, движок просто не запускается,
//! а приложение продолжает работать (текстовый чат).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, StreamConfig};
use rodio::buffer::SamplesBuffer;
use rodio::{OutputStream, Sink};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// Частота дискретизации голоса (Гц).
pub const VOICE_SAMPLE_RATE: u32 = 16_000;
/// Длительность одного голосового кадра (мс).
pub const VOICE_FRAME_MS: u32 = 20;
/// Количество сэмплов в одном голосовом кадре (моно, 16 кГц, 20 мс).
pub const VOICE_FRAME_SAMPLES: usize = (VOICE_SAMPLE_RATE * VOICE_FRAME_MS / 1000) as usize;
/// Количество байт в одном голосовом кадре (i16 = 2 байта).
pub const VOICE_FRAME_BYTES: usize = VOICE_FRAME_SAMPLES * 2;

/// Потокобезопасное управление аудио-движком.
///
/// Клонируется в `app.rs`, `network.rs` и т.д. — все копии указывают
/// на одни и те же атомарные флаги.
#[derive(Debug, Clone)]
pub struct AudioFlags {
    /// Идёт ли сейчас голосовой звонок. Если `false`, микрофон не пишется.
    pub in_voice: Arc<AtomicBool>,
    /// Микрофон замьючен пользователем.
    pub mic_muted: Arc<AtomicBool>,
    /// Наушники/динамики «оглушены» — входящие кадры не воспроизводятся.
    pub deafened: Arc<AtomicBool>,
}

impl AudioFlags {
    pub fn new() -> Self {
        Self {
            in_voice: Arc::new(AtomicBool::new(false)),
            mic_muted: Arc::new(AtomicBool::new(false)),
            deafened: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn set_in_voice(&self, v: bool) {
        self.in_voice.store(v, Ordering::Relaxed);
    }

    pub fn set_mic_muted(&self, v: bool) {
        self.mic_muted.store(v, Ordering::Relaxed);
    }

    pub fn set_deafened(&self, v: bool) {
        self.deafened.store(v, Ordering::Relaxed);
    }

    pub fn is_in_voice(&self) -> bool {
        self.in_voice.load(Ordering::Relaxed)
    }

    pub fn is_mic_muted(&self) -> bool {
        self.mic_muted.load(Ordering::Relaxed)
    }

    pub fn is_deafened(&self) -> bool {
        self.deafened.load(Ordering::Relaxed)
    }
}

impl Default for AudioFlags {
    fn default() -> Self {
        Self::new()
    }
}

/// Потокобезопасный хэндл аудио-движка (`Send + Sync + Debug + Clone`).
///
/// `OutputStream` и `Sink` живут в отдельном фоновом потоке `audio-playback`,
/// а `play_pcm16` отправляет кадры туда через неблокирующий `SyncSender`.
#[derive(Debug, Clone)]
pub struct AudioHandle {
    play_tx: std::sync::mpsc::SyncSender<Vec<u8>>,
    flags: AudioFlags,
}

impl AudioHandle {
    /// Воспроизводит один голосовой кадр (моно, 16 кГц, i16 little-endian).
    pub fn play_pcm16(&self, pcm16: &[u8]) {
        if self.flags.is_deafened() || pcm16.len() < 2 {
            return;
        }
        let _ = self.play_tx.try_send(pcm16.to_vec());
    }

    pub fn flags(&self) -> &AudioFlags {
        &self.flags
    }
}

/// Запускает аудио-движок: фоновый поток воспроизведения (rodio) и захват микрофона (cpal).
pub fn start_audio_engine(
    tx: mpsc::Sender<Vec<u8>>,
    flags: AudioFlags,
) -> Option<AudioHandle> {
    let (play_tx, play_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(64);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<bool>(1);

    // --- 1. Поток воспроизведения (rodio::OutputStream живёт здесь) --------
    std::thread::Builder::new()
        .name("audio-playback".into())
        .spawn(move || {
            let (_stream, handle) = match OutputStream::try_default() {
                Ok(pair) => pair,
                Err(e) => {
                    warn!("audio: не удалось открыть аудио-вывод: {e}");
                    let _ = ready_tx.send(false);
                    return;
                }
            };

            let sink = match Sink::try_new(&handle) {
                Ok(s) => s,
                Err(e) => {
                    warn!("audio: не удалось создать Sink: {e}");
                    let _ = ready_tx.send(false);
                    return;
                }
            };

            info!("audio: аудио-вывод инициализирован");
            let _ = ready_tx.send(true);

            while let Ok(pcm16) = play_rx.recv() {
                let samples: Vec<i16> = pcm16
                    .chunks_exact(2)
                    .map(|c| i16::from_le_bytes([c[0], c[1]]))
                    .collect();
                if !samples.is_empty() {
                    let buffer = SamplesBuffer::new(1, VOICE_SAMPLE_RATE, samples);
                    sink.append(buffer);
                }
            }
        })
        .ok()?;

    if !ready_rx.recv().unwrap_or(false) {
        return None;
    }

    let audio_handle = AudioHandle {
        play_tx,
        flags: flags.clone(),
    };

    // --- 2. Захват микрофона (cpal) в отдельном потоке ----------------------
    let capture_flags = flags;
    let capture_tx = tx;
    std::thread::Builder::new()
        .name("audio-capture".into())
        .spawn(move || {
            if let Err(e) = run_capture(capture_tx, capture_flags) {
                warn!("audio: поток захвата завершился с ошибкой: {e}");
            }
        })
        .ok();

    Some(audio_handle)
}
fn run_capture(
    tx: mpsc::Sender<Vec<u8>>,
    flags: AudioFlags,
) -> Result<(), String> {
    let host = cpal::default_host();

    let device = host
        .default_input_device()
        .ok_or_else(|| "нет устройства ввода по умолчанию".to_string())?;

    let supported = device
        .default_input_config()
        .map_err(|e| format!("default_input_config: {e}"))?;

    let sample_format = supported.sample_format();
    let config: StreamConfig = supported.into();

    let input_rate = config.sample_rate.0;
    let input_channels = config.channels as u32;

    info!(
        "audio: захват микрофона: {} Гц, {} канал(ов), формат {:?}",
        input_rate, input_channels, sample_format
    );

    let mut resampler = LinearResampler::new(input_rate, VOICE_SAMPLE_RATE);
    let mut frame_buf: Vec<i16> = Vec::with_capacity(VOICE_FRAME_SAMPLES * 2);

    let err_fn = |err| {
        warn!("audio: ошибка входного потока: {err}");
    };

        let tx_cap = tx.clone();
    let mut process = move |mono_f32: Vec<f32>| {
        // Ресемплинг в 16 кГц.
        let resampled = resampler.process(&mono_f32);

        for s in resampled {
            // f32 [-1.0, 1.0] → i16.
            let clamped = s.clamp(-1.0, 1.0);
            let i16_sample = (clamped * i16::MAX as f32) as i16;
            frame_buf.push(i16_sample);

            if frame_buf.len() >= VOICE_FRAME_SAMPLES {
                // Нарезаем ровно 320 сэмплов.
                let frame: Vec<i16> = frame_buf.drain(..VOICE_FRAME_SAMPLES).collect();

                // Проверяем флаги только в момент отправки.
                if flags.is_in_voice() && !flags.is_mic_muted() {
                    let mut bytes = Vec::with_capacity(VOICE_FRAME_BYTES);
                    for s in &frame {
                        bytes.extend_from_slice(&s.to_le_bytes());
                    }
                    if tx_cap.try_send(bytes).is_err() {
                        debug!("audio: канал переполнен, кадр пропущен");
                    }
                }
            }
        }
    };

    let stream = match sample_format {
        SampleFormat::F32 => device.build_input_stream(
            &config,
            move |data: &[f32], _| {
                let mono = downmix_f32(data, input_channels as usize);
                process(mono);
            },
            err_fn,
            None,
        ),

        SampleFormat::I16 => device.build_input_stream(
            &config,
            move |data: &[i16], _| {
                let mono: Vec<f32> = downmix_i16(data, input_channels as usize);
                process(mono);
            },
            err_fn,
            None,
        ),

        SampleFormat::U16 => device.build_input_stream(
            &config,
            move |data: &[u16], _| {
                let mono: Vec<f32> = downmix_u16(data, input_channels as usize);
                process(mono);
            },
            err_fn,
            None,
        ),

        other => {
            return Err(format!(
                "неподдерживаемый формат сэмплов: {:?}",
                other
            ));
        }
    };

    let stream = stream.map_err(|e| format!("build_input_stream: {e}"))?;

    stream
        .play()
        .map_err(|e| format!("stream.play(): {e}"))?;

    info!("audio: захват микрофона запущен");

    // Поток должен жить вечно, пока работает приложение.
    // Возвращаем управление только при ошибке — но `stream` уже
    // остановится при дропе, так что держим его вечно через `loop`.
    // В реальности приложение завершится раньше, чем этот поток.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
        // Проверяем, не закрыт ли канал — тогда выходим.
        if tx.is_closed() {
            break;
        }
    }

    Ok(())
}

// --- Даунмикс в моно -------------------------------------------------------

/// F32: усредняет по каналам.
fn downmix_f32(data: &[f32], channels: usize) -> Vec<f32> {
    if channels <= 1 {
        return data.to_vec();
    }
    data.chunks(channels)
        .map(|chunk| chunk.iter().sum::<f32>() / channels as f32)
        .collect()
}

/// I16: усредняет по каналам и переводит в f32 [-1.0, 1.0].
fn downmix_i16(data: &[i16], channels: usize) -> Vec<f32> {
    if channels <= 1 {
        return data
            .iter()
            .map(|&s| s as f32 / i16::MAX as f32)
            .collect();
    }
    data.chunks(channels)
        .map(|chunk| {
            let sum: i32 = chunk.iter().map(|&s| s as i32).sum();
            (sum as f32 / channels as f32) / i16::MAX as f32
        })
        .collect()
}

/// U16: усредняет по каналам и переводит в f32 [-1.0, 1.0].
fn downmix_u16(data: &[u16], channels: usize) -> Vec<f32> {
    let half = u16::MAX as f32 / 2.0;
    if channels <= 1 {
        return data
            .iter()
            .map(|&s| (s as f32 - half) / half)
            .collect();
    }
    data.chunks(channels)
        .map(|chunk| {
            let sum: f32 = chunk.iter().map(|&s| s as f32).sum();
            let avg = sum / channels as f32;
            (avg - half) / half
        })
        .collect()
}

// --- Линейный ресемплер ----------------------------------------------------

/// Простейший линейный ресемплер с сохранением состояния между
/// колбэками.
///
/// На вход приходят сэмплы с частотой `in_rate`, на выходе — с частотой
/// `out_rate`. Держит дробную позицию и последний сэмпл предыдущего
/// блока, чтобы стыки были гладкими.
struct LinearResampler {
    step: f64,
    pos: f64,
    last_sample: f32,
    has_last: bool,
}

impl LinearResampler {
    fn new(in_rate: u32, out_rate: u32) -> Self {
        let step = if in_rate == 0 {
            1.0
        } else {
            in_rate as f64 / out_rate as f64
        };
        Self {
            step,
            pos: 0.0,
            last_sample: 0.0,
            has_last: false,
        }
    }

    /// Ресемплирует блок `input` (моно f32) в частоту `out_rate`.
    ///
    /// Возвращает вектор ресемплированных сэмплов. Длина может
    /// колебаться в пределах ±1 сэмпла от идеала — это нормально,
    /// нарезка на фреймы по 320 сэмплов компенсирует.
    fn process(&mut self, input: &[f32]) -> Vec<f32> {
        if input.is_empty() {
            return Vec::new();
        }

        // Виртуальный буфер: [last_sample (если есть)] + input.
        let mut out = Vec::with_capacity((input.len() as f64 / self.step) as usize + 2);

        // Индекс текущего сэмпла в input. Если pos попадает между
        // сэмплами — интерполируем.
        let mut i = 0usize;
        let len = input.len();

        // Если у нас есть last_sample, считаем его позицию -1.0,
        // а input[0] — позицию 0.0. Тогда `pos` — это позиция
        // «следующего выхода» относительно input.
        loop {
            // Определяем, между какими сэмплами находится pos.
            // pos ∈ [0, len-1] — между input[i] и input[i+1].
            if self.pos >= len as f64 - 1.0 {
                break;
            }

            let idx = self.pos.floor() as usize;
            let frac = self.pos - idx as f64;

            let a = if idx == 0 && self.has_last {
                self.last_sample
            } else {
                input[idx.min(len - 1)]
            };
            let b = input[(idx + 1).min(len - 1)];

            let sample = a + (b - a) * frac as f32;
            out.push(sample);

            self.pos += self.step;
            i += 1;

            // Защита от бесконечного цикла при экстремальных step.
            if i > len * 10 + 1024 {
                break;
            }
        }

        // Сохраняем состояние для следующего блока.
        // Сдвигаем pos относительно конца текущего input.
        self.pos -= len as f64;
        if self.pos < 0.0 {
            self.pos = 0.0;
        }
        self.last_sample = *input.last().unwrap_or(&0.0);
        self.has_last = true;

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn downmix_f32_stereo_to_mono() {
        let stereo = [0.0f32, 1.0, 0.5, 0.5, -1.0, -1.0];
        let mono = downmix_f32(&stereo, 2);
        assert_eq!(mono.len(), 3);
        assert!((mono[0] - 0.5).abs() < 1e-6);
        assert!((mono[1] - 0.5).abs() < 1e-6);
        assert!((mono[2] + 1.0).abs() < 1e-6);
    }

    #[test]
    fn downmix_i16_stereo_to_mono() {
        let stereo = [0i16, i16::MAX, i16::MAX, i16::MAX];
        let mono = downmix_i16(&stereo, 2);
        assert_eq!(mono.len(), 2);
        // Первый канал: (0 + MAX) / 2 / MAX ≈ 0.5
        assert!((mono[0] - 0.5).abs() < 0.01);
        // Второй канал: (MAX + MAX) / 2 / MAX = 1.0
        assert!((mono[1] - 1.0).abs() < 0.01);
    }

    #[test]
    fn resampler_preserves_rate() {
        let mut r = LinearResampler::new(16_000, 16_000);
        let input: Vec<f32> = (0..100).map(|i| i as f32).collect();
        let out = r.process(&input);
        // При одинаковой частоте длина должна быть ~100.
        assert!(out.len() >= 98 && out.len() <= 102);
        // Значения должны быть близки к входным.
        assert!((out[0] - 0.0).abs() < 0.01);
        assert!((out[50] - 50.0).abs() < 1.0);
    }

    #[test]
    fn resampler_downsamples_48k_to_16k() {
        let mut r = LinearResampler::new(48_000, 16_000);
        // 4800 сэмплов при 48 кГц = 100 мс → 1600 при 16 кГц.
        let input: Vec<f32> = (0..4800).map(|i| (i as f32 * 0.01).sin()).collect();
        let out = r.process(&input);
        assert!(
            out.len() >= 1580 && out.len() <= 1620,
            "ожидали ~1600, получили {}",
            out.len()
        );
    }

    #[test]
    fn resampler_handles_multiple_blocks() {
        let mut r = LinearResampler::new(48_000, 16_000);
        let mut total = 0usize;
        for _ in 0..10 {
            let block: Vec<f32> = vec![0.0; 480];
            total += r.process(&block).len();
        }
        // 10 * 480 = 4800 → ~1600 на выходе.
        assert!(
            total >= 1580 && total <= 1620,
            "ожидали ~1600, получили {}",
            total
        );
    }

    #[test]
    fn audio_flags_default_false() {
        let f = AudioFlags::new();
        assert!(!f.is_in_voice());
        assert!(!f.is_mic_muted());
        assert!(!f.is_deafened());
    }

    #[test]
    fn audio_flags_set_and_get() {
        let f = AudioFlags::new();
        f.set_in_voice(true);
        f.set_mic_muted(true);
        f.set_deafened(true);
        assert!(f.is_in_voice());
        assert!(f.is_mic_muted());
        assert!(f.is_deafened());
    }

    #[test]
    fn frame_constants_are_consistent() {
        assert_eq!(VOICE_FRAME_SAMPLES, 320);
        assert_eq!(VOICE_FRAME_BYTES, 640);
    }
}