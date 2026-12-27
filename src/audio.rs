//! Аудио-движок: захват микрофона через `cpal`, нейросетевой шумодав
//! `nnnoiseless` (RNNoise, 48 кГц / 480 сэмплов), AGC и воспроизведение
//! входящих кадров через `rodio`.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{SampleFormat, StreamConfig};
use nnnoiseless::DenoiseState;
use rodio::buffer::SamplesBuffer;
use rodio::{OutputStream, Sink};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

pub const VOICE_SAMPLE_RATE: u32 = 16_000;
pub const VOICE_FRAME_MS: u32 = 60;
pub const VOICE_FRAME_SAMPLES: usize = (VOICE_SAMPLE_RATE * VOICE_FRAME_MS / 1000) as usize;
pub const VOICE_FRAME_BYTES: usize = VOICE_FRAME_SAMPLES * 2;

const RNNOISE_SAMPLE_RATE: u32 = 48_000;
const RNNOISE_FRAME_SIZE: usize = DenoiseState::FRAME_SIZE;
const AGC_TARGET_RMS: f32 = 0.18;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct AudioFlags {
    pub in_voice: Arc<AtomicBool>,
    pub mic_muted: Arc<AtomicBool>,
    pub deafened: Arc<AtomicBool>,
    pub self_monitor: Arc<AtomicBool>,
    pub mic_level_bits: Arc<AtomicU32>,
    pub noise_gate_bits: Arc<AtomicU32>,
    pub output_volume_bits: Arc<AtomicU32>,
    pub mic_gain_bits: Arc<AtomicU32>,
    pub echo_cancel: Arc<AtomicBool>,
    pub last_remote_ms: Arc<AtomicU64>,
}

impl AudioFlags {
    pub fn new() -> Self {
        Self {
            in_voice: Arc::new(AtomicBool::new(false)),
            mic_muted: Arc::new(AtomicBool::new(false)),
            deafened: Arc::new(AtomicBool::new(false)),
            self_monitor: Arc::new(AtomicBool::new(false)),
            mic_level_bits: Arc::new(AtomicU32::new(0f32.to_bits())),
            noise_gate_bits: Arc::new(AtomicU32::new(0.01f32.to_bits())),
            output_volume_bits: Arc::new(AtomicU32::new(1.0f32.to_bits())),
            mic_gain_bits: Arc::new(AtomicU32::new(2.5f32.to_bits())),
            echo_cancel: Arc::new(AtomicBool::new(true)),
            last_remote_ms: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn set_in_voice(&self, v: bool) { self.in_voice.store(v, Ordering::Relaxed); }
    pub fn set_mic_muted(&self, v: bool) { self.mic_muted.store(v, Ordering::Relaxed); }
    pub fn set_deafened(&self, v: bool) { self.deafened.store(v, Ordering::Relaxed); }
    pub fn set_self_monitor(&self, v: bool) { self.self_monitor.store(v, Ordering::Relaxed); }
    pub fn set_echo_cancel(&self, v: bool) { self.echo_cancel.store(v, Ordering::Relaxed); }

    pub fn is_in_voice(&self) -> bool { self.in_voice.load(Ordering::Relaxed) }
    pub fn is_mic_muted(&self) -> bool { self.mic_muted.load(Ordering::Relaxed) }
    pub fn is_deafened(&self) -> bool { self.deafened.load(Ordering::Relaxed) }
    pub fn is_self_monitor(&self) -> bool { self.self_monitor.load(Ordering::Relaxed) }
    pub fn is_echo_cancel(&self) -> bool { self.echo_cancel.load(Ordering::Relaxed) }

    pub fn set_mic_level(&self, level: f32) {
        self.mic_level_bits.store(level.to_bits(), Ordering::Relaxed);
    }
    pub fn mic_level(&self) -> f32 {
        f32::from_bits(self.mic_level_bits.load(Ordering::Relaxed))
    }

    pub fn set_noise_gate(&self, gate: f32) {
        self.noise_gate_bits.store(gate.clamp(0.0, 0.2).to_bits(), Ordering::Relaxed);
    }
    pub fn noise_gate(&self) -> f32 {
        f32::from_bits(self.noise_gate_bits.load(Ordering::Relaxed))
    }

    pub fn set_output_volume(&self, vol: f32) {
        self.output_volume_bits.store(vol.clamp(0.0, 2.0).to_bits(), Ordering::Relaxed);
    }
    pub fn output_volume(&self) -> f32 {
        f32::from_bits(self.output_volume_bits.load(Ordering::Relaxed))
    }

    pub fn set_mic_gain(&self, gain: f32) {
        self.mic_gain_bits.store(gain.clamp(0.5, 7.0).to_bits(), Ordering::Relaxed);
    }
    pub fn mic_gain(&self) -> f32 {
        f32::from_bits(self.mic_gain_bits.load(Ordering::Relaxed))
    }

    pub fn last_remote_ms(&self) -> u64 {
        self.last_remote_ms.load(Ordering::Relaxed)
    }
    pub fn set_last_remote_ms(&self, ms: u64) {
        self.last_remote_ms.store(ms, Ordering::Relaxed);
    }
}

impl Default for AudioFlags {
    fn default() -> Self { Self::new() }
}

#[derive(Debug, Clone)]
pub struct AudioHandle {
    pub play_tx: std::sync::mpsc::SyncSender<Vec<u8>>,
    flags: AudioFlags,
    capture_tx: Arc<mpsc::Sender<Vec<u8>>>,
    input_device: Arc<std::sync::Mutex<Option<String>>>,
    output_device: Arc<std::sync::Mutex<Option<String>>>,
}

impl AudioHandle {
    pub fn play_pcm16(&self, pcm16: &[u8]) {
        if self.flags.is_deafened() {
            return;
        }
        self.flags.set_last_remote_ms(now_ms());
        let _ = self.play_tx.try_send(pcm16.to_vec());
    }

    pub fn flags(&self) -> &AudioFlags { &self.flags }
    pub fn set_output_volume(&self, vol: f32) { self.flags.set_output_volume(vol); }
    pub fn set_noise_gate(&self, gate: f32) { self.flags.set_noise_gate(gate); }
    pub fn set_self_monitor(&self, enabled: bool) { self.flags.set_self_monitor(enabled); }
    pub fn set_mic_gain(&self, gain: f32) { self.flags.set_mic_gain(gain); }
    pub fn set_echo_cancel(&self, enabled: bool) { self.flags.set_echo_cancel(enabled); }
    pub fn mic_level(&self) -> f32 { self.flags.mic_level() }

    pub fn restart_capture(&self, device_name: Option<String>) {
        {
            let mut guard = self.input_device.lock().unwrap();
            *guard = device_name.clone();
        }
        let capture_tx: mpsc::Sender<Vec<u8>> = (*self.capture_tx).clone();
        let play_tx = self.play_tx.clone();
        let flags = self.flags.clone();
        std::thread::Builder::new()
            .name("audio-capture".into())
            .spawn(move || {
                if let Err(e) = run_capture(capture_tx, play_tx, flags, device_name) {
                    warn!("audio: restart_capture: {e}");
                }
            })
            .ok();
    }

    pub fn restart_output(&self, device_name: Option<String>) {
        {
            let mut guard = self.output_device.lock().unwrap();
            *guard = device_name.clone();
        }
        info!("audio: запрошен перезапуск вывода (device={:?})", device_name);
    }
}

pub fn list_input_devices() -> Vec<String> {
    let host = cpal::default_host();
    match host.input_devices() {
        Ok(devices) => devices.filter_map(|d| d.name().ok()).collect(),
        Err(e) => {
            warn!("audio: не удалось перечислить устройства ввода: {e}");
            Vec::new()
        }
    }
}

pub fn list_output_devices() -> Vec<String> {
    let host = cpal::default_host();
    match host.output_devices() {
        Ok(devices) => devices.filter_map(|d| d.name().ok()).collect(),
        Err(e) => {
            warn!("audio: не удалось перечислить устройства вывода: {e}");
            Vec::new()
        }
    }
}

fn is_stereo_mix(name: &str) -> bool {
    let lower = name.to_lowercase();
    (lower.contains("stereo") && lower.contains("mix"))
        || (lower.contains("стерео") && lower.contains("микшер"))
}

pub fn start_audio_engine(
    tx: mpsc::Sender<Vec<u8>>,
    flags: AudioFlags,
    input_device: Option<String>,
    output_device: Option<String>,
) -> Option<AudioHandle> {
    let (play_tx, play_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(64);

    let playback_flags = flags.clone();
    if std::thread::Builder::new()
        .name("audio-playback".into())
        .spawn(move || {
            run_playback(play_rx, playback_flags);
        })
        .is_err()
    {
        warn!("audio: не удалось запустить поток playback");
        return None;
    }

    let capture_tx = tx.clone();
    let capture_play_tx = play_tx.clone();
    let capture_flags = flags.clone();
    let capture_device = input_device.clone();

    if std::thread::Builder::new()
        .name("audio-capture".into())
        .spawn(move || {
            if let Err(e) =
                run_capture(capture_tx, capture_play_tx, capture_flags, capture_device)
            {
                warn!("audio: поток захвата завершился с ошибкой: {e}");
            }
        })
        .is_err()
    {
        warn!("audio: не удалось запустить поток capture");
        return None;
    }

    info!("audio: движок запущен (playback + capture)");

    Some(AudioHandle {
        play_tx,
        flags,
        capture_tx: Arc::new(tx),
        input_device: Arc::new(std::sync::Mutex::new(input_device)),
        output_device: Arc::new(std::sync::Mutex::new(output_device)),
    })
}

fn run_playback(
    rx: std::sync::mpsc::Receiver<Vec<u8>>,
    flags: AudioFlags,
) {
    let (stream, handle) = match OutputStream::try_default() {
        Ok(pair) => pair,
        Err(e) => {
            warn!("audio: playback: не удалось открыть аудио-вывод: {e}");
            return;
        }
    };

    let sink = match Sink::try_new(&handle) {
        Ok(s) => s,
        Err(e) => {
            warn!("audio: playback: не удалось создать Sink: {e}");
            return;
        }
    };

    let _stream = stream;
    info!("audio: playback поток запущен");

    loop {
        match rx.recv() {
            Ok(pcm16) => {
                if flags.is_deafened() {
                    continue;
                }

                let samples: Vec<i16> = pcm16
                    .chunks_exact(2)
                    .map(|c| i16::from_le_bytes([c[0], c[1]]))
                    .collect();

                if samples.is_empty() {
                    continue;
                }

                if sink.len() > 8 {
                    continue;
                }

                let buffer = SamplesBuffer::new(1, VOICE_SAMPLE_RATE, samples);
                sink.set_volume(flags.output_volume());
                sink.append(buffer);
}
Err(_) => break,
}
}
info!("audio: playback поток завершён");
}
fn run_capture(
    tx_net: mpsc::Sender<Vec<u8>>,
    tx_play: std::sync::mpsc::SyncSender<Vec<u8>>,
    flags: AudioFlags,
    device_name: Option<String>,
) -> Result<(), String> {
    let host = cpal::default_host();

    let device = if let Some(ref name) = device_name {
        host.input_devices()
            .map_err(|e| format!("input_devices: {e}"))?
            .find(|d| d.name().map(|n| n == *name).unwrap_or(false))
            .ok_or_else(|| format!("устройство ввода '{name}' не найдено"))?
    } else {
        match host.default_input_device() {
            Some(default_dev) => {
                let is_sm = default_dev
                    .name()
                    .map(|n| is_stereo_mix(&n))
                    .unwrap_or(false);
                if is_sm {
                    warn!("audio: устройство по умолчанию похоже на Stereo Mix — ищем обычный микрофон");
                    let alt = host.input_devices().ok().and_then(|mut devices| {
                        devices.find(|d| d.name().map(|n| !is_stereo_mix(&n)).unwrap_or(false))
                    });
                    match alt {
                        Some(d) => {
                            info!("audio: выбран альтернативный микрофон: {:?}", d.name());
                            d
                        }
                        None => default_dev,
                    }
                } else {
                    default_dev
                }
            }
            None => return Err("нет устройства ввода по умолчанию".to_string()),
        }
    };

    let supported = device
        .default_input_config()
        .map_err(|e| format!("default_input_config: {e}"))?;

    let sample_format = supported.sample_format();
    let config: StreamConfig = supported.into();
    let input_rate = config.sample_rate.0;
    let input_channels = config.channels as u32;

    info!(
        "audio: capture {} Гц, {} каналов, формат {:?}",
        input_rate, input_channels, sample_format
    );

    let mut resampler_to_48k = LinearResampler::new(input_rate, RNNOISE_SAMPLE_RATE);
    let mut denoise = DenoiseState::new();
    let mut rnnoise_buf: Vec<f32> = Vec::with_capacity(RNNOISE_FRAME_SIZE * 2);
    let mut first_rnnoise_frame = true;
    let mut agc_gain: f32 = 1.0;
    let mut vad_gain: f32 = 1.0;
    let mut hp = HighPassFilter::new();
    let mut frame_buf: Vec<i16> = Vec::with_capacity(VOICE_FRAME_SAMPLES * 2);
    let mut frame_peak: f32 = 0.0;

    let err_fn = |err| {
        warn!("audio: ошибка input stream: {err}");
    };

    let flags_clone = flags.clone();
    let tx_net_clone = tx_net.clone();
    let tx_play_clone = tx_play.clone();

    let mut process = move |mono_f32: Vec<f32>| {
       let to_48k = if input_rate == RNNOISE_SAMPLE_RATE {
    mono_f32
} else {
    resampler_to_48k.process(&mono_f32)
};

        let mut denoised_16k: Vec<f32> = Vec::new();

        for s in to_48k {
            rnnoise_buf.push(s * 32768.0);

            if rnnoise_buf.len() >= RNNOISE_FRAME_SIZE {
                let input_frame: Vec<f32> = rnnoise_buf.drain(..RNNOISE_FRAME_SIZE).collect();
                let mut output_frame = [0.0f32; RNNOISE_FRAME_SIZE];
                let vad = denoise.process_frame(&mut output_frame, &input_frame);

                if first_rnnoise_frame {
                    first_rnnoise_frame = false;
                    continue;
                }

                let mut normalized: Vec<f32> =
                    output_frame.iter().map(|&v| v / 32768.0).collect();

                if vad < 0.45 {
                    vad_gain *= 0.4;
                } else {
                    vad_gain = (vad_gain * 0.5 + 0.5).min(1.0);
                }

                let rms = rms_of(&normalized);
                if vad >= 0.45 && rms > 0.001 {
                    let desired = AGC_TARGET_RMS / rms;
                    agc_gain = (agc_gain * 0.85 + desired * 0.15).clamp(0.5, 6.0);
                }

                let total_gain = agc_gain * vad_gain;
                for s in &mut normalized {
                    *s *= total_gain;
                }

                let mut down = Vec::with_capacity(RNNOISE_FRAME_SIZE / 3);
                for chunk in normalized.chunks_exact(3) {
                    down.push((chunk[0] + chunk[1] + chunk[2]) / 3.0);
                }

                denoised_16k.extend(down);
            }
        }

        let gain = flags_clone.mic_gain();
        let echo_cancel_on = flags_clone.is_echo_cancel();

        for s in denoised_16k {
            let filtered = hp.process(s);
            let mut amplified = filtered * gain;

            if echo_cancel_on && !flags_clone.is_self_monitor() {
                let now = now_ms();
                let last = flags_clone.last_remote_ms();
                if now.saturating_sub(last) < 250 {
                    amplified *= 0.2;
                }
            }

            let limited = amplified.tanh().clamp(-1.0, 1.0);
            frame_peak = frame_peak.max(limited.abs());

            let i16_sample = (limited * i16::MAX as f32) as i16;
            frame_buf.push(i16_sample);

            if frame_buf.len() >= VOICE_FRAME_SAMPLES {
                flags_clone.set_mic_level(frame_peak);
                frame_peak = 0.0;

                let frame: Vec<i16> = frame_buf.drain(..VOICE_FRAME_SAMPLES).collect();
                let gate = flags_clone.noise_gate();
                let above_gate = frame_peak_after_gain(&frame) >= gate;

                if flags_clone.is_self_monitor() {
                    let mut bytes = Vec::with_capacity(VOICE_FRAME_BYTES);
                    for s in &frame {
                        bytes.extend_from_slice(&s.to_le_bytes());
                    }
                    let _ = tx_play_clone.try_send(bytes);
                }

                if flags_clone.is_in_voice() && !flags_clone.is_mic_muted() && above_gate {
                    let mut bytes = Vec::with_capacity(VOICE_FRAME_BYTES);
                    for s in &frame {
                        bytes.extend_from_slice(&s.to_le_bytes());
                    }
                    if tx_net_clone.try_send(bytes).is_err() {
                        debug!("audio: net-канал переполнен, кадр пропущен");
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
        other => return Err(format!("неподдерживаемый формат сэмплов: {:?}", other)),
    };

    let stream = stream.map_err(|e| format!("build_input_stream: {e}"))?;
    stream.play().map_err(|e| format!("stream.play(): {e}"))?;

    info!("audio: захват микрофона запущен");

    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
        if tx_net.is_closed() {
            break;
        }
    }

    Ok(())
}

fn rms_of(samples: &[f32]) -> f32 {
    if samples.is_empty() { return 0.0; }
    let sum_sq: f32 = samples.iter().map(|&s| s * s).sum();
    (sum_sq / samples.len() as f32).sqrt()
}

fn frame_peak_after_gain(frame: &[i16]) -> f32 {
    frame
        .iter()
        .map(|&s| (s as f32 / i16::MAX as f32).abs())
        .fold(0.0f32, f32::max)
}

fn downmix_f32(data: &[f32], channels: usize) -> Vec<f32> {
    if channels <= 1 { return data.to_vec(); }
    data.chunks(channels)
        .map(|chunk| chunk.iter().sum::<f32>() / channels as f32)
        .collect()
}

fn downmix_i16(data: &[i16], channels: usize) -> Vec<f32> {
    if channels <= 1 {
        return data.iter().map(|&s| s as f32 / i16::MAX as f32).collect();
    }
    data.chunks(channels)
        .map(|chunk| {
            let sum: i32 = chunk.iter().map(|&s| s as i32).sum();
            (sum as f32 / channels as f32) / i16::MAX as f32
        })
        .collect()
}

fn downmix_u16(data: &[u16], channels: usize) -> Vec<f32> {
    let half = u16::MAX as f32 / 2.0;
    if channels <= 1 {
        return data.iter().map(|&s| (s as f32 - half) / half).collect();
    }
    data.chunks(channels)
        .map(|chunk| {
            let sum: f32 = chunk.iter().map(|&s| s as f32).sum();
            let avg = sum / channels as f32;
            (avg - half) / half
        })
        .collect()
}

struct HighPassFilter {
    prev_in: f32,
    hp_out: f32,
}

impl HighPassFilter {
    fn new() -> Self {
        Self { prev_in: 0.0, hp_out: 0.0 }
    }

    fn process(&mut self, sample: f32) -> f32 {
        self.hp_out = 0.95 * (self.hp_out + sample - self.prev_in);
        self.prev_in = sample;
        self.hp_out
    }
}

struct LinearResampler {
    step: f64,
    pos: f64,
    last_sample: f32,
    has_last: bool,
}

impl LinearResampler {
    fn new(in_rate: u32, out_rate: u32) -> Self {
        let step = if in_rate == 0 { 1.0 } else { in_rate as f64 / out_rate as f64 };
        Self { step, pos: 0.0, last_sample: 0.0, has_last: false }
    }

    fn process(&mut self, input: &[f32]) -> Vec<f32> {
        if input.is_empty() { return Vec::new(); }
        let mut out = Vec::with_capacity((input.len() as f64 / self.step) as usize + 2);
        let mut i = 0usize;
        let len = input.len();
        loop {
            if self.pos >= len as f64 - 1.0 { break; }
            let idx = self.pos.floor() as usize;
        let frac = self.pos - idx as f64;
        let a = if idx == 0 && self.has_last { self.last_sample } else { input[idx.min(len - 1)] };
        let b = input[(idx + 1).min(len - 1)];
            out.push(a + (b - a) * frac as f32);
            self.pos += self.step;
            i += 1;
            if i > len * 10 + 1024 { break; }
}
        self.pos -= len as f64;
        if self.pos < 0.0 { self.pos = 0.0; }
        self.last_sample = *input.last().unwrap_or(&0.0);
        self.has_last = true;
            out
    }
}