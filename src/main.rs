//! `ringpeek` CLI — Lock-free SPSC real-time audio frame producer & DSP telemetry consumer.

use ringpeek::SpscRingBuffer;
use std::env;
use std::f32::consts::TAU;
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::process;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Fixed real-time audio quantum (128 samples = 2.667 ms at 48 kHz).
const QUANTUM: usize = 128;
/// Power-of-two ring capacity (64 frames = 8,192 samples ≈ 170.7 ms headroom).
const RING_FRAMES: usize = 64;

/// Self-contained audio quantum passed across the lock-free SPSC boundary without heap allocation.
#[derive(Clone, Copy)]
struct AudioFrame {
    seq: u64,
    samples: [f32; QUANTUM],
}

/// Accumulated DSP telemetry metrics computed exclusively on the consumer thread.
#[derive(Default)]
struct TelemetryStats {
    frames_processed: u64,
    total_samples: u64,
    sum_squares: f64,
    sum_dc: f64,
    peak_linear: f32,
}

impl TelemetryStats {
    #[inline]
    fn ingest(&mut self, frame: &AudioFrame) {
        self.frames_processed += 1;
        for &s in &frame.samples {
            let abs = s.abs();
            if abs > self.peak_linear {
                self.peak_linear = abs;
            }
            let d = s as f64;
            self.sum_squares += d * d;
            self.sum_dc += d;
            self.total_samples += 1;
        }
    }

    fn report(&self, xruns: u64, elapsed: Duration, realtime: bool) {
        if self.total_samples == 0 {
            println!("No audio samples processed.");
            return;
        }
        let n = self.total_samples as f64;
        let rms = (self.sum_squares / n).sqrt() as f32;
        let dc_offset = (self.sum_dc / n) as f32;
        let rms_dbfs = if rms > 0.0 { 20.0 * rms.log10() } else { -120.0 };
        let peak_dbfs = if self.peak_linear > 0.0 {
            20.0 * self.peak_linear.log10()
        } else {
            -120.0
        };
        let crest_db = peak_dbfs - rms_dbfs;

        println!("\n=== ringpeek DSP Telemetry Summary ===");
        println!("Timing Mode      : {}", if realtime { "Real-Time Paced (Drop-on-Full)" } else { "Lossless Batch (Bounded Spin)" });
        println!("Frames processed : {} ({} samples @ quantum={})", self.frames_processed, self.total_samples, QUANTUM);
        println!("Elapsed wall time: {:.2?}", elapsed);
        println!("RMS Level        : {:>7.2} dBFS ({:.6} linear)", rms_dbfs, rms);
        println!("Sample Peak      : {:>7.2} dBFS ({:.6} linear)", peak_dbfs, self.peak_linear);
        println!("Crest Factor     : {:>7.2} dB", crest_db);
        println!("DC Offset        : {:>+.6}", dc_offset);
        println!("SPSC XRuns       : {} dropped frames", xruns);
    }
}

#[derive(Debug, PartialEq)]
struct ParsedWav {
    audio_format: u16,
    num_channels: u16,
    sample_rate: u32,
    bits_per_sample: u16,
    raw_data: Vec<u8>,
}

/// Parses a RIFF/WAVE stream over any `Read` source (file, pipe, or memory cursor)
/// using O(1) stack memory for unknown chunks and guarding against malformed sizes.
fn parse_wav_stream<R: Read>(mut reader: R) -> Result<ParsedWav, String> {
    const MAX_WAV_BYTES: usize = 512 * 1024 * 1024; // 512 MiB ceiling

    let mut riff = [0u8; 12];
    reader.read_exact(&mut riff).map_err(|e| format!("Invalid WAV header: {e}"))?;
    if &riff[0..4] != b"RIFF" || &riff[8..12] != b"WAVE" {
        return Err("File is not a valid RIFF/WAVE container".into());
    }

    let mut audio_format = 0u16;
    let mut num_channels = 0u16;
    let mut sample_rate = 0u32;
    let mut bits_per_sample = 0u16;
    let mut raw_data = Vec::new();
    let mut fmt_seen = false;
    let mut data_seen = false;

    while !(fmt_seen && data_seen) {
        let mut chunk_hdr = [0u8; 8];
        if let Err(e) = reader.read_exact(&mut chunk_hdr) {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            return Err(format!("I/O error reading RIFF chunk header: {e}"));
        }

        let chunk_id = &chunk_hdr[0..4];
        let chunk_size = u32::from_le_bytes(chunk_hdr[4..8].try_into().unwrap()) as usize;
        let padded_size = chunk_size.saturating_add(chunk_size & 1);

        if chunk_id == b"fmt " {
            if !(16..=4096).contains(&chunk_size) {
                return Err(format!("Invalid fmt chunk size: {chunk_size}"));
            }
            let mut fmt = vec![0u8; padded_size];
            reader.read_exact(&mut fmt).map_err(|e| format!("Corrupt fmt chunk: {e}"))?;

            audio_format = u16::from_le_bytes([fmt[0], fmt[1]]);
            num_channels = u16::from_le_bytes([fmt[2], fmt[3]]);
            sample_rate = u32::from_le_bytes([fmt[4], fmt[5], fmt[6], fmt[7]]);
            bits_per_sample = u16::from_le_bytes([fmt[14], fmt[15]]);

            // Unpack WAVE_FORMAT_EXTENSIBLE (0xFFFE) SubFormat tag at byte offset 24
            if audio_format == 0xFFFE && chunk_size >= 40 {
                audio_format = u16::from_le_bytes([fmt[24], fmt[25]]);
            }
            fmt_seen = true;
        } else if chunk_id == b"data" {
            if chunk_size > MAX_WAV_BYTES {
                return Err(format!("WAV data chunk ({chunk_size} B) exceeds 512 MiB limit"));
            }
            raw_data.resize(chunk_size, 0);
            reader.read_exact(&mut raw_data).map_err(|e| format!("Corrupt data chunk: {e}"))?;
            if chunk_size & 1 == 1 {
                let mut pad = [0u8; 1];
                let _ = reader.read_exact(&mut pad);
            }
            data_seen = true;
        } else {
            // Stream-skip unknown chunks in O(1) memory (safe for non-seekable pipes)
            io::copy(&mut reader.by_ref().take(padded_size as u64), &mut io::sink())
                .map_err(|e| format!("Failed skipping RIFF chunk: {e}"))?;
        }
    }

    if !fmt_seen || !data_seen || raw_data.is_empty() || num_channels == 0 || sample_rate == 0 {
        return Err("WAV stream missing valid audio data or channel metadata".into());
    }

    Ok(ParsedWav {
        audio_format,
        num_channels,
        sample_rate,
        bits_per_sample,
        raw_data,
    })
}

/// Minimal zero-dependency RIFF/WAVE reader supporting 32-bit IEEE float (`format = 3`)
/// and 16-bit signed PCM (`format = 1`), downmixing multi-channel frames to mono `f32`.
fn load_wav_mono(path: &str) -> Result<(u32, Vec<f32>), String> {
    let file = File::open(path).map_err(|e| format!("Failed to open '{path}': {e}"))?;
    let parsed = parse_wav_stream(BufReader::new(file))?;

    let ch = parsed.num_channels as usize;
    let samples: Vec<f32> = match (parsed.audio_format, parsed.bits_per_sample) {
        (3, 32) => parsed
            .raw_data
            .chunks_exact(4 * ch)
            .map(|frame| {
                let sum: f32 = frame
                    .chunks_exact(4)
                    .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
                    .sum();
                sum / ch as f32
            })
            .collect(),
        (1, 16) => parsed
            .raw_data
            .chunks_exact(2 * ch)
            .map(|frame| {
                let sum: f32 = frame
                    .chunks_exact(2)
                    .map(|b| i16::from_le_bytes([b[0], b[1]]) as f32 / 32768.0)
                    .sum();
                sum / ch as f32
            })
            .collect(),
        _ => {
            return Err(format!(
                "Unsupported WAV format={}, bits={}",
                parsed.audio_format, parsed.bits_per_sample
            ))
        }
    };

    Ok((parsed.sample_rate, samples))
}

fn generate_synth_signal(sample_rate: u32, seconds: f32) -> Vec<f32> {
    let total = (sample_rate as f32 * seconds) as usize;
    (0..total)
        .map(|n| {
            let t = n as f32 / sample_rate as f32;
            0.35 * (TAU * 440.0 * t).sin() + 0.15 * (TAU * 880.0 * t).sin()
        })
        .collect()
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let realtime = args.iter().any(|a| a == "--realtime");
    let wav_arg = args.iter().find(|a| !a.starts_with("--"));

    let (sample_rate, mono_samples, label) = if let Some(path) = wav_arg {
        match load_wav_mono(path) {
            Ok((sr, data)) => (sr, data, format!("WAV file: {path}")),
            Err(err) => {
                eprintln!("ringpeek error: {err}");
                process::exit(1);
            }
        }
    } else {
        (48_000, generate_synth_signal(48_000, 1.0), "Internal 440Hz+880Hz Synth (1.0s @ 48kHz)".into())
    };

    println!("ringpeek v0.1.0 | Source: {label} | Sample Rate: {sample_rate} Hz");

    let ring = SpscRingBuffer::<AudioFrame, RING_FRAMES>::new();
    let done = AtomicBool::new(false);
    let quantum_period = Duration::from_secs_f64(QUANTUM as f64 / sample_rate as f64);
    let start = Instant::now();

    let (xruns, stats) = thread::scope(|scope| {
        let producer = scope.spawn(|| {
            let mut dropped = 0u64;
            let mut next_deadline = Instant::now();
            for (seq, chunk) in mono_samples.chunks_exact(QUANTUM).enumerate() {
                if realtime {
                    next_deadline += quantum_period;
                    let now = Instant::now();
                    if next_deadline > now {
                        thread::sleep(next_deadline - now);
                    }
                }
                let mut samples = [0.0f32; QUANTUM];
                samples.copy_from_slice(chunk);
                let mut frame = AudioFrame { seq: seq as u64, samples };

                if realtime {
                    // Hard real-time contract: never block the audio callback; count XRun on full ring.
                    if ring.try_push(frame).is_err() {
                        dropped += 1;
                    }
                } else {
                    // Lossless batch contract: spin-yield until consumer frees a slot.
                    while let Err(returned) = ring.try_push(frame) {
                        frame = returned;
                        std::hint::spin_loop();
                    }
                }
            }
            done.store(true, Ordering::Release);
            dropped
        });

        let consumer = scope.spawn(|| {
            let mut telemetry = TelemetryStats::default();
            loop {
                if let Some(frame) = ring.try_pop() {
                    let _ = frame.seq;
                    telemetry.ingest(&frame);
                } else if done.load(Ordering::Acquire) {
                    while let Some(frame) = ring.try_pop() {
                        telemetry.ingest(&frame);
                    }
                    break;
                } else {
                    std::hint::spin_loop();
                }
            }
            telemetry
        });

        (producer.join().unwrap(), consumer.join().unwrap())
    });

    stats.report(xruns, start.elapsed(), realtime);
}

#[cfg(test)]
mod wav_parser_tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn parses_extensible_odd_aligned_out_of_order_wav() {
        let mut wav = Vec::new();
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&0u32.to_le_bytes());
        wav.extend_from_slice(b"WAVE");

        // 1. Odd-sized unknown metadata chunk ("JUNK", 3 bytes + 1 word-align pad byte)
        wav.extend_from_slice(b"JUNK");
        wav.extend_from_slice(&3u32.to_le_bytes());
        wav.extend_from_slice(b"abc\0");

        // 2. "data" chunk BEFORE "fmt " with odd payload (3 bytes + 1 pad byte)
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&3u32.to_le_bytes());
        wav.extend_from_slice(&[0x11, 0x22, 0x33, 0x00]);

        // 3. 40-byte WAVE_FORMAT_EXTENSIBLE (0xFFFE) chunk resolving to IEEE float (3)
        let mut fmt = vec![0u8; 40];
        fmt[0..2].copy_from_slice(&0xFFFEu16.to_le_bytes());
        fmt[2..4].copy_from_slice(&2u16.to_le_bytes());
        fmt[4..8].copy_from_slice(&48_000u32.to_le_bytes());
        fmt[14..16].copy_from_slice(&32u16.to_le_bytes());
        fmt[24..26].copy_from_slice(&3u16.to_le_bytes());

        wav.extend_from_slice(b"fmt ");
        wav.extend_from_slice(&40u32.to_le_bytes());
        wav.extend_from_slice(&fmt);

        let parsed = parse_wav_stream(Cursor::new(wav)).expect("Should parse complex RIFF");
        assert_eq!(parsed.audio_format, 3);
        assert_eq!(parsed.num_channels, 2);
        assert_eq!(parsed.sample_rate, 48_000);
        assert_eq!(parsed.bits_per_sample, 32);
        assert_eq!(parsed.raw_data, vec![0x11, 0x22, 0x33]);
    }

    #[test]
    fn rejects_oversized_data_chunk_without_oom() {
        let mut wav = Vec::new();
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&0u32.to_le_bytes());
        wav.extend_from_slice(b"WAVE");
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&u32::MAX.to_le_bytes());

        let err = parse_wav_stream(Cursor::new(wav)).unwrap_err();
        assert!(err.contains("exceeds 512 MiB limit"));
    }
}
