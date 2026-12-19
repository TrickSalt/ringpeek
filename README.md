# `ringpeek`

**Zero-allocation, 64-byte cache-line-aligned lock-free SPSC ring buffer and real-time audio/DSP telemetry CLI in Rust 2024 with a C23 staticlib ABI.**

## Architectural Invariants

1. **Zero Heap Allocations on Hot Paths:** Storage is backed inline by `[UnsafeCell<MaybeUninit<T>>; N]` with compile-time power-of-two capacity enforcement (`const { assert!(N >= 2 && N.is_power_of_two()) }`).
2. **Hardware Cache-Line Isolation (`#[repr(align(64))]`):** Producer (`head`) and consumer (`tail`) `AtomicUsize` indices are padded to 64-byte boundaries to eliminate `MESIF` false sharing across CPU cores.
3. **1-Cycle Bitwise Modulo (`index & (N - 1)`):** Power-of-two ring capacity replaces multi-cycle integer division (`DIV`) with a single bitwise `AND` mask.
4. **Acquire / Release Memory Ordering:** Uses `Ordering::Acquire` and `Ordering::Release` synchronization edges rather than `SeqCst` barriers, compiling to plain `MOV` instructions on `x86_64` TSO while remaining formally sound on weakly ordered `ARM64` targets.
5. **Cross-Language C23 ABI (`libringpeek.a` + `include/ringpeek.h`):** Exports `#[unsafe(no_mangle)] extern "C"` bindings for direct integration into C23 and C++23 DSP engines.

## Quickstart (Rust CLI)

```bash
# Run unit tests (verifies 64-byte cache-line alignment and wrap-around invariants)
cargo test

# Run built-in 440 Hz + 880 Hz harmonic test signal (Lossless Batch mode)
cargo run --release -- --synth

# Run real-time quantum-paced simulation (128 samples @ 48 kHz = 2.667 ms deadline)
cargo run --release -- --synth --realtime

# Analyze a 16-bit PCM or 32-bit IEEE float RIFF/WAV file
cargo run --release -- path/to/audio.wav
```

## Linking from C23 (`gcc -std=c23`)

```bash
cargo build --release
gcc -std=c23 -O2 -Iinclude your_app.c -Ltarget/release -lringpeek -lm -o your_app
```

## License

Dual-licensed under `MIT OR Apache-2.0`.
