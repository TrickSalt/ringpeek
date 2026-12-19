//! `ringpeek` — Zero-allocation, cache-line-aligned lock-free SPSC ring buffer
//! for real-time audio and deterministic DSP telemetry.

use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::sync::atomic::{AtomicUsize, Ordering};

/// Pads an inner value to a 64-byte L1 cache line boundary (`x86_64` / `ARM64`),
/// preventing false sharing (MESIF cache-line ping-pong) between producer and consumer cores.
#[repr(align(64))]
struct CachePadded<T>(T);

/// Lock-free Single-Producer Single-Consumer (SPSC) ring buffer with fixed
/// compile-time power-of-two capacity `N`.
///
/// # Mathematical & Hardware Invariants
/// - `N` must be a power of two (`N = 2^k >= 2`), turning `index % N` into `index & (N - 1)`.
/// - `head` and `tail` are monotonically increasing `usize` counters (wrapping via `wrapping_add`),
///   avoiding the classic "full vs. empty" ambiguity without wasting a slot.
/// - Zero heap allocations: storage lives inline inside `[UnsafeCell<MaybeUninit<T>>; N]`.
pub struct SpscRingBuffer<T, const N: usize> {
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
    buffer: [UnsafeCell<MaybeUninit<T>>; N],
}

// SAFETY: Access to `buffer[slot]` is strictly partitioned by atomic `head` (producer-owned)
// and `tail` (consumer-owned) indices synchronized via Acquire/Release edges.
unsafe impl<T: Send, const N: usize> Send for SpscRingBuffer<T, N> {}
unsafe impl<T: Send, const N: usize> Sync for SpscRingBuffer<T, N> {}

impl<T, const N: usize> SpscRingBuffer<T, N> {
    const MASK: usize = N - 1;

    /// Constructs an empty ring buffer at compile time (`const fn`).
    /// Panics at compile time if `N` is not a power of two >= 2.
    pub const fn new() -> Self {
        const {
            assert!(N >= 2 && N.is_power_of_two(), "Capacity N must be a power of two >= 2");
        }
        Self {
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
            buffer: [const { UnsafeCell::new(MaybeUninit::uninit()) }; N],
        }
    }

    /// Returns the number of initialized items currently queued in the ring.
    #[inline]
    pub fn len(&self) -> usize {
        let head = self.head.0.load(Ordering::Acquire);
        let tail = self.tail.0.load(Ordering::Acquire);
        head.wrapping_sub(tail)
    }

    /// Returns `true` if no items are currently available to read.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Attempts to push one item onto the ring without blocking or allocating.
    ///
    /// # Safety Contract (Single Producer)
    /// Must only be called from a single producer thread/context at a time.
    /// Returns `Err(item)` back to the caller if the ring is full (`head - tail == N`).
    #[inline]
    pub fn try_push(&self, item: T) -> Result<(), T> {
        // Relaxed load is valid for our own index because only the producer mutates `head`.
        let head = self.head.0.load(Ordering::Relaxed);
        // Acquire load synchronizes with the consumer's Release store to `tail`.
        let tail = self.tail.0.load(Ordering::Acquire);

        if head.wrapping_sub(tail) == N {
            return Err(item);
        }

        let slot = head & Self::MASK;
        // SAFETY: `head - tail < N` guarantees `slot` is uninitialized and exclusively owned by producer.
        unsafe {
            (*self.buffer[slot].get()).write(item);
        }

        // Release store publishes the initialized payload in `buffer[slot]` before advancing `head`.
        self.head.0.store(head.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Attempts to pop one item from the ring without blocking or allocating.
    ///
    /// # Safety Contract (Single Consumer)
    /// Must only be called from a single consumer thread/context at a time.
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        // Relaxed load is valid for our own index because only the consumer mutates `tail`.
        let tail = self.tail.0.load(Ordering::Relaxed);
        // Acquire load synchronizes with the producer's Release store to `head`.
        let head = self.head.0.load(Ordering::Acquire);

        if head == tail {
            return None;
        }

        let slot = tail & Self::MASK;
        // SAFETY: `head != tail` guarantees `slot` was initialized prior to producer's Release store.
        let item = unsafe { (*self.buffer[slot].get()).assume_init_read() };

        // Release store marks `slot` free for reuse only after `assume_init_read` has completed.
        self.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        Some(item)
    }
}

impl<T, const N: usize> Drop for SpscRingBuffer<T, N> {
    fn drop(&mut self) {
        // Drain any remaining initialized elements so `T::drop` runs deterministically.
        while self.try_pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_line_isolation_is_enforced() {
        let rb = SpscRingBuffer::<f32, 8>::new();
        let head_addr = &rb.head as *const _ as usize;
        let tail_addr = &rb.tail as *const _ as usize;
        assert_eq!(head_addr % 64, 0, "head must be 64-byte aligned");
        assert_eq!(tail_addr % 64, 0, "tail must be 64-byte aligned");
        assert!(tail_addr.abs_diff(head_addr) >= 64, "head and tail must not share a cache line");
    }

    #[test]
    fn push_pop_and_wraparound_invariants() {
        let rb = SpscRingBuffer::<u32, 4>::new();
        assert!(rb.is_empty());
        assert_eq!(rb.try_pop(), None);

        for i in 10..14 {
            assert_eq!(rb.try_push(i), Ok(()));
        }
        // Buffer is now at full capacity (4 items); 5th push must return Err(99).
        assert_eq!(rb.try_push(99), Err(99));
        assert_eq!(rb.len(), 4);

        // Pop 2 items and push 2 more to exercise bitwise mask wrap-around (`index & 3`).
        assert_eq!(rb.try_pop(), Some(10));
        assert_eq!(rb.try_pop(), Some(11));
        assert_eq!(rb.try_push(14), Ok(()));
        assert_eq!(rb.try_push(15), Ok(()));

        assert_eq!(rb.try_pop(), Some(12));
        assert_eq!(rb.try_pop(), Some(13));
        assert_eq!(rb.try_pop(), Some(14));
        assert_eq!(rb.try_pop(), Some(15));
        assert!(rb.is_empty());
    }
}

// ============================================================================
// C23 / C++23 FFI Export Layer (System V AMD64 ABI)
// ============================================================================

/// Opaque C-ABI handle wrapping a fixed 1024-sample `f32` lock-free SPSC ring buffer.
pub struct RingPeekF32_1024 {
    inner: SpscRingBuffer<f32, 1024>,
}

/// Allocates and initializes a 1024-sample `f32` lock-free SPSC ring buffer on the heap.
/// Caller owns the returned pointer and must free it with `ringpeek_f32_1024_free`.
#[unsafe(no_mangle)]
pub extern "C" fn ringpeek_f32_1024_new() -> *mut RingPeekF32_1024 {
    Box::into_raw(Box::new(RingPeekF32_1024 {
        inner: SpscRingBuffer::new(),
    }))
}

/// Destroys a ring buffer previously created by `ringpeek_f32_1024_new`.
///
/// # Safety
/// `ptr` must be either null or a valid pointer returned by `ringpeek_f32_1024_new`
/// that has not yet been freed, and no threads may be concurrently accessing it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ringpeek_f32_1024_free(ptr: *mut RingPeekF32_1024) {
    if !ptr.is_null() {
        unsafe {
            drop(Box::from_raw(ptr));
        }
    }
}

/// Pushes a single `f32` sample into the ring buffer (Single-Producer only).
/// Returns `true` on success, or `false` if the ring is full or `ptr` is null.
///
/// # Safety
/// `ptr` must be a valid non-null pointer to `RingPeekF32_1024`, called from at most one producer thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ringpeek_f32_1024_push(ptr: *const RingPeekF32_1024, sample: f32) -> bool {
    let Some(ring) = (unsafe { ptr.as_ref() }) else {
        return false;
    };
    ring.inner.try_push(sample).is_ok()
}

/// Pops a single `f32` sample from the ring buffer into `*out_sample` (Single-Consumer only).
/// Returns `true` if a sample was popped, or `false` if the ring is empty or pointers are null.
///
/// # Safety
/// `ptr` and `out_sample` must be valid, aligned, non-null pointers, called from at most one consumer thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ringpeek_f32_1024_pop(ptr: *const RingPeekF32_1024, out_sample: *mut f32) -> bool {
    let (Some(ring), Some(out)) = (unsafe { ptr.as_ref() }, unsafe { out_sample.as_mut() }) else {
        return false;
    };
    match ring.inner.try_pop() {
        Some(val) => {
            *out = val;
            true
        }
        None => false,
    }
}

/// Returns the approximate number of queued `f32` samples currently in the ring.
///
/// # Safety
/// `ptr` must be null or a valid pointer to `RingPeekF32_1024`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ringpeek_f32_1024_len(ptr: *const RingPeekF32_1024) -> usize {
    let Some(ring) = (unsafe { ptr.as_ref() }) else {
        return 0;
    };
    ring.inner.len()
}
