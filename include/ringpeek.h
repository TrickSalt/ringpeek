#ifndef RINGPEEK_H
#define RINGPEEK_H

#include <stdbool.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/** Opaque handle to a 64-byte cache-line-aligned 1024-sample f32 SPSC ring buffer. */
typedef struct RingPeekF32_1024 RingPeekF32_1024;

/** Creates a new lock-free SPSC ring buffer (capacity = 1024 f32 samples). */
RingPeekF32_1024 *ringpeek_f32_1024_new(void);

/** Frees a ring buffer created by ringpeek_f32_1024_new(). Safe to pass nullptr. */
void ringpeek_f32_1024_free(RingPeekF32_1024 *ptr);

/** Pushes one f32 sample (Single-Producer only). Returns false if full. */
bool ringpeek_f32_1024_push(const RingPeekF32_1024 *ptr, float sample);

/** Pops one f32 sample into *out_sample (Single-Consumer only). Returns false if empty. */
bool ringpeek_f32_1024_pop(const RingPeekF32_1024 *ptr, float *out_sample);

/** Returns the number of queued f32 samples currently in the ring. */
size_t ringpeek_f32_1024_len(const RingPeekF32_1024 *ptr);

#ifdef __cplusplus
}
#endif

#endif /* RINGPEEK_H */
