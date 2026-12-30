#ifndef PICCOLO_TRANSPORT_BRIDGE_H
#define PICCOLO_TRANSPORT_BRIDGE_H

#import <Foundation/Foundation.h>
#import <Network/Network.h>
#import <Security/Security.h>

NS_ASSUME_NONNULL_BEGIN

/// Holds one retained Objective-C `sec_protocol_verify_t` block so that
/// `NWConnectionGroup` and an extracted Stream 0 `NWConnection` share the
/// exact same block pointer identity (preventing Network.framework POSIX 50 ENETDOWN).
///
/// Trust evaluation always runs asynchronously on `verifyQueue` (a concurrent
/// queue dedicated to TLS evaluation) and fails closed on any policy or anchor error.
@interface PiccoloTLSVerifyContext : NSObject

@property (nonatomic, readonly, copy) sec_protocol_verify_t verifyBlock;
@property (nonatomic, readonly) dispatch_queue_t verifyQueue;

- (instancetype)initWithServerName:(NSString *)serverName
                      pinnedAnchor:(nullable SecCertificateRef)pinnedAnchor
                       verifyQueue:(dispatch_queue_t)verifyQueue NS_DESIGNATED_INITIALIZER;

- (instancetype)init NS_UNAVAILABLE;

- (void)applyToSecurityOptions:(sec_protocol_options_t)options;

@end

/// Add an ALPN token to TLS/QUIC security options.
void PiccoloAddALPN(sec_protocol_options_t options, const char *alpn);

/// Returns YES iff the negotiated ALPN matches `expected` exactly.
BOOL PiccoloALPNMatches(sec_protocol_metadata_t metadata, const char *expected);

/// Wait-free, lock-free single-producer / single-consumer float ring buffer backed by
/// C11 `_Atomic` acquire/release indices (safe for real-time audio capture/render callbacks).
typedef struct PiccoloFloatRing PiccoloFloatRing;

/// Creates a ring buffer whose capacity is rounded up to the next power of two (min 2).
/// Returns NULL on allocation failure.
PiccoloFloatRing * _Nullable PiccoloFloatRingCreate(size_t minCapacity);

/// Destroys a ring buffer created by `PiccoloFloatRingCreate`.
void PiccoloFloatRingDestroy(PiccoloFloatRing * _Nullable ring);

/// Resets indices and overflow counter. Caller must ensure neither producer nor consumer runs concurrently.
void PiccoloFloatRingReset(PiccoloFloatRing *ring);

/// Writes up to `count` samples (strided by `stride >= 1`) without locking or allocating.
/// Returns the number of samples actually written; increments overflow counter if truncated.
size_t PiccoloFloatRingWrite(PiccoloFloatRing *ring,
                              const float *src,
                              size_t count,
                              size_t stride);

/// Reads up to `count` contiguous samples without locking or allocating.
/// Returns the number of samples actually read.
size_t PiccoloFloatRingRead(PiccoloFloatRing *ring, float *dst, size_t count);

/// Returns the approximate number of unread samples currently in the ring.
size_t PiccoloFloatRingAvailable(const PiccoloFloatRing *ring);

/// Atomically reads and resets the overflow counter.
uint32_t PiccoloFloatRingTakeOverflowCount(PiccoloFloatRing *ring);

/// Atomically reads and resets the read underflow counter.
uint32_t PiccoloFloatRingTakeUnderflowCount(PiccoloFloatRing *ring);

/// Returns the largest read request size observed since creation or reset.
size_t PiccoloFloatRingMaxRead(const PiccoloFloatRing *ring);

NS_ASSUME_NONNULL_END

#endif
