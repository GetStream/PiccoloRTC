#import "PiccoloTransportBridge.h"
#import <stdatomic.h>
#import <stdlib.h>
#import <string.h>

@implementation PiccoloTLSVerifyContext {
    sec_protocol_verify_t _verifyBlock;
    dispatch_queue_t _verifyQueue;
}

- (instancetype)initWithServerName:(NSString *)serverName
                      pinnedAnchor:(nullable SecCertificateRef)pinnedAnchor
                       verifyQueue:(dispatch_queue_t)verifyQueue {
    self = [super init];
    if (self) {
        _verifyQueue = verifyQueue;
        NSString *copiedHost = [serverName copy];
        if (pinnedAnchor != NULL) {
            CFRetain(pinnedAnchor);
        }
        // Capture retained anchor via __bridge_transfer inside a helper owner object
        // so ARC releases it cleanly when the block is deallocated.
        id anchorObj = pinnedAnchor != NULL ? CFBridgingRelease(pinnedAnchor) : nil;
        dispatch_queue_t evalQueue = verifyQueue;
        _verifyBlock = [^void(sec_protocol_metadata_t _metadata,
                              sec_trust_t trust,
                              sec_protocol_verify_complete_t complete) {
            (void)_metadata;
            SecTrustRef secTrust = sec_trust_copy_ref(trust);
            if (secTrust == NULL) {
                complete(false);
                return;
            }
            if (anchorObj != nil) {
                NSArray *anchors = @[anchorObj];
                OSStatus anchorStatus = SecTrustSetAnchorCertificates(secTrust, (__bridge CFArrayRef)anchors);
                if (anchorStatus != errSecSuccess) {
                    CFRelease(secTrust);
                    complete(false);
                    return;
                }
                OSStatus onlyStatus = SecTrustSetAnchorCertificatesOnly(secTrust, true);
                if (onlyStatus != errSecSuccess) {
                    CFRelease(secTrust);
                    complete(false);
                    return;
                }
            }
            SecPolicyRef policy = SecPolicyCreateSSL(true, (__bridge CFStringRef)copiedHost);
            if (policy == NULL) {
                CFRelease(secTrust);
                complete(false);
                return;
            }
            OSStatus policyStatus = SecTrustSetPolicies(secTrust, policy);
            CFRelease(policy);
            if (policyStatus != errSecSuccess) {
                CFRelease(secTrust);
                complete(false);
                return;
            }
            dispatch_async(evalQueue, ^{
                CFErrorRef error = NULL;
                bool ok = SecTrustEvaluateWithError(secTrust, &error);
                if (error != NULL) {
                    CFRelease(error);
                }
                CFRelease(secTrust);
                complete(ok);
            });
        } copy];
    }
    return self;
}

- (sec_protocol_verify_t)verifyBlock {
    return _verifyBlock;
}

- (dispatch_queue_t)verifyQueue {
    return _verifyQueue;
}

- (void)applyToSecurityOptions:(sec_protocol_options_t)options {
    sec_protocol_options_set_verify_block(options, _verifyBlock, _verifyQueue);
}

@end

void PiccoloAddALPN(sec_protocol_options_t options, const char *alpn) {
    if (options == NULL || alpn == NULL) {
        return;
    }
    sec_protocol_options_add_tls_application_protocol(options, alpn);
}

BOOL PiccoloALPNMatches(sec_protocol_metadata_t metadata, const char *expected) {
    if (metadata == NULL || expected == NULL) {
        return NO;
    }
#if defined(__IPHONE_18_5) && __IPHONE_OS_VERSION_MAX_ALLOWED >= __IPHONE_18_5
    if (@available(iOS 18.5, *)) {
        const char *neg = sec_protocol_metadata_copy_negotiated_protocol(metadata);
        if (neg == NULL) {
            return NO;
        }
        BOOL match = (strcmp(neg, expected) == 0);
        free((void *)neg);
        return match;
    }
#endif
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
    const char *neg = sec_protocol_metadata_get_negotiated_protocol(metadata);
#pragma clang diagnostic pop
    if (neg == NULL) {
        return NO;
    }
    return strcmp(neg, expected) == 0;
}

struct PiccoloFloatRing {
    size_t capacity;
    size_t mask;
    float *storage;
    _Alignas(64) _Atomic uint64_t write_idx;
    _Alignas(64) _Atomic uint64_t read_idx;
    _Alignas(64) _Atomic uint32_t overflow_count;
    _Alignas(64) _Atomic uint32_t underflow_count;
    _Alignas(64) _Atomic uint32_t max_read_frames;
};

static size_t PiccoloNextPow2(size_t v) {
    if (v <= 2) {
        return 2;
    }
    v--;
    v |= v >> 1;
    v |= v >> 2;
    v |= v >> 4;
    v |= v >> 8;
    v |= v >> 16;
#if SIZE_MAX > UINT32_MAX
    v |= v >> 32;
#endif
    return v + 1;
}

PiccoloFloatRing * _Nullable PiccoloFloatRingCreate(size_t minCapacity) {
    if (minCapacity == 0 || minCapacity > (SIZE_MAX >> 1)) {
        return NULL;
    }
    size_t cap = PiccoloNextPow2(minCapacity);
    PiccoloFloatRing *ring = NULL;
    if (posix_memalign((void **)&ring, _Alignof(PiccoloFloatRing), sizeof(PiccoloFloatRing)) != 0 || ring == NULL) {
        return NULL;
    }
    memset(ring, 0, sizeof(PiccoloFloatRing));
    float *storage = (float *)calloc(cap, sizeof(float));
    if (storage == NULL) {
        free(ring);
        return NULL;
    }
    ring->capacity = cap;
    ring->mask = cap - 1;
    ring->storage = storage;
    atomic_init(&ring->write_idx, 0);
    atomic_init(&ring->read_idx, 0);
    atomic_init(&ring->overflow_count, 0);
    atomic_init(&ring->underflow_count, 0);
    atomic_init(&ring->max_read_frames, 0);
    return ring;
}

void PiccoloFloatRingDestroy(PiccoloFloatRing * _Nullable ring) {
    if (ring == NULL) {
        return;
    }
    free(ring->storage);
    free(ring);
}

void PiccoloFloatRingReset(PiccoloFloatRing *ring) {
    if (ring == NULL) {
        return;
    }
    atomic_store_explicit(&ring->write_idx, 0, memory_order_release);
    atomic_store_explicit(&ring->read_idx, 0, memory_order_release);
    atomic_store_explicit(&ring->overflow_count, 0, memory_order_relaxed);
    atomic_store_explicit(&ring->underflow_count, 0, memory_order_relaxed);
    atomic_store_explicit(&ring->max_read_frames, 0, memory_order_relaxed);
}

size_t PiccoloFloatRingWrite(PiccoloFloatRing *ring,
                              const float *src,
                              size_t count,
                              size_t stride) {
    if (ring == NULL || src == NULL || count == 0 || stride == 0) {
        return 0;
    }
    uint64_t w = atomic_load_explicit(&ring->write_idx, memory_order_relaxed);
    uint64_t r = atomic_load_explicit(&ring->read_idx, memory_order_acquire);
    if (w < r || (w - r) >= ring->capacity) {
        atomic_fetch_add_explicit(&ring->overflow_count, 1, memory_order_relaxed);
        return 0;
    }
    uint64_t used = w - r;
    size_t avail = ring->capacity - (size_t)used;
    size_t toWrite = count < avail ? count : avail;
    if (toWrite < count) {
        atomic_fetch_add_explicit(&ring->overflow_count, 1, memory_order_relaxed);
    }
    size_t wi = (size_t)w & ring->mask;
    if (stride == 1) {
        size_t first = ring->capacity - wi;
        if (first > toWrite) {
            first = toWrite;
        }
        memcpy(ring->storage + wi, src, first * sizeof(float));
        size_t rem = toWrite - first;
        if (rem > 0) {
            memcpy(ring->storage, src + first, rem * sizeof(float));
        }
    } else {
        for (size_t i = 0; i < toWrite; i++) {
            ring->storage[wi] = src[i * stride];
            wi = (wi + 1) & ring->mask;
        }
    }
    atomic_store_explicit(&ring->write_idx, w + toWrite, memory_order_release);
    return toWrite;
}

size_t PiccoloFloatRingRead(PiccoloFloatRing *ring, float *dst, size_t count) {
    if (ring == NULL || dst == NULL || count == 0) {
        return 0;
    }
    uint32_t clamped = count > ring->capacity ? (uint32_t)ring->capacity : (uint32_t)count;
    uint32_t curMax = atomic_load_explicit(&ring->max_read_frames, memory_order_relaxed);
    if (clamped > curMax) {
        atomic_store_explicit(&ring->max_read_frames, clamped, memory_order_relaxed);
    }
    uint64_t r = atomic_load_explicit(&ring->read_idx, memory_order_acquire);
    uint64_t w = atomic_load_explicit(&ring->write_idx, memory_order_acquire);
    if (w <= r || (w - r) > ring->capacity) {
        atomic_fetch_add_explicit(&ring->underflow_count, 1, memory_order_relaxed);
        return 0;
    }
    uint64_t avail = w - r;
    size_t toRead = count < (size_t)avail ? count : (size_t)avail;
    if (toRead < count) {
        atomic_fetch_add_explicit(&ring->underflow_count, 1, memory_order_relaxed);
    }
    size_t ri = (size_t)r & ring->mask;
    size_t first = ring->capacity - ri;
    if (first > toRead) {
        first = toRead;
    }
    memcpy(dst, ring->storage + ri, first * sizeof(float));
    size_t rem = toRead - first;
    if (rem > 0) {
        memcpy(dst + first, ring->storage, rem * sizeof(float));
    }
    atomic_store_explicit(&ring->read_idx, r + toRead, memory_order_release);
    return toRead;
}

size_t PiccoloFloatRingAvailable(const PiccoloFloatRing *ring) {
    if (ring == NULL) {
        return 0;
    }
    uint64_t w = atomic_load_explicit(&ring->write_idx, memory_order_acquire);
    uint64_t r = atomic_load_explicit(&ring->read_idx, memory_order_acquire);
    return w >= r ? (size_t)(w - r) : 0;
}

uint32_t PiccoloFloatRingTakeOverflowCount(PiccoloFloatRing *ring) {
    if (ring == NULL) {
        return 0;
    }
    return atomic_exchange_explicit(&ring->overflow_count, 0, memory_order_relaxed);
}

uint32_t PiccoloFloatRingTakeUnderflowCount(PiccoloFloatRing *ring) {
    if (ring == NULL) {
        return 0;
    }
    return atomic_exchange_explicit(&ring->underflow_count, 0, memory_order_relaxed);
}

size_t PiccoloFloatRingMaxRead(const PiccoloFloatRing *ring) {
    if (ring == NULL) {
        return 0;
    }
    return (size_t)atomic_load_explicit(&ring->max_read_frames, memory_order_relaxed);
}
