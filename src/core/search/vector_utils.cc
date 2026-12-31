// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/search/vector_utils.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>

#include "base/logging.h"

#ifdef WITH_NUMKONG
#include <unistd.h>

// NumKong forward-declares syscall() as noexcept in C++, which clang rejects as a mismatch with
// musl's declaration. Its inline helpers that call syscall() are unused here, so rename it.
#if defined(__linux__) && !defined(__GLIBC__)
#define syscall dfly_numkong_unused_syscall
#endif
#include <numkong/numkong.h>
#undef syscall
#endif

namespace dfly::search {

using namespace std;

namespace {

#if defined(__GNUC__) && !defined(__clang__)
#define FAST_MATH __attribute__((optimize("fast-math")))
#else
#define FAST_MATH
#endif

OwnedFtVector ConvertToFtVector(string_view value) {
  size_t size = value.size() / sizeof(float);
  auto out = make_unique<std::byte[]>(value.size());
  memcpy(out.get(), value.data(), value.size());

  return OwnedFtVector{std::move(out), size};
}

// Cosine distance from the dot product and squared norms, matching NumKong/SimSIMD: 0 for two
// zero vectors, 1 if only one is zero, and never negative. The norms are square-rooted separately
// so that their product can't overflow. Kept out of line and without fast-math, which would fold
// sqrt(a2) * sqrt(b2) back into sqrt(a2 * b2).
__attribute__((noinline)) float CosineFromSums(double ab, double a2, double b2) {
  if (a2 == 0 && b2 == 0)
    return 0.0f;
  if (ab == 0)
    return 1.0f;

  // Identical vectors: separately rounded square roots could otherwise leave ~1e-16 and drop an
  // exact match from a VECTOR_RANGE 0 query.
  if (ab == a2 && a2 == b2)
    return 0.0f;
  double result = 1 - ab / (std::sqrt(a2) * std::sqrt(b2));
  return result > 0 ? static_cast<float>(result) : 0.0f;
}

}  // namespace

// Euclidean vector distance: sqrt( sum: (u[i] - v[i])^2  )
FAST_MATH float L2Distance(const float* u, const float* v, size_t dims) {
#ifdef WITH_NUMKONG
  return VectorDistance(u, v, dims, VectorSimilarity::L2, VectorDataType::FLOAT32);
#else
  float sum = 0;
  for (size_t i = 0; i < dims; i++)
    sum += (u[i] - v[i]) * (u[i] - v[i]);
  return sqrt(sum);
#endif
}

// Inner product distance: 1 - dot_product(u, v)
// For normalized vectors, this is equivalent to cosine distance
FAST_MATH float IPDistance(const float* u, const float* v, size_t dims) {
#ifdef WITH_NUMKONG
  return VectorDistance(u, v, dims, VectorSimilarity::IP, VectorDataType::FLOAT32);
#else
  float sum_uv = 0;
  for (size_t i = 0; i < dims; i++)
    sum_uv += u[i] * v[i];
  return 1.0f - sum_uv;
#endif
}

// Cosine distance: 1 - (dot_product(u, v) / (||u|| * ||v||))
FAST_MATH float CosineDistance(const float* u, const float* v, size_t dims) {
#ifdef WITH_NUMKONG
  return VectorDistance(u, v, dims, VectorSimilarity::COSINE, VectorDataType::FLOAT32);
#else
  float sum_uv = 0, sum_uu = 0, sum_vv = 0;
  for (size_t i = 0; i < dims; i++) {
    sum_uv += u[i] * v[i];
    sum_uu += u[i] * u[i];
    sum_vv += v[i] * v[i];
  }

  return CosineFromSums(sum_uv, sum_uu, sum_vv);
#endif
}

std::optional<OwnedFtVector> BytesToFtVectorSafe(string_view value) {
  if (value.size() % sizeof(float)) {
    return std::nullopt;
  }
  return ConvertToFtVector(value);
}

float VectorDistance(const float* u, const float* v, size_t dims, VectorSimilarity sim) {
  switch (sim) {
    case VectorSimilarity::L2:
      return L2Distance(u, v, dims);
    case VectorSimilarity::IP:
      return IPDistance(u, v, dims);
    case VectorSimilarity::COSINE:
      return CosineDistance(u, v, dims);
  };
  return 0.0f;
}

float HalfToFloat(uint16_t h) {
  return static_cast<float>(std::bit_cast<_Float16>(h));
}

// The bfloat conversions use integer ops: clang cannot lower __bf16 casts on arm64 (Apple clang
// at -O3, clang 18 on Linux at any level: "Cannot select: fp_extend / fp_round").
float Bf16ToFloat(uint16_t b) {
  // A bfloat is the upper half of a float, so widening is exact.
  return std::bit_cast<float>(static_cast<uint32_t>(b) << 16);
}

uint16_t FloatToHalf(float f) {
  return std::bit_cast<uint16_t>(static_cast<_Float16>(f));
}

uint16_t FloatToBf16(float f) {
  // Round to nearest even; a NaN stays a quiet NaN.
  uint32_t bits = std::bit_cast<uint32_t>(f);
  if (std::isnan(f)) {
    return static_cast<uint16_t>((bits >> 16) | 0x0040);
  }
  bits += 0x7fff + ((bits >> 16) & 1);
  return static_cast<uint16_t>(bits >> 16);
}

std::vector<std::byte> EncodeOnesVector(size_t dim, VectorDataType dt) {
  const size_t width = ElementSize(dt);
  std::byte elem[sizeof(double)] = {};
  switch (dt) {
    case VectorDataType::FLOAT32: {
      float v = 1.0f;
      memcpy(elem, &v, sizeof(v));
    } break;
    case VectorDataType::FLOAT64: {
      double v = 1.0;
      memcpy(elem, &v, sizeof(v));
    } break;
    case VectorDataType::FLOAT16: {
      uint16_t v = FloatToHalf(1.0f);
      memcpy(elem, &v, sizeof(v));
    } break;
    case VectorDataType::BFLOAT16: {
      uint16_t v = FloatToBf16(1.0f);
      memcpy(elem, &v, sizeof(v));
    } break;
    case VectorDataType::INT8: {
      int8_t v = 1;
      memcpy(elem, &v, sizeof(v));
    } break;
    case VectorDataType::UINT8: {
      uint8_t v = 1;
      memcpy(elem, &v, sizeof(v));
    } break;
  }
  std::vector<std::byte> out(dim * width);
  for (size_t i = 0; i < dim; i++)
    memcpy(out.data() + i * width, elem, width);
  return out;
}

namespace {

// Scalar kernels, written so that GCC auto-vectorizes them (fast-math allows reordering the sums).
// Forced inline so that the target-specific wrappers below get code generated for their ISA.
#define DIST_INLINE inline __attribute__((always_inline)) FAST_MATH

DIST_INLINE uint16_t LoadU16(const void* base, size_t i) {
  uint16_t v;
  memcpy(&v, static_cast<const char*>(base) + i * sizeof(uint16_t), sizeof(v));
  return v;
}

// Reads element i of type Elem via memcpy — byte-safe for unaligned native-width blobs (e.g.
// borrowed keyspace storage) — and widens it to Acc.
template <class Elem, class AccT> struct PodReader {
  using Acc = AccT;
  DIST_INLINE static Acc Get(const void* p, size_t i) {
    Elem v;
    memcpy(&v, static_cast<const char*>(p) + i * sizeof(Elem), sizeof(v));
    return static_cast<Acc>(v);
  }
};

// Reads a 16-bit half/bfloat element and widens it to float via the given decoder.
template <float (*Decode)(uint16_t)> struct HalfReader {
  using Acc = float;
  DIST_INLINE static float Get(const void* p, size_t i) {
    return Decode(LoadU16(p, i));
  }
};

// f32 accumulates in f32 on purpose, like SimSIMD did: sums of squares overflow (giving wrong L2
// or cosine results) only for components around 1e19, which real embeddings don't have, and f64
// accumulation costs ~25%. The same applies to the scalar f32 entry points above.
using ReaderF32 = PodReader<float, float>;
using ReaderF64 = PodReader<double, double>;
// i8/u8 accumulate in double: float loses precision on large sums (sums stay exact below 2^53).
using ReaderI8 = PodReader<int8_t, double>;
using ReaderU8 = PodReader<uint8_t, double>;
using ReaderF16 = HalfReader<HalfToFloat>;

// Widens inline (like Bf16ToFloat) so that the loop vectorizes in the target-specific kernels.
struct ReaderBF16 {
  using Acc = float;
  DIST_INLINE static float Get(const void* p, size_t i) {
    return __builtin_bit_cast(float, static_cast<uint32_t>(LoadU16(p, i)) << 16);
  }
};

template <class R> DIST_INLINE float L2Typed(const void* u, const void* v, size_t dims) {
  using Acc = typename R::Acc;
  Acc sum = 0;
  for (size_t i = 0; i < dims; i++) {
    Acc d = R::Get(u, i) - R::Get(v, i);
    sum += d * d;
  }
  return static_cast<float>(std::sqrt(sum));
}

template <class R> DIST_INLINE float IPTyped(const void* u, const void* v, size_t dims) {
  using Acc = typename R::Acc;
  Acc sum = 0;
  for (size_t i = 0; i < dims; i++)
    sum += R::Get(u, i) * R::Get(v, i);
  return static_cast<float>(Acc(1) - sum);
}

template <class R> DIST_INLINE float CosineTyped(const void* u, const void* v, size_t dims) {
  using Acc = typename R::Acc;
  Acc uv = 0, uu = 0, vv = 0;
  for (size_t i = 0; i < dims; i++) {
    Acc a = R::Get(u, i), b = R::Get(v, i);
    uv += a * b;
    uu += a * a;
    vv += b * b;
  }
  return CosineFromSums(uv, uu, vv);
}

template <class R>
DIST_INLINE float DistByMetric(const void* u, const void* v, size_t dims, VectorSimilarity sim) {
  switch (sim) {
    case VectorSimilarity::L2:
      return L2Typed<R>(u, v, dims);
    case VectorSimilarity::IP:
      return IPTyped<R>(u, v, dims);
    case VectorSimilarity::COSINE:
      return CosineTyped<R>(u, v, dims);
  }
  return 0.0f;
}

#ifdef WITH_NUMKONG

template <class T, class Out> using NkMetric = void (*)(const T*, const T*, nk_size_t, Out*);

// Distance between two native-width blobs via NumKong, mapped to our conventions:
// L2 = Euclidean distance, IP = 1 - dot product, COSINE = 1 - cosine similarity (angular).
// NumKong's cosine normalizes with an rsqrt estimate plus one Newton step (as SimSIMD did), so
// f16/bf16/i8/u8 identical vectors get ~1e-7 instead of exactly 0. That is the precision these
// types offer anyway, so we don't special-case it (f32/f64 go through CosineFromSums instead).
// NumKong uses unaligned vector loads, so unaligned query blobs and borrowed HNSW storage work;
// the raw bytes already match NumKong's element layout (fp16/bf16 as unsigned short). Its scalar
// tail loads dereference uint16_t* even when unaligned (formally UB, as in SimSIMD before); this
// is harmless on x86-64/aarch64, so we don't add a byte-safe path for it.
template <class T, class L2Out, class DotOut, class CosOut>
float NkDist(NkMetric<T, L2Out> l2, NkMetric<T, DotOut> dot, NkMetric<T, CosOut> cos, const void* u,
             const void* v, size_t dims, VectorSimilarity sim) {
  const auto* a = static_cast<const T*>(u);
  const auto* b = static_cast<const T*>(v);
  switch (sim) {
    case VectorSimilarity::L2: {
      L2Out d = 0;
      l2(a, b, dims, &d);
      return static_cast<float>(d);
    }
    case VectorSimilarity::IP: {
      DotOut d = 0;
      dot(a, b, dims, &d);
      return 1.0f - static_cast<float>(d);
    }
    case VectorSimilarity::COSINE: {
      CosOut d = 0;
      cos(a, b, dims, &d);

      // NumKong's clamp (d < 0 ? 0 : d) lets NaN through for NaN/Inf inputs, while SimSIMD's
      // (d > 0 ? d : 0) mapped it to 0. Keep NaN out of KNN ordering.
      return std::isnan(d) ? 0.0f : static_cast<float>(d);
    }
  }
  return 0.0f;
}

// NumKong accumulates i8/u8 metrics in 32 bits, which can overflow for vectors with tens of
// thousands of dimensions. Chunks of 2^15 elements keep every partial sum below 2^31
// (255^2 * 2^15 < 2^31), and the partial sums are accumulated in 64 bits.
constexpr size_t kNkIntChunk = size_t{1} << 15;

template <class T, class DotOut>
float NkIntDist(NkMetric<T, nk_u32_t> sqeuclidean, NkMetric<T, DotOut> dot,
                NkMetric<T, nk_f32_t> angular, const void* u, const void* v, size_t dims,
                VectorSimilarity sim) {
  const auto* a = static_cast<const T*>(u);
  const auto* b = static_cast<const T*>(v);

  // Common case: a single fused pass.
  if (sim == VectorSimilarity::COSINE && dims <= kNkIntChunk) {
    nk_f32_t d = 0;
    angular(a, b, dims, &d);
    return d;
  }

  int64_t l2 = 0, ab = 0, a2 = 0, b2 = 0;
  for (size_t off = 0; off < dims; off += kNkIntChunk) {
    const size_t n = std::min(kNkIntChunk, dims - off);
    switch (sim) {
      case VectorSimilarity::L2: {
        nk_u32_t d = 0;
        sqeuclidean(a + off, b + off, n, &d);
        l2 += d;
        break;
      }
      case VectorSimilarity::IP: {
        DotOut d = 0;
        dot(a + off, b + off, n, &d);
        ab += d;
        break;
      }
      case VectorSimilarity::COSINE: {
        DotOut d_ab = 0, d_a2 = 0, d_b2 = 0;
        dot(a + off, b + off, n, &d_ab);
        dot(a + off, a + off, n, &d_a2);
        dot(b + off, b + off, n, &d_b2);
        ab += d_ab;
        a2 += d_a2;
        b2 += d_b2;
        break;
      }
    }
  }

  switch (sim) {
    case VectorSimilarity::L2:
      return static_cast<float>(std::sqrt(static_cast<double>(l2)));
    case VectorSimilarity::IP:
      return 1.0f - static_cast<float>(ab);
    case VectorSimilarity::COSINE:
      return CosineFromSums(ab, a2, b2);
  }
  return 0.0f;
}

// NumKong accumulates f32 in f64 and uses compensated sums for f64, which costs ~25-40% versus
// plain SIMD accumulation. For these types we keep our own auto-vectorized kernels, compiled for
// several ISAs and selected at runtime by InitNumKong().
using FpDistFn = float (*)(const void*, const void*, size_t, VectorSimilarity);

#define DFLY_DEFINE_FP_DIST(name, attrs, reader)                                                \
  attrs FAST_MATH float name(const void* u, const void* v, size_t dims, VectorSimilarity sim) { \
    return DistByMetric<reader>(u, v, dims, sim);                                               \
  }

DFLY_DEFINE_FP_DIST(F32Dist, , ReaderF32)
DFLY_DEFINE_FP_DIST(F64Dist, , ReaderF64)

#if defined(__x86_64__) && defined(__GNUC__) && !defined(__clang__)
#define DFLY_FP_MULTIVERSION 1
#define AVX2_TARGET __attribute__((target("avx2,fma")))
#define AVX512_TARGET \
  __attribute__((target("avx512f,avx512vl,avx512bw,avx512dq,avx2,fma,prefer-vector-width=512")))

DFLY_DEFINE_FP_DIST(F32DistAvx2, AVX2_TARGET, ReaderF32)
DFLY_DEFINE_FP_DIST(F64DistAvx2, AVX2_TARGET, ReaderF64)
DFLY_DEFINE_FP_DIST(F32DistAvx512, AVX512_TARGET, ReaderF32)
DFLY_DEFINE_FP_DIST(F64DistAvx512, AVX512_TARGET, ReaderF64)
#endif

#undef DFLY_DEFINE_FP_DIST

// Set once by InitNumKong() before any distance is computed.
FpDistFn f32_dist = F32Dist;
FpDistFn f64_dist = F64Dist;

// NumKong's AVX512-BF16 (Genoa) and RVV-BF16 bf16 Euclidean kernels compute a^2 + b^2 - 2ab in
// f32, which cancels to 0 for near-equal vectors, so InitNumKong() picks a kernel that subtracts
// first: our own AVX-512 one, or the best remaining NumKong kernel.
using Bf16L2Fn = float (*)(const void*, const void*, size_t);
NkMetric<nk_bf16_t, nk_f32_t> nk_bf16_l2 = nk_euclidean_bf16;

float Bf16L2Nk(const void* u, const void* v, size_t dims) {
  nk_f32_t d = 0;
  nk_bf16_l2(static_cast<const nk_bf16_t*>(u), static_cast<const nk_bf16_t*>(v), dims, &d);
  return d;
}

#ifdef DFLY_FP_MULTIVERSION
AVX512_TARGET FAST_MATH float Bf16L2Avx512(const void* u, const void* v, size_t dims) {
  return L2Typed<ReaderBF16>(u, v, dims);
}
#endif

Bf16L2Fn bf16_l2 = Bf16L2Nk;

#endif  // WITH_NUMKONG

}  // namespace

float VectorDistance(const void* u, const void* v, size_t dims, VectorSimilarity sim,
                     VectorDataType dt) {
  switch (dt) {
#ifdef WITH_NUMKONG
    case VectorDataType::FLOAT32:
      return f32_dist(u, v, dims, sim);
    case VectorDataType::FLOAT64:
      return f64_dist(u, v, dims, sim);
    case VectorDataType::FLOAT16:
      return NkDist(nk_euclidean_f16, nk_dot_f16, nk_angular_f16, u, v, dims, sim);
    case VectorDataType::BFLOAT16:
      if (sim == VectorSimilarity::L2)
        return bf16_l2(u, v, dims);
      return NkDist(nk_euclidean_bf16, nk_dot_bf16, nk_angular_bf16, u, v, dims, sim);
    case VectorDataType::INT8:
      return NkIntDist(nk_sqeuclidean_i8, nk_dot_i8, nk_angular_i8, u, v, dims, sim);
    case VectorDataType::UINT8:
      return NkIntDist(nk_sqeuclidean_u8, nk_dot_u8, nk_angular_u8, u, v, dims, sim);
#else
    case VectorDataType::FLOAT32:
      return DistByMetric<ReaderF32>(u, v, dims, sim);
    case VectorDataType::FLOAT64:
      return DistByMetric<ReaderF64>(u, v, dims, sim);
    case VectorDataType::FLOAT16:
      return DistByMetric<ReaderF16>(u, v, dims, sim);
    case VectorDataType::BFLOAT16:
      return DistByMetric<ReaderBF16>(u, v, dims, sim);
    case VectorDataType::INT8:
      return DistByMetric<ReaderI8>(u, v, dims, sim);
    case VectorDataType::UINT8:
      return DistByMetric<ReaderU8>(u, v, dims, sim);
#endif
  }
  return 0.0f;
}

std::string_view VectorSimilarityToString(VectorSimilarity sim) {
  switch (sim) {
    case VectorSimilarity::L2:
      return "L2";
    case VectorSimilarity::IP:
      return "IP";
    case VectorSimilarity::COSINE:
      return "COSINE";
  }
  DCHECK(false) << "Unhandled VectorSimilarity enum value: " << static_cast<int>(sim);
  return "L2";
}

std::string_view VectorDataTypeToString(VectorDataType dt) {
  switch (dt) {
    case VectorDataType::FLOAT32:
      return "FLOAT32";
    case VectorDataType::FLOAT64:
      return "FLOAT64";
    case VectorDataType::FLOAT16:
      return "FLOAT16";
    case VectorDataType::BFLOAT16:
      return "BFLOAT16";
    case VectorDataType::INT8:
      return "INT8";
    case VectorDataType::UINT8:
      return "UINT8";
  }
  DCHECK(false) << "Unhandled VectorDataType enum value: " << static_cast<int>(dt);
  return "FLOAT32";
}

std::optional<VectorDataType> ParseVectorDataType(std::string_view name) {
  if (name == "FLOAT32")
    return VectorDataType::FLOAT32;
  if (name == "FLOAT64")
    return VectorDataType::FLOAT64;
  if (name == "FLOAT16")
    return VectorDataType::FLOAT16;
  if (name == "BFLOAT16")
    return VectorDataType::BFLOAT16;
  if (name == "INT8")
    return VectorDataType::INT8;
  if (name == "UINT8")
    return VectorDataType::UINT8;
  return std::nullopt;
}

float DistanceToSimilarity(float distance, VectorSimilarity sim) {
  switch (sim) {
    case VectorSimilarity::L2:
      return 1.0f / (1.0f + distance * distance);
    case VectorSimilarity::IP:
    case VectorSimilarity::COSINE:
      return (2.0f - distance) / 2.0f;
  }
  DCHECK(false) << "Unhandled VectorSimilarity enum value: " << static_cast<int>(sim);
  return 0.0f;
}

void InitNumKong() {
#ifdef WITH_NUMKONG
  // Detects the CPU features and fills NumKong's dispatch table, which is empty until then.
  const nk_capability_t caps = nk_capabilities();

  nk_kernel_punned_t kernel = nullptr;
  nk_capability_t used = 0;
  nk_find_kernel_punned(nk_kernel_euclidean_k, nk_bf16_k,
                        caps & ~(nk_cap_genoa_k | nk_cap_rvvbf16_k), &kernel, &used);
  if (kernel) {
    // NumKong type-erases kernels; go through void (*)() to avoid -Wcast-function-type.
    auto generic = reinterpret_cast<void (*)()>(kernel);
    nk_bf16_l2 = reinterpret_cast<NkMetric<nk_bf16_t, nk_f32_t>>(generic);
  }

#ifdef DFLY_FP_MULTIVERSION
  __builtin_cpu_init();

  // The AVX-512 kernels are also compiled with AVX2 and FMA, so require all of them.
  const bool avx2 = __builtin_cpu_supports("avx2") && __builtin_cpu_supports("fma");
  if (avx2 && __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl") &&
      __builtin_cpu_supports("avx512bw") && __builtin_cpu_supports("avx512dq")) {
    f32_dist = F32DistAvx512;
    f64_dist = F64DistAvx512;
    bf16_l2 = Bf16L2Avx512;
  } else if (avx2) {
    f32_dist = F32DistAvx2;
    f64_dist = F64DistAvx2;
  }
#endif
#endif
}

}  // namespace dfly::search
