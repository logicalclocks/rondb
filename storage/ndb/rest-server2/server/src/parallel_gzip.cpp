/*
 * Copyright (c) 2026, Hopsworks and/or its affiliates.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

#include "parallel_gzip.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

#include <zlib.h>

#include "config_structs.hpp"
#include "parallel_for.hpp"

namespace rdrs_gzip {

namespace {

/* A chunk smaller than this compresses worse (each chunk starts without
 * history) and does not pay for waking a helper. */
constexpr std::size_t kMinChunk = 128 * 1024;

struct Chunk {
  std::string data;  // raw deflate
  uLong crc = 0;
  std::size_t len = 0;
  bool ok = false;
};

void deflate_chunk(const char *src, std::size_t len, bool last, int level,
                   Chunk &chunk) {
  z_stream s{};
  if (deflateInit2(&s, level, Z_DEFLATED, -15 /* raw */, 8,
                   Z_DEFAULT_STRATEGY) != Z_OK) {
    return;
  }
  /* deflateBound covers Z_FINISH; a sync flush adds at most 5 bytes. */
  chunk.data.resize(deflateBound(&s, len) + 16);
  s.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(src));
  s.avail_in = static_cast<uInt>(len);
  s.next_out = reinterpret_cast<Bytef *>(chunk.data.data());
  s.avail_out = static_cast<uInt>(chunk.data.size());
  /* A sync flush ends the chunk on a byte boundary with the deflate stream
   * still open, so the next chunk's blocks can follow it; the last chunk
   * finishes the stream. */
  const int ret = deflate(&s, last ? Z_FINISH : Z_SYNC_FLUSH);
  const bool done = last ? ret == Z_STREAM_END
                         : (ret == Z_OK && s.avail_in == 0 && s.avail_out > 0);
  chunk.data.resize(chunk.data.size() - s.avail_out);
  deflateEnd(&s);
  if (!done) return;
  chunk.crc = crc32(0L, reinterpret_cast<const Bytef *>(src),
                    static_cast<uInt>(len));
  chunk.len = len;
  chunk.ok = true;
}

void put_le32(std::string &out, std::uint32_t v) {
  for (int i = 0; i < 4; i++) {
    out.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
}

}  // namespace

bool compress(std::string_view in, int level, std::string &out) {
  const std::size_t participants = rdrs_parallel::helpers() + 1;
  /* About four chunks per participating thread, for balance. */
  const std::size_t chunk_size = std::max<std::size_t>(
      kMinChunk, (in.size() + 4 * participants - 1) / (4 * participants));
  const std::size_t n_chunks =
      std::max<std::size_t>(1, (in.size() + chunk_size - 1) / chunk_size);
  std::vector<Chunk> chunks(n_chunks);
  rdrs_parallel::parallel_for(
      n_chunks, 1,
      [&](std::size_t b, std::size_t e) {
        for (std::size_t i = b; i < e; i++) {
          const std::size_t off = i * chunk_size;
          const std::size_t len = std::min(chunk_size, in.size() - off);
          deflate_chunk(in.data() + off, len, i + 1 == n_chunks, level,
                        chunks[i]);
        }
      },
      n_chunks - 1);

  std::size_t total = 10 + 8;
  for (const Chunk &c : chunks) {
    if (!c.ok) return false;
    total += c.data.size();
  }
  out.clear();
  out.reserve(total);
  /* gzip header: magic, deflate, no flags, no mtime, XFL 4 (fastest),
   * OS unknown. */
  static const char header[10] = {'\x1f', '\x8b', 8, 0, 0, 0, 0, 0, 4,
                                  '\xff'};
  out.append(header, sizeof(header));
  uLong crc = crc32(0L, Z_NULL, 0);
  for (const Chunk &c : chunks) {
    out.append(c.data);
    crc = crc32_combine(crc, c.crc, static_cast<z_off_t>(c.len));
  }
  put_le32(out, static_cast<std::uint32_t>(crc));
  put_le32(out, static_cast<std::uint32_t>(in.size()));  // ISIZE: mod 2^32
  return true;
}

bool maybe_compress(const drogon::HttpRequestPtr &req,
                    const drogon::HttpResponsePtr &resp,
                    std::string &body) {
  const std::size_t min_bytes = globalConfigs.rest.parallelGzipMinBytes;
  if (min_bytes == 0 || body.size() < min_bytes) return false;
  if (req->getHeader("accept-encoding").find("gzip") == std::string::npos) {
    return false;
  }
  std::string gz;
  if (!compress(body, Z_BEST_SPEED, gz) || gz.size() >= body.size()) {
    return false;
  }
  body.swap(gz);
  /* drogon does not compress a response that has a Content-Encoding. */
  resp->addHeader("Content-Encoding", "gzip");
  resp->addHeader("Vary", "Accept-Encoding");
  return true;
}

}  // namespace rdrs_gzip
