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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_GZIP_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_GZIP_HPP_

#include <cstddef>
#include <string>
#include <string_view>

#include <drogon/HttpRequest.h>
#include <drogon/HttpResponse.h>

namespace rdrs_gzip {

/*
 * Compress `in` into `out` as one gzip member, the chunks deflated in
 * parallel on the decode helpers (as pigz does): each chunk is raw
 * deflate flushed to a byte boundary, the chunk CRCs are combined, and
 * one gzip header and trailer wrap them. Any gzip decoder reads it.
 * Returns false if zlib fails; `out` is then unusable.
 */
bool compress(std::string_view in, int level, std::string &out);

/*
 * If REST.ParallelGzipMinBytes is set, the client accepts gzip and
 * `body` is at least that long, compress it and mark the response
 * Content-Encoding: gzip (drogon then sends it as is). Otherwise, or if
 * compression fails, leave `body` for drogon. Returns true if compressed.
 */
bool maybe_compress(const drogon::HttpRequestPtr &req,
                    const drogon::HttpResponsePtr &resp,
                    std::string &body);

}  // namespace rdrs_gzip

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_GZIP_HPP_
