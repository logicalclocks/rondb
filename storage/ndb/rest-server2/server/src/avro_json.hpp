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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_AVRO_JSON_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_AVRO_JSON_HPP_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

/*
 * Native Avro binary -> JSON transcoder for complex features.
 *
 * The reference decoder is the Go layer (server/avro: hamba/avro decode into
 * a reflect-built struct, then sonic.Marshal). It costs a cgo call, Go
 * allocations and GC per value. This transcoder walks the Avro bytes once
 * and writes the JSON directly, producing byte-identical output to the Go
 * layer for the subset it accepts:
 *
 *   null, boolean, int, long, float, double, string, bytes, array, map,
 *   record, two-branch unions with exactly one null branch, and the logical
 *   types date, time-millis, time-micros, timestamp-millis, timestamp-micros
 *   and decimal (on bytes).
 *
 * That covers every schema Hopsworks generates for an online feature group
 * (AvroSchemaConstructorController: array, map<string,_>, struct, every Hive
 * primitive, decimal(p,s) as bytes, all wrapped in ["null", X]).
 *
 * For schemas without map or decimal the output is byte-identical to the Go
 * layer. map and decimal are native-only (sameAsGo() is false): the Go layer
 * rejects map schemas, and decodes decimal as plain bytes (base64 of the
 * unscaled value). Here a map is a JSON object (entries in encoded order) and
 * a decimal is an unquoted number with exactly `scale` fraction digits, as
 * rdrs2 writes a top-level DECIMAL column.
 *
 * Anything else is declined, at two levels:
 *   - compile() returns nullptr for a schema with an unsupported construct
 *     (named-type references, enum, fixed, other unions and logical types,
 *     and float or double where the standard library lacks floating-point
 *     std::to_chars, as GCC 10's does); the caller uses the Go layer, so
 *     behaviour is unchanged.
 *   - transcode() returns false for a value it does not reproduce exactly:
 *     malformed or truncated data (Go has its own partial-decode semantics),
 *     over-long varints, non-finite floats and times outside years 0..9999
 *     (Go fails to marshal both), implausibly large arrays or decimals, and
 *     JSON that would grow past an output limit (see transcode()). The
 *     caller then uses the Go layer when sameAsGo(), and fails otherwise.
 */
namespace avrojson {

struct Node;

/* Compile the schema registered for one feature: the one-field record
 * wrapper built by FeatureGroupAvroSchema::getAvroSchema. The transcoder
 * decodes the field's type, matching the Go layer's "discard the top most
 * wrapper". */
std::shared_ptr<const Node> compile(std::string_view recordSchemaJson);

/* False when this build's standard library lacks floating-point
 * std::to_chars (GCC 10): compile() then declines float and double. */
bool nativeFloats();

/* True when the schema's output is defined to match the Go layer, so the Go
 * layer is a valid fallback for a value transcode() declines. */
bool sameAsGo(const Node &schema);

/* Append the JSON for one value to out. On false, out is restored to its
 * size at entry; the caller then uses the Go layer when sameAsGo(), and
 * fails otherwise. *tooLarge (if given) is set when the value was declined
 * because its JSON would exceed 1 MiB plus 64 bytes per byte of Avro (only
 * corrupt data does that, with items that encode to zero bytes): the
 * caller must fail it, not hand it to the Go layer. */
bool transcode(const Node &schema, const std::uint8_t *data, std::size_t len,
               std::vector<char> &out, bool *tooLarge = nullptr);

}  // namespace avrojson

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_AVRO_JSON_HPP_
