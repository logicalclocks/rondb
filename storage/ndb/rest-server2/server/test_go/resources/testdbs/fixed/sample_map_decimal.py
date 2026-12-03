#!/usr/bin/env python3
# Copyright (c) 2026, Hopsworks and/or its affiliates.
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU General Public License
# as published by the Free Software Foundation; either version 2
# of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
# USA.
"""
Rows of the feature group fsdb002.sample_map_decimal_1: map and decimal
features, the two Avro types only the native decoder of rdrs2 reads.

The Avro schema is the one Hopsworks builds for these Hive types
(AvroSchemaConstructorController.toAvro: every level ["null", X], structs
as records S_<name> in namespace <parent>.<name>, decimal(p,s) on bytes).
The values are encoded by the Apache Avro Python library, and the expected
JSON is written from the Python values, decimals with exactly `scale`
digits as rdrs2 writes a DECIMAL column. So none of it comes from rdrs2.

Usage: sample_map_decimal.py sql|schema|go
  sql     the CREATE TABLE and INSERTs for FSDB002.sql
  schema  the Avro schema for the `schemas` row in hopsworks_data.sql
  go      the expected features for map_decimal_test.go
Needs: avro (Apache).
"""

import decimal
import io
import json
import sys
from decimal import Decimal as D

import avro.io
import avro.schema

NS = "fsdb002_featurestore"

# (feature, Hive type), in feature view order after the primary key `id`.
FEATURES = [
    ("counts", "map<string,bigint>"),
    ("prices", "array<decimal(10,2)>"),
    ("rates", "map<string,decimal(12,4)>"),
    ("purchase", "struct<total:decimal(18,3),attrs:map<string,string>,"
                 "lines:array<struct<sku:string,qty:int>>>"),
    ("tags", "map<string,array<string>>"),
    ("big", "array<decimal(38,10)>"),
]

decimal.getcontext().prec = 100


def nullable(t):
    return ["null", t]


def dec(p, s):
    return {"type": "bytes", "logicalType": "decimal",
            "precision": p, "scale": s}


S_LINES = {"type": "record", "name": "S_lines",
           "namespace": NS + ".purchase", "fields": [
               {"name": "sku", "type": nullable("string")},
               {"name": "qty", "type": nullable("int")}]}
S_PURCHASE = {"type": "record", "name": "S_purchase", "namespace": NS,
              "fields": [
                  {"name": "total", "type": nullable(dec(18, 3))},
                  {"name": "attrs", "type": nullable(
                      {"type": "map", "values": nullable("string")})},
                  {"name": "lines", "type": nullable(
                      {"type": "array", "items": nullable(S_LINES)})}]}
AVRO = {
    "counts": {"type": "map", "values": nullable("long")},
    "prices": {"type": "array", "items": nullable(dec(10, 2))},
    "rates": {"type": "map", "values": nullable(dec(12, 4))},
    "purchase": S_PURCHASE,
    "tags": {"type": "map", "values": nullable(
        {"type": "array", "items": nullable("string")})},
    "big": {"type": "array", "items": nullable(dec(38, 10))},
}
SCALE = {"prices": 2, "rates": 4, "total": 3, "big": 10}

SCHEMA = {"type": "record", "name": "sample_map_decimal_1", "namespace": NS,
          "fields": [{"name": "id", "type": nullable("long")}] +
                    [{"name": f, "type": nullable(AVRO[f])}
                     for f, _ in FEATURES]}

# id -> {feature: value}; a missing feature is a NULL column.
ROWS = {
    1: {  # typical values
        "counts": {"clicks": 12, "views": 3400},
        "prices": [D("19.99"), D("5.00"), D("0.01")],
        "rates": {"usd": D("1.0000"), "eur": D("0.9231")},
        "purchase": {"total": D("123.450"), "attrs": {"channel": "web"},
                     "lines": [{"sku": "A-1", "qty": 2},
                               {"sku": "B-7", "qty": 1}]},
        "tags": {"color": ["red", "blue"], "size": ["M"]},
        "big": [D("1234567890123456789012345678.0123456789")],
    },
    2: {  # negatives, zeros and the int64 limits
        "counts": {"refunds": -5, "min": -9223372036854775808,
                   "max": 9223372036854775807},
        "prices": [D("-19.99"), D("0.00"), D("-0.50")],
        "rates": {"chf": D("-0.0001")},
        "purchase": {"total": D("-0.005"), "attrs": {}, "lines": []},
        "tags": {"none": []},
        "big": [D("-9999999999999999999999999999.9999999999"),
                D("0.0000000000")],
    },
    3: {  # empty containers, NULL struct fields
        "counts": {}, "prices": [], "rates": {},
        "purchase": {"total": None, "attrs": None, "lines": None},
        "tags": {}, "big": [],
    },
    4: {},  # every feature NULL
    5: {  # NULL values inside the containers
        "counts": {"a": None, "b": 1},
        "prices": [None, D("1.10")],
        "rates": {"x": None},
        "purchase": {"total": D("999999999999999.999"),
                     "attrs": {"k": None},
                     "lines": [None, {"sku": None, "qty": None}]},
        "tags": {"t": None, "u": [None, "v"]},
        "big": [None],
    },
    6: {  # keys and strings that need escaping, the decimal limits
        "counts": {"é": 1, "a\"b": 2, "tab\there": 3, "漢字": 4, "": 5},
        "prices": [D("99999999.99"), D("-99999999.99")],
        "rates": {"😀": D("12345678.9012")},
        "purchase": {"total": D("1.000"),
                     "attrs": {"quote\"": "line\nbreak"},
                     "lines": [{"sku": "é", "qty": -2147483648}]},
        "tags": {"k": ["a", "b", "c"]},
        "big": [D("0.0000000001"),
                D("1000000000000000000000000000.0000000000")],
    },
}


def encode(feature, value):
    schema = avro.schema.parse(json.dumps(nullable(AVRO[feature])))
    out = io.BytesIO()
    avro.io.DatumWriter(schema).write(value, avro.io.BinaryEncoder(out))
    return out.getvalue()


def decimal_text(v, scale):
    unscaled = int(v.scaleb(scale))
    assert D(unscaled).scaleb(-scale) == v, v
    mag = str(abs(unscaled)).rjust(scale + 1, "0")
    text = ("-" if unscaled < 0 else "") + mag[:len(mag) - scale]
    return text + ("." + mag[len(mag) - scale:] if scale else "")


def to_json(v, scale=None):
    if v is None:
        return "null"
    if isinstance(v, D):
        return decimal_text(v, scale)
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, list):
        return "[" + ",".join(to_json(x, scale) for x in v) + "]"
    assert isinstance(v, dict)
    return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" +
                          to_json(x, SCALE.get(k, scale))
                          for k, x in v.items()) + "}"


def main(what):
    if what == "schema":
        print(json.dumps(SCHEMA, separators=(",", ":")))
    elif what == "sql":
        cols = ",\n".join("  `%s` varbinary(1000) DEFAULT NULL" % f
                          for f, _ in FEATURES)
        print("CREATE TABLE `sample_map_decimal_1` (\n"
              "  `id` bigint NOT NULL,\n%s,\n  PRIMARY KEY (`id`)\n"
              ") ENGINE=ndbcluster;\n" % cols)
        for rid, row in ROWS.items():
            vals = [str(rid)] + [
                "0x" + encode(f, row[f]).hex().upper() if f in row
                else "NULL" for f, _ in FEATURES]
            print("INSERT INTO `sample_map_decimal_1` VALUES (%s);"
                  % ",".join(vals))
    elif what == "go":
        for rid, row in ROWS.items():
            feats = [to_json(row.get(f), SCALE.get(f)) for f, _ in FEATURES]
            print("\t%d: {%s}," % (rid, ", ".join(
                "`" + s + "`" for s in feats)))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "")
