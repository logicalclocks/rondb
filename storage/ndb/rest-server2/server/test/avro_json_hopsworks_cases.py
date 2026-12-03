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
Test cases for the native Avro -> JSON transcoder (src/avro_json.cpp), built
independently of it:

  * schemas the way Hopsworks builds them for an online feature group
    (hopsworks AvroSchemaConstructorController.toAvro): array<T>,
    map<string,T>, struct<..> nested at random over every Hive primitive
    (tinyint/smallint/int, bigint, boolean, float, double, string, binary,
    date, timestamp, decimal(p,s)), every level wrapped in ["null", X];
  * values encoded by the Apache Avro Python library;
  * the expected JSON written from the Python values: Go encoding/json
    formatting for numbers and times (what the Go layer returns), decimals
    as rdrs2 writes a DECIMAL column, maps as objects in encoded order.

Every primitive is first placed in each container (array, map, struct, and
an array of structs of maps), so all of them are covered whatever the seed;
<count> random nested schemas follow.

Output: one JSON object per line, {"schema", "hex", "expected"}.
Usage: avro_json_hopsworks_cases.py <count> <seed> > cases.jsonl
Needs: avro (Apache), numpy.

The test reads avro_json_hopsworks_cases.jsonl next to this script, made by
    avro_json_hopsworks_cases.py 120 1165 > avro_json_hopsworks_cases.jsonl
"""

import base64
import datetime
import decimal
import io
import json
import random
import sys

import avro.io
import avro.schema
import numpy as np

decimal.getcontext().prec = 100
UTC = datetime.timezone.utc
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=UTC)

PRIMITIVES = ["tinyint", "smallint", "int", "bigint", "boolean", "float",
              "double", "string", "binary", "date", "timestamp", "decimal"]


class Gen:
    def __init__(self, rnd):
        self.r = rnd
        self.names = 0

    def fresh(self):
        self.names += 1
        return f"f{self.names}"

    # ---- Hive types --------------------------------------------------------
    def hive_type(self, depth, top=False):
        r = self.r
        if top or (depth < 4 and r.random() < 0.35):
            kind = r.choice(["array", "map", "struct"])
            if kind == "array":
                return ("array", self.hive_type(depth + 1))
            if kind == "map":
                return ("map", self.hive_type(depth + 1))
            return ("struct", [(self.fresh(), self.hive_type(depth + 1))
                               for _ in range(r.randint(1, 4))])
        p = r.choice(PRIMITIVES)
        if p == "decimal":
            prec = r.choice([1, 2, 5, 10, 18, 19, 20, 30, 38, r.randint(1, 38)])
            return ("decimal", prec, r.randint(0, prec))
        return (p,)

    # ---- AvroSchemaConstructorController.toAvro ----------------------------
    def avro(self, name, t, ns):
        k = t[0]
        if k == "array":
            s = {"type": "array", "items": self.avro(name, t[1], ns)}
        elif k == "map":
            s = {"type": "map", "values": self.avro(name, t[1], ns)}
        elif k == "struct":
            s = {"type": "record", "name": "S_" + name, "namespace": ns,
                 "fields": [{"name": fn, "type": self.avro(fn, ft, ns + "." + name)}
                            for fn, ft in t[1]]}
        elif k in ("tinyint", "smallint", "int"):
            s = "int"
        elif k == "bigint":
            s = "long"
        elif k == "binary":
            s = "bytes"
        elif k == "date":
            s = {"type": "int", "logicalType": "date"}
        elif k == "timestamp":
            s = {"type": "long", "logicalType": "timestamp-micros"}
        elif k == "decimal":
            s = {"type": "bytes", "logicalType": "decimal",
                 "precision": t[1], "scale": t[2]}
        else:
            s = k  # boolean, float, double, string
        return ["null", s]

    # ---- values and their expected JSON ------------------------------------
    def value(self, t):
        """Returns (python datum, expected JSON text)."""
        r = self.r
        if r.random() < 0.15:
            return None, "null"
        k = t[0]
        if k == "array":
            items = [self.value(t[1]) for _ in range(self.length())]
            return [d for d, _ in items], "[" + ",".join(j for _, j in items) + "]"
        if k == "map":
            n = self.length()
            keys = []
            while len(keys) < n:
                key = self.string()
                if key not in keys:
                    keys.append(key)
            vals = [self.value(t[1]) for _ in keys]
            datum = {key: d for key, (d, _) in zip(keys, vals)}
            return datum, "{" + ",".join(go_string(key) + ":" + j
                                         for key, (_, j) in zip(keys, vals)) + "}"
        if k == "struct":
            fields = [(fn, self.value(ft)) for fn, ft in t[1]]
            return ({fn: d for fn, (d, _) in fields},
                    "{" + ",".join(f'"{fn}":{j}' for fn, (_, j) in fields) + "}")
        if k in ("tinyint", "smallint", "int", "bigint"):
            bits = {"tinyint": 8, "smallint": 16, "int": 32, "bigint": 64}[k]
            lo, hi = -(1 << (bits - 1)), (1 << (bits - 1)) - 1
            v = r.choice([lo, hi, 0, -1, 1, r.randint(lo, hi), r.randint(-1000, 1000)])
            return v, str(v)
        if k == "boolean":
            v = r.random() < 0.5
            return v, "true" if v else "false"
        if k == "float":
            while True:
                f = np.frombuffer(r.getrandbits(32).to_bytes(4, "little"),
                                  dtype=np.float32)[0]
                if r.random() < 0.3:
                    f = np.float32(r.choice([0.0, -0.0, 1.0, 0.1, 1e-6, 1e21,
                                             9.999999e-7, 3.4028235e38, 1e-45]))
                if np.isfinite(f):
                    return float(f), go_float(f, 32)
        if k == "double":
            while True:
                d = np.frombuffer(r.getrandbits(64).to_bytes(8, "little"),
                                  dtype=np.float64)[0]
                if r.random() < 0.3:
                    d = np.float64(r.choice([0.0, -0.0, 1.0, 0.1, 1e-6, 1e21, 1e20,
                                             123456.789, 5e-324, 1.7976931348623157e308]))
                if np.isfinite(d):
                    return float(d), go_float(d, 64)
        if k == "string":
            s = self.string()
            return s, go_string(s)
        if k == "binary":
            b = bytes(r.getrandbits(8) for _ in range(r.randint(0, 40)))
            return b, '"' + base64.b64encode(b).decode() + '"'
        if k == "date":
            d = datetime.date(1, 1, 1) + datetime.timedelta(
                days=r.choice([0, 719162, 3652058, r.randint(0, 3652058)]))
            return d, f'"{d.isoformat()}T00:00:00Z"'
        if k == "timestamp":
            micros = r.choice([0, -1, 1, 253402300799999999, -62135596800000000,
                               r.randint(-62135596800000000, 253402300799999999),
                               r.randint(0, 2000000000) * 1000000 + r.randint(0, 999999)])
            ts = EPOCH + datetime.timedelta(microseconds=micros)
            text = f"{ts.year:04d}" + ts.strftime("-%m-%dT%H:%M:%S")
            if ts.microsecond:
                text += ("." + f"{ts.microsecond:06d}").rstrip("0")
            return ts, f'"{text}Z"'
        if k == "decimal":
            prec, scale = t[1], t[2]
            top = 10 ** prec - 1
            unscaled = r.choice([0, top, -top, 1, -1,
                                 r.randint(-top, top),
                                 r.randint(-10 ** r.randint(0, prec), 10 ** r.randint(0, prec))])
            unscaled = max(-top, min(top, unscaled))
            v = decimal.Decimal(unscaled).scaleb(-scale)
            mag = str(abs(unscaled)).rjust(scale + 1, "0")
            text = ("-" if unscaled < 0 else "") + mag[:len(mag) - scale]
            if scale:
                text += "." + mag[len(mag) - scale:]
            return v, text
        raise AssertionError(k)

    def length(self):
        return self.r.choice([0, 1, 2, 3, self.r.randint(0, 20)])

    def string(self):
        r = self.r
        alphabet = ['a', 'Z', '0', ' ', '"', '\\', '/', '\t', '\n', '\r', '\x00',
                    '\x01', '\x08', '\x0c', '\x1f', '\x7f', 'é', 'ß', '€', '漢',
                    ' ', '\U0001F600', '<', '>', '&']
        return "".join(r.choice(alphabet) for _ in range(r.randint(0, 12)))


def go_string(s):
    """sonic's quoting: \\u00XX for control bytes except \\t \\n \\r."""
    out = ['"']
    for ch in s:
        o = ord(ch)
        if ch == '"':
            out.append('\\"')
        elif ch == '\\':
            out.append('\\\\')
        elif ch == '\t':
            out.append('\\t')
        elif ch == '\n':
            out.append('\\n')
        elif ch == '\r':
            out.append('\\r')
        elif o < 0x20:
            out.append(f"\\u{o:04x}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def go_float(f, bits):
    """Go encoding/json: shortest digits for the width, 'f' notation unless
    |x| < 1e-6 or |x| >= 1e21, e-07 shortened to e-7."""
    ftype = np.float32 if bits == 32 else np.float64
    f = ftype(f)
    sign = "-" if np.signbit(f) else ""
    a = abs(f)
    if a == 0:
        return sign + "0"
    shortest = (repr(float(a)) if bits == 64
                else np.format_float_scientific(a, unique=True))
    _, digits, exp = decimal.Decimal(shortest).normalize().as_tuple()
    ds = "".join(map(str, digits))
    point = len(ds) + exp  # value = 0.ds * 10^point
    sci = a < ftype(1e-6) or a >= ftype(1e21)
    if sci:
        e = point - 1
        mant = ds[0] + ("." + ds[1:] if len(ds) > 1 else "")
        if e < 0:
            es = f"e-{-e:02d}"
            if -e < 10:
                es = f"e-{-e}"
        else:
            es = f"e+{e:02d}"
        return sign + mant + es
    if point <= 0:
        return sign + "0." + "0" * (-point) + ds
    if point >= len(ds):
        return sign + ds + "0" * (point - len(ds))
    return sign + ds[:point] + "." + ds[point:]


def systematic(g):
    """Every primitive in every container, and decimal at its extremes."""
    prims = [(p,) for p in PRIMITIVES if p != "decimal"]
    prims += [("decimal", 1, 0), ("decimal", 1, 1), ("decimal", 10, 2),
              ("decimal", 18, 18), ("decimal", 19, 4), ("decimal", 38, 0),
              ("decimal", 38, 38), ("decimal", 38, 10)]
    for p in prims:
        yield ("array", p)
        yield ("map", p)
        yield ("struct", [("a", p), ("b", ("array", p))])
        yield ("array", ("struct", [("m", ("map", p))]))


def main():
    count, seed = int(sys.argv[1]), int(sys.argv[2])
    rnd = random.Random(seed)
    g = Gen(rnd)
    types = list(systematic(g))
    for i in range(count):
        g.names = 0
        types.append(g.hive_type(0, top=True))
    for t in types:
        g.names = 0
        field = {"name": "feat", "type": g.avro("feat", t, "fs_featurestore.db")}
        wrapper = {"type": "record", "name": "fg_1", "namespace": "fs_featurestore.db",
                   "fields": [field]}
        schema = avro.schema.parse(json.dumps(field["type"]))
        for _ in range(rnd.randint(1, 8)):
            datum, expected = g.value(t)
            buf = io.BytesIO()
            avro.io.DatumWriter(schema).write(datum, avro.io.BinaryEncoder(buf))
            data = buf.getvalue()
            # The library must read back what it wrote (sanity of the datum).
            back = avro.io.DatumReader(schema).read(
                avro.io.BinaryDecoder(io.BytesIO(data)))
            assert back == datum or (isinstance(datum, float) and datum != datum), \
                (datum, back)
            print(json.dumps({"schema": json.dumps(wrapper, separators=(",", ":")),
                              "hex": data.hex(), "expected": expected},
                             ensure_ascii=False))


if __name__ == "__main__":
    main()
