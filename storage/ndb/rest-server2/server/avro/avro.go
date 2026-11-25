/*
 * Copyright (c) 2023, 2025, Hopsworks and/or its affiliates.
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

package main

/*
#include <string.h>
#include <stdint.h>
#include "../src/error_strings.h"
*/
import "C"
import (
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/bytedance/sonic"
	"github.com/hamba/avro/v2"
)

var curSchemaID atomic.Int64

// The default MaxSliceAllocSize is the whole heap, so a corrupt array block
// count makes the decoder allocate whatever it says, up to 2^48 bytes: a
// fatal out of memory error, which recover() cannot catch, or hundreds of MB
// per value on every request thread at once. No feature value has a million
// items in one array; the native decoder (src/avro_json.cpp) is the hot path
// and this one only its fallback.
var avroAPI = avro.Config{MaxSliceAllocSize: 1 << 20}.Freeze()

type ComplexFeature struct {
	schemaStr  string
	AvroSchema *avro.Schema
	AvroStruct *reflect.Type
}

// Schemas are registered and unregistered by the metadata cache while
// request threads decode with them, so the map must be safe for concurrent
// use: a plain Go map aborts the whole process ("concurrent map read and map
// write"). Reads dominate, which is what sync.Map is for.
var avroStructs sync.Map // int64 -> *ComplexFeature

//export register_schema
func register_schema(schema string, outSchemaID *C.int64_t) C.ErrorCode {

	avroSchema, err := avro.Parse(string(schema))
	if err != nil {
		return C.ERROR_AVRO_SCHEMA_PARSE_FAIL
	}

	avroStruct, err := ConvertAvroSchemaToStruct(avroSchema)
	if err != nil {
		return C.ERROR_AVRO_STRUCT_CREATION_FAILED
	}

	id := curSchemaID.Add(1)
	avroStructs.Store(id, &ComplexFeature{schemaStr: schema, AvroSchema: &avroSchema, AvroStruct: &avroStruct})
	*outSchemaID = C.int64_t(id)

	return C.NO_ERROR
}

//export unregister_schema
func unregister_schema(schema_id C.int64_t) {
	avroStructs.Delete(int64(schema_id))
}

//export unmarshal_avro
func unmarshal_avro(schema_id C.int64_t, data []byte, outStr **C.char, outLen *C.int32_t) (code C.ErrorCode) {
	// Corrupt data can make the decoder panic (e.g. a huge array block
	// count fails its slice allocation). An unrecovered panic in a cgo
	// export kills rdrs2; fail this value instead.
	defer func() {
		if recover() != nil {
			code = C.ERROR_AVRO_UNMARSHAL_FAILED
		}
	}()

	v, ok := avroStructs.Load(int64(schema_id))
	if !ok {
		return C.ERROR_AVRO_SCHEMA_STRUCT_NOT_FOUND
	}
	cf := v.(*ComplexFeature)

	avroDeserialized := reflect.New(*cf.AvroStruct).Interface()
	err := avroAPI.Unmarshal(*cf.AvroSchema, data, &avroDeserialized)
	if err != nil {
		return C.ERROR_AVRO_UNMARSHAL_FAILED
	}

	// dicsard the top most wrapper
	j := reflect.ValueOf(avroDeserialized).Elem().Field(0).Interface()

	bytes, err := sonic.Marshal(j)
	if err != nil {
		return C.ERROR_AVRO_JSON_CREATION_FAILED
	}

	heapStr := C.malloc(C.size_t(len(bytes)))
	if heapStr == nil {
		fmt.Fprintln(os.Stderr, "Failed to allocate memory\n")
		return C.ERROR_MEMORY_ALLOCATION_FAILURE
	}

	// Copy Go slice to C heap memory
	C.memcpy(heapStr, unsafe.Pointer(&bytes[0]), C.size_t(len(bytes)))

	*outStr = (*C.char)(heapStr)
	*outLen = C.int32_t(len(bytes))

	return C.NO_ERROR
}

func main() {}
