/*
 * Copyright (C) 2023, 2026 Hopsworks AB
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
package api

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// Request
type BatchOpRequest struct {
	Operations *[]BatchSubOp `json:"operations" binding:"required,min=1,max=512,unique,dive"`
	// Without it, REST.UseSingleTransaction of the server applies.
	UseSingleTransaction *bool `json:"useSingleTransaction,omitempty"`
}

type BatchSubOp struct {
	Method      *string     `json:"method"        binding:"required,oneof=POST"`
	RelativeURL *string     `json:"relative-url"  binding:"required,min=1"`
	Body        *PKReadBody `json:"body"          binding:"required"`
}

// Response
type BatchOpResponse interface {
	Init(numSubResponses int)
	CreateNewSubResponse() PKReadResponseWithCode
	AddSubResponse(index int, subResp PKReadResponseWithCode)
	String() string
}

type BatchResponseJSON struct {
	Result *[]*PKReadResponseWithCodeJSON `json:"result" binding:"required"`
}

type BatchResponseGRPC struct {
	Result *[]*PKReadResponseWithCodeGRPC `json:"result" binding:"required"`
}

// TODO: Why not include number of elements here?
func (b *BatchResponseJSON) Init(numSubResponses int) {
	subResponses := make([]*PKReadResponseWithCodeJSON, numSubResponses)
	b.Result = &subResponses
}

func (b *BatchResponseJSON) CreateNewSubResponse() PKReadResponseWithCode {
	subResponse := PKReadResponseWithCodeJSON{}
	subResponse.Init()
	return &subResponse
}

func (b *BatchResponseJSON) AddSubResponse(index int, subResp PKReadResponseWithCode) {
	subRespJson := subResp.(*PKReadResponseWithCodeJSON)
	(*b.Result)[index] = subRespJson
}

func (b *BatchResponseJSON) String() string {
	strBytes, err := json.MarshalIndent(*b, "", "\t")
	if err != nil {
		return fmt.Sprintf("Failed to marshar BatchResponseJSON. Error: %v", err)
	} else {
		return string(strBytes)
	}
}

func (b *BatchResponseGRPC) Init(numSubResponses int) {
	subResponses := make([]*PKReadResponseWithCodeGRPC, numSubResponses)
	b.Result = &subResponses
}

func (b *BatchResponseGRPC) CreateNewSubResponse() PKReadResponseWithCode {
	subResponse := PKReadResponseWithCodeGRPC{}
	subResponse.Init()
	return &subResponse
}

func (b *BatchResponseGRPC) AddSubResponse(index int, subResp PKReadResponseWithCode) {
	subRespGRPC := subResp.(*PKReadResponseWithCodeGRPC)
	(*b.Result)[index] = subRespGRPC
}

func (b *BatchResponseGRPC) String() string {
	var str bytes.Buffer
	str.WriteString("[ ")

	if b.Result != nil {
		for _, value := range *b.Result {
			str.WriteString(fmt.Sprintf("%s, ", value.String()))
		}
	}

	str.WriteString("]")
	return str.String()
}

// data structs for testing
type BatchSubOperationTestInfo struct {
	SubOperation BatchSubOp
	Table        string
	DB           string
	HttpCode     []int // for some operations there are multiple valid return codes
	RespKVs      []interface{}
}

type BatchOperationTestInfo struct {
	Operations     []BatchSubOperationTestInfo
	HttpCode       []int // for some operations there are multiple valid return codes
	ErrMsgContains string
}

// Batch Write Request
type BatchWriteOpRequest struct {
	Operations *[]BatchWriteSubOp `json:"operations" binding:"required,min=1,max=4096,unique,dive"`
	// Without it, REST.UseSingleTransaction of the server applies.
	UseSingleTransaction *bool `json:"useSingleTransaction,omitempty"`
}

type BatchWriteSubOp struct {
	Method      *string      `json:"method"        binding:"required,oneof=POST"`
	RelativeURL *string      `json:"relative-url"  binding:"required,min=1"`
	Body        *PKWriteBody `json:"body"          binding:"required"`
}

// data structs for write testing
type BatchWriteSubOperationTestInfo struct {
	SubOperation BatchWriteSubOp
	Table        string
	DB           string
	HttpCode     []int // for some operations there are multiple valid return codes
}

type BatchWriteOperationTestInfo struct {
	Operations     []BatchWriteSubOperationTestInfo
	HttpCode       []int // for some operations there are multiple valid return codes
	ErrMsgContains string
}

// Batch Delete Request - uses same body structure as read (filters only, no readColumns)
type BatchDeleteOpRequest struct {
	Operations *[]BatchDeleteSubOp `json:"operations" binding:"required,min=1,max=4096,unique,dive"`
	// Without it, REST.UseSingleTransaction of the server applies.
	UseSingleTransaction *bool `json:"useSingleTransaction,omitempty"`
}

type BatchDeleteSubOp struct {
	Method      *string       `json:"method"        binding:"required,oneof=POST"`
	RelativeURL *string       `json:"relative-url"  binding:"required,min=1"`
	Body        *PKDeleteBody `json:"body"          binding:"required"`
}

type PKDeleteBody struct {
	Filters     *[]Filter `json:"filters"      form:"filters"      binding:"required,min=1,max=4096,dive"`
	OperationID *string   `json:"operationId"  form:"operation-id" binding:"omitempty"`
}

// data structs for delete testing
type BatchDeleteSubOperationTestInfo struct {
	SubOperation BatchDeleteSubOp
	Table        string
	DB           string
	HttpCode     []int // for some operations there are multiple valid return codes
}

type BatchDeleteOperationTestInfo struct {
	Operations     []BatchDeleteSubOperationTestInfo
	HttpCode       []int // for some operations there are multiple valid return codes
	ErrMsgContains string
}
