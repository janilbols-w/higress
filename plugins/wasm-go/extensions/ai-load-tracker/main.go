// Copyright (c) 2022 Alibaba Group Holding Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"net/http"
	"fmt"
	// "strings"
	// "strconv"

	"extensions/ai-load-tracker/utils"
	"extensions/ai-load-tracker/load_tracker"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/log"
	"github.com/higress-group/wasm-go/pkg/wrapper"
	"github.com/tidwall/gjson"
)

func main() {}

func init() {
	wrapper.SetCtx(
		"ai-load-tracker",
		wrapper.ParseConfig(parseConfig),
		wrapper.ProcessRequestHeadersBy(onHttpRequestHeaders),
		wrapper.ProcessRequestBodyBy(onHttpRequestBody),
		wrapper.ProcessResponseHeadersBy(onHttpResponseHeaders),
		wrapper.ProcessStreamingResponseBodyBy(onStreamingResponseBody),
		wrapper.ProcessStreamDone(onHttpStreamDone),
	)
}


type LoadTracker interface {
	HandleHttpRequestHeaders(ctx wrapper.HttpContext) types.Action
	HandleHttpStreamDone(ctx wrapper.HttpContext)
}

type Config struct {
	lt LoadTracker
}

const (
	CHUNK_COUNT_KEY = "chunk_count"
	STREAM_CONTEXT_KEY = "stream_context"
)

func parseConfig(json gjson.Result, config *Config) error{
	var err error
	config.lt, err = load_tracker.NewGlobalLoadTracker(json.Get("lt_config"))
	return err
}

func onHttpRequestHeaders(ctx wrapper.HttpContext, config Config, log log.Log) types.Action {
	// err := proxywasm.AddHttpRequestHeader("hello", "world from wuichak")
	// if err != nil {
	// 	log.Critical("failed to set request header")
	// }
	// proxywasm.SendHttpResponseWithDetail(http.StatusOK, "ai-load-tracker, request header with return from wuichak?\n", nil, []byte("hello world, what is this?"), -1)
	log.Critical("HELLOWORLD::onHttpRequestHeaders is triggered")
	ctx.SetContext(CHUNK_COUNT_KEY, 0)
	return config.lt.HandleHttpRequestHeaders(ctx)
}

func onHttpRequestBody(ctx wrapper.HttpContext, config Config, body []byte, log log.Log) types.Action {
	// bodyJson := gjson.ParseBytes(body)
	// stream := false
	// if bodyJson.Get("stream").Bool() {
	// 	stream = true
	// }
	// ctx.SetContext(STREAM_CONTEXT_KEY, stream)
	return types.ActionContinue
}

func onHttpResponseHeaders(ctx wrapper.HttpContext, config Config, log log.Log) types.Action {
	// log.Critical("HELLOWORLD::onHttpResponseHeaders is triggered")
	err := proxywasm.AddHttpResponseHeader("header-from-wuichak", generateMetricName())
	if err != nil {
		proxywasm.SendHttpResponseWithDetail(
			http.StatusOK, 
			"ai-load-tracker, this is wuichak speaking", 
			nil, []byte("[onHttpResponseHeaders] failed to set response header"), 
			-1)
		log.Critical("HELLOWORLD::onHttpResponseHeaders failed to set response header")
	}else{
		// log.Critical("HELLOWORLD::onHttpResponseHeaders add header success")
	}
	return types.ActionContinue
}

func generateMetricName() string {
	route, _ := utils.GetRouteName()
	cluster, _ := utils.GetClusterName()
	consumer, _ := utils.GetConsumer()
	// log.Criticalf("HELLOWORLD::generateMetricName route=%s", route)
	// log.Criticalf("HELLOWORLD::generateMetricName cluster=%s", cluster)
	// log.Criticalf("HELLOWORLD::generateMetricName consumer=%s", consumer)
	return fmt.Sprintf("route.%s.upstream.%s.consumer.%s", route, cluster, consumer)
}

func onStreamingResponseBody(ctx wrapper.HttpContext, config Config, chunk []byte, isLastChunk bool, log log.Log) []byte {
	count := ctx.GetContext(CHUNK_COUNT_KEY).(int)
	count += 1
	ctx.SetContext(CHUNK_COUNT_KEY, count)
	if isLastChunk{
		ret := fmt.Sprintf("HELLOWORLD::onStreamingResponseBody LAST chunk, with chunk_count=%d, stream=%v", count, ctx.GetContext(STREAM_CONTEXT_KEY))
		log.Critical(ret)
		// return []byte(ret)
		return chunk
	}else{
		// ret := fmt.Sprintf("HELLOWORLD::onStreamingResponseBody UNFINISHED, with chunk_count=%d, stream=%v", count, ctx.GetContext(STREAM_CONTEXT_KEY))
		// log.Critical(ret)
		return chunk
	}
}

func onHttpStreamDone(ctx wrapper.HttpContext, config Config) {
	count := ctx.GetContext(CHUNK_COUNT_KEY).(int)
	ret := fmt.Sprintf("HELLOWORLD::onHttpStreamDone -> detect STREAM DONE! with chunk_count=%d, stream=%v", count, ctx.GetContext(STREAM_CONTEXT_KEY))
	proxywasm.LogCritical(ret)
	config.lt.HandleHttpStreamDone(ctx)
}
