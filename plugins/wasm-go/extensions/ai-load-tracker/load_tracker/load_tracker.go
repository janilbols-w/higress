package load_tracker
import (
	"errors"
	"fmt"

	"extensions/ai-load-tracker/utils"	

	"github.com/tidwall/gjson"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/wrapper"
	// "github.com/higress-group/wasm-go/pkg/log"
	// "github.com/tidwall/resp"
	
	// "context"
	// "github.com/redis/go-redis/v9"
)


const (
	RedisKeyFormat = "virtaitech:load_tracker_table:%s:%s"
)

type GlobalLoadTracker struct {
	redisClient wrapper.RedisClient
}

func NewGlobalLoadTracker(json gjson.Result) (GlobalLoadTracker, error){
	lt := GlobalLoadTracker{}
	serviceFQDN := json.Get("serviceFQDN").String()
	servicePort := json.Get("servicePort").Int()
	if serviceFQDN == "" || servicePort == 0 {
		// serviceFQDN := "10.12.10.67"
		// servicePort := "6379"
		// proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker invalid redis service, set with default serviceFQDN: %s, servicePort: %d", serviceFQDN, servicePort)
		proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker invalid redis service")
		return lt, errors.New("invalid redis service config")
	}
	lt.redisClient = wrapper.NewRedisClusterClient(wrapper.FQDNCluster{
		FQDN: serviceFQDN,
		Port: servicePort,
	})
	username := json.Get("username").String()
	password := json.Get("password").String()
	timeout := json.Get("timeout").Int()
	if timeout == 0 {
		timeout = 3000
	}
	// database default is 0
	database := json.Get("database").Int()
	// proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker redis client init, serviceFQDN: %s, servicePort: %d, timeout: %d, database: %d", serviceFQDN, servicePort, timeout, database)
	err := lt.redisClient.Init(username, password, int64(timeout), wrapper.WithDataBase(int(database)))
	if err != nil {
		proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker redis client init, with err=%+v, serviceFQDN: %s, servicePort: %d, timeout: %d, database: %d", err, serviceFQDN, servicePort, timeout, database)
		// proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker redis client init with err=%+v", err)
	}else{
		proxywasm.LogCriticalf("HELLOWORLD::NewGlobalLoadTracker redis client init OKAY!!! serviceFQDN: %s, servicePort: %d, timeout: %d, database: %d", serviceFQDN, servicePort, timeout, database)

	}
	return lt, err
}

func (lt GlobalLoadTracker) HandleHttpRequestHeaders(ctx wrapper.HttpContext) types.Action{
	routeName, _ := utils.GetRouteName()
	clusterName, _ := utils.GetClusterName()
	ctx.SetContext("routeName", routeName)
	ctx.SetContext("clusterName", clusterName)
	// get host info
	hostInfos, err := proxywasm.GetUpstreamHosts()
	if err != nil {
		ctx.SetContext("error", true)
		return types.ActionContinue
	}
	allHostMap := make(map[string]struct{})
	// Only healthy host can be selected
	healthyHostArray := []string{}
	for _, hostInfo := range hostInfos {
		// proxywasm.LogCriticalf("HELLOWORLD::HandleHttpRequestHeaders -- ROUTE(%s)CLUSTER(%s): Get Host\n %s:%s", routeName, clusterName, hostInfo[0], hostInfo[1])
		allHostMap[hostInfo[0]] = struct{}{}
		if gjson.Get(hostInfo[1], "health_status").String() == "Healthy" {
			healthyHostArray = append(healthyHostArray, hostInfo[0])
		}
	}
	if len(healthyHostArray) == 0 {
		ctx.SetContext("error", true)
		return types.ActionContinue
	}
	hkey := fmt.Sprintf(RedisKeyFormat, routeName,clusterName )
	err = lt.redisClient.HIncrBy(hkey, "total", 1, nil)
	err = lt.redisClient.HIncrBy(hkey, "current", 1, nil)

	return types.ActionContinue
}

func (lt GlobalLoadTracker) HandleHttpStreamDone(ctx wrapper.HttpContext){
	routeName, _ := ctx.GetContext("routeName").(string)
	clusterName, _ := ctx.GetContext("clusterName").(string)
	hkey := fmt.Sprintf(RedisKeyFormat, routeName,clusterName)
	err := lt.redisClient.HIncrBy(hkey, "current", -1, nil)
	if err != nil{
		proxywasm.LogCriticalf("HELLOWORLD::HandleHttpStreamDone - HIncrBy err!=nil: %v", err)
	}

} 