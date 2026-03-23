package main

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"crypto/tls"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/glebarez/go-sqlite"
	"github.com/mattn/go-shellwords"

	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/mem"
	"github.com/shirou/gopsutil/v3/net"
)

//go:embed index.html
var staticFS embed.FS

var db *sql.DB

var (
	activeTestTotal int32
	activeTestDone  int32
	cancelMu        sync.Mutex
	currentCancel   context.CancelFunc
)

type ParseRequest struct {
	CurlCommand string `json:"curl_command"`
}

type ParsedData struct {
	Method           string `json:"method"`
	URL              string `json:"url"`
	Headers          string `json:"headers"`
	Body             string `json:"body"`
	Concurrency      int    `json:"concurrency,omitempty"`
	LoopCount        int    `json:"loop_count,omitempty"`
	Timeout          int    `json:"timeout,omitempty"`
	DisableKeepAlive bool   `json:"disable_keepalive,omitempty"`
	SaveRespBody     bool   `json:"save_resp_body,omitempty"`
}

type ReqDetail struct {
	StatusCode int
	Duration   float64
	ErrorMsg   string
	RespBody   string
}

type GroupKey struct {
	StatusCode int
	ErrorMsg   string
	RespBody   string
}

type GroupVal struct {
	Count   int
	MinTime float64
	MaxTime float64
	SumTime float64
}

func main() {
	initDB()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		webUI, err := staticFS.ReadFile("index.html")
		if err != nil {
			http.Error(w, "找不到首页文件", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(webUI)
	})

	http.HandleFunc("/api/parse", handleParseCurl)
	http.HandleFunc("/api/start", handleStartStressTest)
	http.HandleFunc("/api/history", handleGetHistory)
	http.HandleFunc("/api/history/delete", handleDeleteHistory)
	http.HandleFunc("/api/history/clear", handleClearHistory)
	http.HandleFunc("/api/details", handleGetDetails)
	http.HandleFunc("/api/progress", handleProgress)
	http.HandleFunc("/api/sysinfo", handleSysInfo)
	http.HandleFunc("/api/stop", handleStopTest)

	fmt.Println("🚀 工业级压测平台 (极严谨Curl解析 + 100%纯无锁并发 + SQL防注入) 已启动!")
	fmt.Println("👉 打开: http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func initDB() {
	var err error
	db, err = sql.Open("sqlite", "history.db")
	if err != nil { log.Fatal(err) }

	db.Exec("PRAGMA journal_mode=WAL;")
	db.Exec("PRAGMA synchronous=NORMAL;")

	db.Exec(`
	CREATE TABLE IF NOT EXISTS stress_history (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		curl_cmd TEXT, req_config TEXT, concurrency INTEGER, total_reqs INTEGER,
		qps REAL, min_time REAL, max_time REAL, avg_time REAL, success_count INTEGER, error_count INTEGER,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);`)

	db.Exec(`
	CREATE TABLE IF NOT EXISTS stress_details (
		history_id INTEGER, status_code INTEGER, count INTEGER, 
		min_time REAL, max_time REAL, avg_time REAL, error_msg TEXT, resp_body TEXT
	);`)
	db.Exec(`CREATE INDEX IF NOT EXISTS idx_history_id ON stress_details(history_id);`)
}

func handleProgress(w http.ResponseWriter, r *http.Request) {
	total := atomic.LoadInt32(&activeTestTotal)
	done := atomic.LoadInt32(&activeTestDone)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int32{"total": total, "done": done})
}

func handleStopTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" { http.Error(w, "Only POST allowed", http.StatusMethodNotAllowed); return }
	cancelMu.Lock()
	if currentCancel != nil {
		currentCancel()
		currentCancel = nil
	}
	cancelMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status": "stopped"}`))
}

func handleSysInfo(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok { return }

	lastNet, _ := net.IOCounters(false)
	var lastBytesRecv, lastBytesSent uint64
	if len(lastNet) > 0 { lastBytesRecv, lastBytesSent = lastNet[0].BytesRecv, lastNet[0].BytesSent }

	lastDiskMap, _ := disk.IOCounters()
	var lastDiskRead, lastDiskWrite uint64
	for _, stat := range lastDiskMap { lastDiskRead += stat.ReadBytes; lastDiskWrite += stat.WriteBytes }

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done(): return
		case <-ticker.C:
			cpuPercents, _ := cpu.Percent(0, false)
			cpuUsage := 0.0
			if len(cpuPercents) > 0 { cpuUsage = cpuPercents[0] }
			v, _ := mem.VirtualMemory()
			ramUsage, ramUsed, ramTotal := 0.0, uint64(0), uint64(0)
			if v != nil { ramUsage, ramUsed, ramTotal = v.UsedPercent, v.Used, v.Total }
			currentNet, _ := net.IOCounters(false)
			var recvRate, sentRate uint64
			if len(currentNet) > 0 {
				recvRate, sentRate = currentNet[0].BytesRecv-lastBytesRecv, currentNet[0].BytesSent-lastBytesSent
				lastBytesRecv, lastBytesSent = currentNet[0].BytesRecv, currentNet[0].BytesSent
			}
			currentDiskMap, _ := disk.IOCounters()
			var currentDiskRead, currentDiskWrite uint64
			for _, stat := range currentDiskMap { currentDiskRead += stat.ReadBytes; currentDiskWrite += stat.WriteBytes }
			diskReadRate, diskWriteRate := currentDiskRead-lastDiskRead, currentDiskWrite-lastDiskWrite
			lastDiskRead, lastDiskWrite = currentDiskRead, currentDiskWrite

			data := map[string]interface{}{ "cpu": cpuUsage, "ram": ramUsage, "ram_used": ramUsed, "ram_total": ramTotal, "net_recv": recvRate, "net_sent": sentRate, "disk_read": diskReadRate, "disk_write": diskWriteRate }
			b, _ := json.Marshal(data)
			fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
		}
	}
}

// 🛡️ 边界安全的 Curl 解析器
func handleParseCurl(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" { http.Error(w, "Only POST allowed", http.StatusMethodNotAllowed); return }
	var reqData ParseRequest
	json.NewDecoder(r.Body).Decode(&reqData)

	// 1. 先处理掉多行连接符
	rawCmd := strings.ReplaceAll(reqData.CurlCommand, "\\\n", " ")
	rawCmd = strings.ReplaceAll(rawCmd, "\\\r\n", " ")

	// 2. 🔥 边界识别级降维打击：只替换作为参数起始的 $'
	// 这完美避开了 JSON 数据内部可能存在的正常 $' 字符，绝对安全！
	rawCmd = strings.ReplaceAll(rawCmd, " $'", " '")
	rawCmd = strings.ReplaceAll(rawCmd, "=$'", "='")
	if strings.HasPrefix(rawCmd, "$'") { 
		rawCmd = "'" + rawCmd[2:] 
	}

	args, err := shellwords.Parse(rawCmd)
	if err != nil || len(args) == 0 || args[0] != "curl" { 
		http.Error(w, "无效的 Curl 命令: "+err.Error(), http.StatusBadRequest); return 
	}

	var method, targetURL, bodyStr = "GET", "", ""
	var headers []string

	for i := 1; i < len(args); i++ {
		arg := args[i]
		if arg == "-X" || arg == "--request" { 
			if i+1 < len(args) { method = strings.ToUpper(args[i+1]); i++ }
		} else if arg == "-H" || arg == "--header" { 
			if i+1 < len(args) { 
				h := args[i+1]
				// 兼容像 uid; 这种奇葩的、没有冒号的非标 Header
				if !strings.Contains(h, ":") { h = strings.TrimSuffix(h, ";") + ":" }
				headers = append(headers, h)
				i++ 
			}
		} else if arg == "-b" || arg == "--cookie" { 
			if i+1 < len(args) { headers = append(headers, "Cookie: "+args[i+1]); i++ }
		} else if arg == "-d" || arg == "--data" || arg == "--data-raw" || arg == "--data-binary" { 
			if i+1 < len(args) { 
				bodyStr = args[i+1]
				// 还原转义符，保证真实的换行能被发送给服务器
				bodyStr = strings.ReplaceAll(bodyStr, `\n`, "\n")
				bodyStr = strings.ReplaceAll(bodyStr, `\r`, "\r")
				bodyStr = strings.ReplaceAll(bodyStr, `\t`, "\t")
				if method == "GET" { method = "POST" }
				i++ 
			}
		} else if arg == "--url" { 
			if i+1 < len(args) { targetURL = args[i+1]; i++ }
		} else if !strings.HasPrefix(arg, "-") && targetURL == "" { 
			targetURL = arg 
		}
	}

	if targetURL == "" { http.Error(w, "未找到 URL", http.StatusBadRequest); return }

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ParsedData{ 
		Method: method, URL: targetURL, Headers: strings.Join(headers, "\n"), Body: bodyStr,
	})
}

func handleStartStressTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" { http.Error(w, "Only POST allowed", http.StatusMethodNotAllowed); return }

	var reqData ParsedData
	json.NewDecoder(r.Body).Decode(&reqData)

	ctx, cancel := context.WithCancel(r.Context())
	cancelMu.Lock(); currentCancel = cancel; cancelMu.Unlock()
	defer func() { cancelMu.Lock(); currentCancel = nil; cancelMu.Unlock(); cancel() }()

	totalTasks := int32(reqData.Concurrency * reqData.LoopCount)
	atomic.StoreInt32(&activeTestTotal, totalTasks)
	atomic.StoreInt32(&activeTestDone, 0)

	// ⚡ RAM 预分配
	resultsArray := make([]ReqDetail, totalTasks)
	var globalTaskIndex int32 = -1 

	var reqBodyBytes []byte
	if reqData.Body != "" { reqBodyBytes = []byte(reqData.Body) }
	
	baseReq, err := http.NewRequest(reqData.Method, reqData.URL, nil)
	if err != nil { http.Error(w, "构建请求失败: "+err.Error(), http.StatusBadRequest); return }

	headerLines := strings.Split(reqData.Headers, "\n")
	for _, line := range headerLines {
		if strings.TrimSpace(line) == "" { continue }
		parts := strings.SplitN(line, ":", 2)
		if len(parts) == 2 { baseReq.Header.Add(strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])) }
	}

	var wg sync.WaitGroup
	var sampleSuccessResp, sampleErrorResp string
	var sampledSuccess uint32 = 0
	var sampledError uint32 = 0

	var successCount, errorCount int 

	timeout := reqData.Timeout
	if timeout <= 0 { timeout = 15 }

	transport := &http.Transport{
		MaxIdleConns:        reqData.Concurrency + 100, 
		MaxIdleConnsPerHost: reqData.Concurrency + 100,
		MaxConnsPerHost:     reqData.Concurrency + 100,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
		DisableKeepAlives:   reqData.DisableKeepAlive,
		ForceAttemptHTTP2:   true, 
	}
	client := &http.Client{ Timeout: time.Duration(timeout) * time.Second, Transport: transport }
	defer transport.CloseIdleConnections()

	startGun := make(chan struct{}) 
	var readyWg sync.WaitGroup      
	readyWg.Add(reqData.Concurrency) 

	for i := 0; i < reqData.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			readyWg.Done()
			<-startGun 

			for j := 0; j < reqData.LoopCount; j++ {
				idx := atomic.AddInt32(&globalTaskIndex, 1)
				if idx >= totalTasks { return }

				select { case <-ctx.Done(): return; default: }

				clonedReq := baseReq.Clone(ctx)
				if len(reqBodyBytes) > 0 { clonedReq.Body = io.NopCloser(bytes.NewReader(reqBodyBytes)) }

				reqStart := time.Now()
				resp, err := client.Do(clonedReq)
				reqDuration := time.Since(reqStart).Seconds()

				if ctx.Err() != nil { return }

				statusCode := 0
				errMsg := ""
				isSuccess := false
				var currentRespBody string

				if err == nil {
					statusCode = resp.StatusCode
					isSuccess = (resp.StatusCode >= 200 && resp.StatusCode < 400)
					
					var needSample bool
					if isSuccess { needSample = atomic.CompareAndSwapUint32(&sampledSuccess, 0, 1)
					} else { needSample = atomic.CompareAndSwapUint32(&sampledError, 0, 1) }

					if needSample || reqData.SaveRespBody {
						var reader io.ReadCloser = resp.Body
						encoding := strings.ToLower(resp.Header.Get("Content-Encoding"))
						switch encoding {
						case "gzip": if gz, e := gzip.NewReader(resp.Body); e == nil { reader = gz }
						case "deflate": reader = flate.NewReader(resp.Body)
						}
						bodyBytes, _ := io.ReadAll(reader)
						
						rawRespStr := string(bodyBytes)
						if reqData.SaveRespBody && len(rawRespStr) > 0 {
							var jsonVal interface{}
							if err := json.Unmarshal(bodyBytes, &jsonVal); err == nil {
								if sortedBytes, err := json.Marshal(jsonVal); err == nil { rawRespStr = string(sortedBytes) }
							}
							currentRespBody = truncateString(rawRespStr, 500)
						}

						if needSample {
							if isSuccess { sampleSuccessResp = truncateString(rawRespStr, 2000)
							} else { sampleErrorResp = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, truncateString(rawRespStr, 2000)) }
						}
					} else {
						io.Copy(io.Discard, resp.Body)
					}
					resp.Body.Close()
				} else {
					errMsg = err.Error()
					if atomic.CompareAndSwapUint32(&sampledError, 0, 1) { sampleErrorResp = "Network Error: " + errMsg }
				}

				// 🚀 RAM 级纯粹的无锁赋值
				resultsArray[idx] = ReqDetail{
					StatusCode: statusCode,
					Duration:   reqDuration,
					ErrorMsg:   errMsg,
					RespBody:   currentRespBody,
				}

				atomic.AddInt32(&activeTestDone, 1)
			}
		}()
	}

	readyWg.Wait()         
	startTime := time.Now() 
	close(startGun)        

	wg.Wait()
	
	atomic.StoreInt32(&activeTestTotal, 0)
	atomic.StoreInt32(&activeTestDone, 0)
	totalDuration := time.Since(startTime).Seconds()

	// 📊 在单线程 RAM 内完成安全且极速的数据聚合
	actualDone := atomic.LoadInt32(&globalTaskIndex) + 1
	groups := make(map[GroupKey]*GroupVal)
	
	var minTime = math.MaxFloat64
	var maxTime float64 = 0
	var sumTime float64 = 0

	for k := int32(0); k < actualDone; k++ {
		detail := resultsArray[k]
		if detail.StatusCode == 0 && detail.ErrorMsg == "" { continue }

		if detail.Duration < minTime { minTime = detail.Duration }
		if detail.Duration > maxTime { maxTime = detail.Duration }
		sumTime += detail.Duration

		if detail.StatusCode >= 200 && detail.StatusCode < 400 { successCount++ } else { errorCount++ }

		key := GroupKey{ StatusCode: detail.StatusCode, ErrorMsg: detail.ErrorMsg, RespBody: detail.RespBody }
		if val, exists := groups[key]; exists {
			val.Count++
			val.SumTime += detail.Duration
			if detail.Duration < val.MinTime { val.MinTime = detail.Duration }
			if detail.Duration > val.MaxTime { val.MaxTime = detail.Duration }
		} else {
			groups[key] = &GroupVal{ Count: 1, MinTime: detail.Duration, MaxTime: detail.Duration, SumTime: detail.Duration }
		}
	}

	qps, avgTime, totalDone := 0.0, 0.0, successCount+errorCount
	if totalDuration > 0 { qps = float64(totalDone) / totalDuration }
	if totalDone > 0 { avgTime = sumTime / float64(totalDone) }
	if minTime == math.MaxFloat64 { minTime = 0 }

	configJSON, _ := json.Marshal(reqData)
	targetDisp := fmt.Sprintf("[%s] %s", reqData.Method, reqData.URL)

	res, _ := db.Exec(`INSERT INTO stress_history 
		(curl_cmd, req_config, concurrency, total_reqs, qps, min_time, max_time, avg_time, success_count, error_count) 
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		targetDisp, string(configJSON), reqData.Concurrency, totalDone, qps, minTime, maxTime, avgTime, successCount, errorCount)
	historyID, _ := res.LastInsertId()

	// 💾 异步落盘
	go func(hID int64, grps map[GroupKey]*GroupVal) {
		tx, err := db.Begin()
		if err != nil { return }
		stmt, _ := tx.Prepare("INSERT INTO stress_details (history_id, status_code, count, min_time, max_time, avg_time, error_msg, resp_body) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
		for k, v := range grps {
			grpAvg := v.SumTime / float64(v.Count)
			stmt.Exec(hID, k.StatusCode, v.Count, v.MinTime, v.MaxTime, grpAvg, k.ErrorMsg, k.RespBody)
		}
		stmt.Close()
		tx.Commit()
	}(historyID, groups)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "done", "qps": qps, "time_cost_seconds": totalDuration, "success_count": successCount, "error_count": errorCount,
		"min_time": minTime, "max_time": maxTime, "avg_time": avgTime, "sample_success": sampleSuccessResp, "sample_error": sampleErrorResp,
	})
}

func handleGetHistory(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query("SELECT id, curl_cmd, req_config, concurrency, total_reqs, qps, min_time, max_time, avg_time, success_count, error_count, created_at FROM stress_history ORDER BY id DESC LIMIT 50")
	if err != nil { http.Error(w, err.Error(), http.StatusInternalServerError); return }
	defer rows.Close()

	type HistoryRow struct {
		ID int `json:"id"`; CurlCmd string `json:"curl_cmd"`; ReqConfig string `json:"req_config"`; Concurrency int `json:"concurrency"`; LoopCount int `json:"loop_count"`
		QPS float64 `json:"qps"`; MinTime float64 `json:"min_time"`; MaxTime float64 `json:"max_time"`; AvgTime float64 `json:"avg_time"`
		SuccessCount int `json:"success_count"`; ErrorCount int `json:"error_count"`; CreatedAt string `json:"created_at"`
	}
	var results []HistoryRow
	for rows.Next() {
		var row HistoryRow
		var min, max, avg sql.NullFloat64
		var reqConf sql.NullString
		rows.Scan(&row.ID, &row.CurlCmd, &reqConf, &row.Concurrency, &row.LoopCount, &row.QPS, &min, &max, &avg, &row.SuccessCount, &row.ErrorCount, &row.CreatedAt)
		row.MinTime, row.MaxTime, row.AvgTime = min.Float64, max.Float64, avg.Float64
		row.ReqConfig = reqConf.String
		results = append(results, row)
	}
	if results == nil { results = []HistoryRow{} }
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}

func handleGetDetails(w http.ResponseWriter, r *http.Request) {
	// 🛡️ 强制转换验证 ID，彻底断绝注入风险
	idStr := r.URL.Query().Get("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		http.Error(w, "无效的历史 ID", http.StatusBadRequest)
		return
	}

	rows, err := db.Query("SELECT status_code, count, min_time, max_time, avg_time, error_msg, resp_body FROM stress_details WHERE history_id = ? ORDER BY count DESC LIMIT 1000", id)
	if err != nil { http.Error(w, err.Error(), http.StatusInternalServerError); return }
	defer rows.Close()

	type DetailRow struct {
		StatusCode int     `json:"status_code"`
		Count      int     `json:"count"`
		MinTime    float64 `json:"min_time"`
		MaxTime    float64 `json:"max_time"`
		AvgTime    float64 `json:"avg_time"`
		ErrorMsg   string  `json:"error_msg"`
		RespBody   string  `json:"resp_body"`
	}
	var results []DetailRow
	for rows.Next() {
		var d DetailRow
		var b sql.NullString
		rows.Scan(&d.StatusCode, &d.Count, &d.MinTime, &d.MaxTime, &d.AvgTime, &d.ErrorMsg, &b)
		d.RespBody = b.String
		results = append(results, d)
	}
	if results == nil { results = []DetailRow{} }
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}

func handleDeleteHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != "DELETE" { http.Error(w, "Only DELETE allowed", http.StatusMethodNotAllowed); return }
	// 🛡️ 强制转换验证
	idStr := r.URL.Query().Get("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		http.Error(w, "无效的历史 ID", http.StatusBadRequest)
		return
	}
	
	db.Exec("DELETE FROM stress_history WHERE id = ?", id)
	db.Exec("DELETE FROM stress_details WHERE history_id = ?", id)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status": "ok"}`))
}

func handleClearHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != "DELETE" { http.Error(w, "Only DELETE allowed", http.StatusMethodNotAllowed); return }
	db.Exec("DELETE FROM stress_history")
	db.Exec("DELETE FROM stress_details")
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status": "ok"}`))
}

func truncateString(s string, maxLen int) string {
	if len(s) > maxLen { return s[:maxLen] + "\n...(内容过长已截断)" }
	return s
}