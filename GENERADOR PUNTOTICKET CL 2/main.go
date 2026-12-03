package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	crand "crypto/rand"
	"embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/launcher"
	"github.com/go-rod/rod/lib/launcher/flags"
	"github.com/go-rod/rod/lib/proto"
)

//go:embed web/index.html
var indexHTML string

//go:embed web/share.html
var shareHTML string

// ignore unused embed import
var _ embed.FS

// ═══════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════

type Settings struct {
	CaptchaProvider  string   `json:"captcha_provider"`
	CapSolverApiKey  string   `json:"capsolver_api_key"`
	CapMonsterApiKey string   `json:"capMonster_api_key"`
	WebhookURL       string   `json:"webhook_url"`
	LogMode          bool     `json:"log_mode"`
	QueueURL         string   `json:"queue_url"`
	LayoutName       string   `json:"layout_name"`
	LayoutVersion    string   `json:"layout_version"`
	QueueKey         string   `json:"queueKey"`
	Challenges       []string `json:"challenges"`
	StartTime        *string  `json:"startTime"`
	QueueFilter      *int     `json:"queueFilter"`
	TaskCount        int      `json:"taskCount"`
	EventId          string   `json:"eventId"`
	ThumbnailURL     string   `json:"thumbnail_url"`
	Param            string   `json:"param"`
	ActiveProxySet   string   `json:"active_proxy_set"`
}

type ProxySet struct {
	Name    string   `json:"name"`
	Proxies []string `json:"proxies"`
}

// ═══════════════════════════════════════════════════════
// Application State
// ═══════════════════════════════════════════════════════

type Stats struct {
	OK        int `json:"ok"`
	Fail      int `json:"fail"`
	Softblock int `json:"softblock"`
	Active    int `json:"active"`
	Entered   int `json:"entered"`
	Done      int `json:"done"`
	Total     int `json:"total"`
}

type ResultEntry struct {
	ID         int    `json:"id"`
	Time       string `json:"time"`
	Status     string `json:"status"`
	StatusText string `json:"statusText"`
	Event      string `json:"event"`
	Num        string `json:"num"`
	URL        string `json:"url"`
}

type LogEntry struct {
	Time    string `json:"time"`
	Task    int    `json:"task"`
	Proxy   string `json:"proxy"`
	Type    string `json:"type"`
	Message string `json:"message"`
}

type SharedCookie struct {
	Name           string  `json:"name"`
	Value          string  `json:"value"`
	Domain         string  `json:"domain,omitempty"`
	Path           string  `json:"path"`
	Secure         bool    `json:"secure"`
	HttpOnly       bool    `json:"httpOnly"`
	SameSite       string  `json:"sameSite,omitempty"`
	ExpirationDate float64 `json:"expirationDate,omitempty"`
}

type SharedSession struct {
	Cookies   []SharedCookie `json:"cookies"`
	TargetUrl string         `json:"targetUrl"`
	CreatedAt time.Time      `json:"-"`
}

type TaskCookieData struct {
	Cookies   []*http.Cookie
	TargetUrl string
}

type DropAccount struct {
	ID        string `json:"id"`
	Store     string `json:"store"`
	Email     string `json:"email"`
	Password  string `json:"password"`
	FirstName string `json:"firstName"`
	LastName  string `json:"lastName"`
	RUT       string `json:"rut"`
	Phone     string `json:"phone"`
	Address   string `json:"address"`
	City      string `json:"city"`
	Region    string `json:"region"`
	ZIP       string `json:"zip"`
}

type DropCard struct {
	ID     string `json:"id"`
	Label  string `json:"label"`
	Number string `json:"number"`
	Expiry string `json:"expiry"`
	CVV    string `json:"cvv"`
	Holder string `json:"holder"`
	Type   string `json:"type"`
}

type DropConfig struct {
	Store      string   `json:"store"`
	ProductURL string   `json:"productUrl"`
	Sizes      []string `json:"sizes"`
	AccountID  string   `json:"accountId"`
	CardID     string   `json:"cardId"`
	QueueURL   string   `json:"queueUrl"`
	TaskCount  int      `json:"taskCount"`
	AutoLogin  bool     `json:"autoLogin"`
}

type DropStats struct {
	Active    int    `json:"active"`
	Passed    int    `json:"passed"`
	Purchased int    `json:"purchased"`
	Failed    int    `json:"failed"`
	Total     int    `json:"total"`
	Status    string `json:"status"`
}

type DropResult struct {
	ID         int    `json:"id"`
	Time       string `json:"time"`
	Status     string `json:"status"`
	StatusText string `json:"statusText"`
	Store      string `json:"store"`
	URL        string `json:"url"`
}

type App struct {
	mu      sync.RWMutex
	running bool
	cancel  context.CancelFunc
	stats   Stats
	results []ResultEntry

	clientsMu sync.Mutex
	clients   map[chan string]bool

	settings       Settings
	proxies        []string
	proxySets      []ProxySet
	parsedQueueUrl *url.URL
	customerId     string
	eventId        string

	logMu   sync.Mutex
	logFile *os.File
	logs    []LogEntry

	sharedMu       sync.RWMutex
	sharedSessions map[string]*SharedSession

	taskCookiesMu sync.RWMutex
	taskCookies   map[int]*TaskCookieData

	taskIdCounter atomic.Int64

	dropMu       sync.RWMutex
	dropAccounts []DropAccount
	dropCards    []DropCard
	dropConfig   DropConfig
	dropRunning  bool
	dropCancel   context.CancelFunc
	dropStats    DropStats
	dropResults  []DropResult
	encKey       []byte

	dropCodeMu    sync.Mutex
	dropCodeChans map[int]chan string
}

func NewApp() *App {
	f, err := os.OpenFile("errors.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("Warning: could not open errors.log: %v\n", err)
	}
	app := &App{
		clients:        make(map[chan string]bool),
		results:        make([]ResultEntry, 0),
		logs:           make([]LogEntry, 0),
		logFile:        f,
		sharedSessions: make(map[string]*SharedSession),
		taskCookies:    make(map[int]*TaskCookieData),
		dropAccounts:   make([]DropAccount, 0),
		dropCards:      make([]DropCard, 0),
		dropResults:    make([]DropResult, 0),
		dropCodeChans:  make(map[int]chan string),
	}
	app.loadEncKey()
	app.loadDropData()
	return app
}

func (app *App) logError(taskNum int, proxy string, errType string, message string) {
	entry := LogEntry{
		Time:    time.Now().Format("2006-01-02 15:04:05"),
		Task:    taskNum,
		Proxy:   proxy,
		Type:    errType,
		Message: message,
	}

	app.logMu.Lock()
	app.logs = append(app.logs, entry)
	if len(app.logs) > 500 {
		app.logs = app.logs[len(app.logs)-500:]
	}
	app.logMu.Unlock()

	if app.logFile != nil {
		line := fmt.Sprintf("[%s] Task#%d proxy=%s type=%s | %s\n", entry.Time, taskNum, proxy, errType, message)
		app.logFile.WriteString(line)
	}

	app.broadcast("log", entry)
}

func (app *App) loadConfig() error {
	f, err := os.Open("settings.json")
	if err != nil {
		return fmt.Errorf("settings.json: %w", err)
	}
	defer f.Close()
	body, _ := io.ReadAll(f)
	if err := json.Unmarshal(body, &app.settings); err != nil {
		return fmt.Errorf("parse settings.json: %w", err)
	}

	app.parsedQueueUrl, _ = url.Parse(app.settings.QueueURL)
	app.customerId = app.parsedQueueUrl.Query().Get("c")
	app.eventId = app.settings.EventId
	if urlEventId := app.parsedQueueUrl.Query().Get("e"); urlEventId != "" && app.eventId != urlEventId {
		log.Printf("  AVISO: eventId en settings (%s) != eventId en URL (%s), usando el de la URL\n", app.eventId, urlEventId)
		app.eventId = urlEventId
	}

	if psData, err := os.ReadFile("proxy_sets.json"); err == nil {
		json.Unmarshal(psData, &app.proxySets)
	}

	app.proxies = nil
	if app.settings.ActiveProxySet != "" {
		for _, ps := range app.proxySets {
			if ps.Name == app.settings.ActiveProxySet {
				app.proxies = ps.Proxies
				break
			}
		}
	}
	if len(app.proxies) == 0 {
		if pf, err := os.Open("proxies.txt"); err == nil {
			scanner := bufio.NewScanner(pf)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line != "" {
					app.proxies = append(app.proxies, line)
				}
			}
			pf.Close()
		}
	}
	return nil
}

func (app *App) saveProxySets() {
	data, _ := json.MarshalIndent(app.proxySets, "", "  ")
	os.WriteFile("proxy_sets.json", data, 0644)
}

// ═══════════════════════════════════════════════════════
// Drops - Encryption & Data
// ═══════════════════════════════════════════════════════

func (app *App) loadEncKey() {
	key, err := os.ReadFile("drop_key.bin")
	if err == nil && len(key) == 32 {
		app.encKey = key
		return
	}
	key = make([]byte, 32)
	crand.Read(key)
	os.WriteFile("drop_key.bin", key, 0600)
	app.encKey = key
}

func (app *App) encrypt(plaintext string) string {
	if plaintext == "" {
		return ""
	}
	block, err := aes.NewCipher(app.encKey)
	if err != nil {
		return plaintext
	}
	gcm, _ := cipher.NewGCM(block)
	nonce := make([]byte, gcm.NonceSize())
	crand.Read(nonce)
	ct := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return "ENC:" + base64.StdEncoding.EncodeToString(ct)
}

func (app *App) decrypt(encoded string) string {
	if !strings.HasPrefix(encoded, "ENC:") {
		return encoded
	}
	data, err := base64.StdEncoding.DecodeString(encoded[4:])
	if err != nil {
		return ""
	}
	block, err := aes.NewCipher(app.encKey)
	if err != nil {
		return ""
	}
	gcm, _ := cipher.NewGCM(block)
	ns := gcm.NonceSize()
	if len(data) < ns {
		return ""
	}
	pt, err := gcm.Open(nil, data[:ns], data[ns:], nil)
	if err != nil {
		return ""
	}
	return string(pt)
}

func (app *App) loadDropData() {
	if data, err := os.ReadFile("drop_accounts.json"); err == nil {
		json.Unmarshal(data, &app.dropAccounts)
	}
	if data, err := os.ReadFile("drop_cards.json"); err == nil {
		json.Unmarshal(data, &app.dropCards)
	}
	if data, err := os.ReadFile("drop_config.json"); err == nil {
		json.Unmarshal(data, &app.dropConfig)
	}
}

func (app *App) saveDropAccounts() {
	data, _ := json.MarshalIndent(app.dropAccounts, "", "  ")
	os.WriteFile("drop_accounts.json", data, 0644)
}

func (app *App) saveDropCards() {
	data, _ := json.MarshalIndent(app.dropCards, "", "  ")
	os.WriteFile("drop_cards.json", data, 0644)
}

func (app *App) saveDropConfig() {
	data, _ := json.MarshalIndent(app.dropConfig, "", "  ")
	os.WriteFile("drop_config.json", data, 0644)
}

func generateID() string {
	b := make([]byte, 8)
	crand.Read(b)
	return fmt.Sprintf("%x", b)
}

// ═══════════════════════════════════════════════════════
// SSE Broadcasting
// ═══════════════════════════════════════════════════════

func (app *App) addClient(ch chan string) {
	app.clientsMu.Lock()
	app.clients[ch] = true
	app.clientsMu.Unlock()
}

func (app *App) removeClient(ch chan string) {
	app.clientsMu.Lock()
	delete(app.clients, ch)
	close(ch)
	app.clientsMu.Unlock()
}

func (app *App) broadcast(eventType string, data interface{}) {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return
	}
	msg := fmt.Sprintf("event: %s\ndata: %s\n\n", eventType, string(jsonData))

	app.clientsMu.Lock()
	for ch := range app.clients {
		select {
		case ch <- msg:
		default:
		}
	}
	app.clientsMu.Unlock()
}

func (app *App) broadcastStats() {
	app.mu.RLock()
	stats := app.stats
	app.mu.RUnlock()
	app.broadcast("stats", stats)
}

func (app *App) addResult(entry ResultEntry) {
	app.mu.Lock()
	found := false
	for i, r := range app.results {
		if r.ID == entry.ID {
			app.results[i] = entry
			found = true
			break
		}
	}
	if !found {
		app.results = append(app.results, entry)
	}
	app.mu.Unlock()
	app.broadcast("result", entry)
}

func (app *App) updateStat(status string) {
	app.mu.Lock()
	switch status {
	case "running":
		app.stats.Active++
	case "entered":
		app.stats.Entered++
	case "passed":
		app.stats.OK++
		app.stats.Active--
		app.stats.Entered--
		app.stats.Done++
	case "softblock":
		app.stats.Softblock++
		app.stats.Active--
		app.stats.Done++
	case "cookieFail", "eofFail", "failed":
		app.stats.Fail++
		app.stats.Active--
		app.stats.Done++
	}
	app.mu.Unlock()
	app.broadcastStats()
}

// ═══════════════════════════════════════════════════════
// HTTP Handlers
// ═══════════════════════════════════════════════════════

func (app *App) handleLogs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method == "DELETE" {
		app.logMu.Lock()
		app.logs = make([]LogEntry, 0)
		app.logMu.Unlock()
		if app.logFile != nil {
			app.logFile.Truncate(0)
			app.logFile.Seek(0, 0)
		}
		json.NewEncoder(w).Encode(map[string]bool{"ok": true})
		return
	}
	app.logMu.Lock()
	logs := make([]LogEntry, len(app.logs))
	copy(logs, app.logs)
	app.logMu.Unlock()
	json.NewEncoder(w).Encode(map[string]interface{}{"logs": logs, "count": len(logs)})
}

func (app *App) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(indexHTML))
}

func (app *App) handleEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}

	ch := make(chan string, 256)
	app.addClient(ch)
	defer app.removeClient(ch)

	fmt.Fprintf(w, ": connected\n\n")
	flusher.Flush()

	for {
		select {
		case msg := <-ch:
			fmt.Fprint(w, msg)
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (app *App) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method == "POST" {
		app.handleConfigSave(w, r)
		return
	}
	capsolverKey := app.settings.CapSolverApiKey
	if len(capsolverKey) > 8 {
		capsolverKey = capsolverKey[:4] + "..." + capsolverKey[len(capsolverKey)-4:]
	}
	capmonsterKey := app.settings.CapMonsterApiKey
	if len(capmonsterKey) > 8 {
		capmonsterKey = capmonsterKey[:4] + "..." + capmonsterKey[len(capmonsterKey)-4:]
	}
	provider := strings.ToLower(app.settings.CaptchaProvider)
	if provider == "" {
		if app.settings.CapSolverApiKey != "" {
			provider = "capsolver"
		} else {
			provider = "capmonster"
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"queueUrl":         app.settings.QueueURL,
		"taskCount":        app.settings.TaskCount,
		"proxyCount":       len(app.proxies),
		"eventId":          app.eventId,
		"customerId":       app.customerId,
		"layoutName":       app.settings.LayoutName,
		"captchaProvider":  provider,
		"capsolverKey":     capsolverKey,
		"capmonsterKey":    capmonsterKey,
		"hasCapsolverKey":  app.settings.CapSolverApiKey != "",
		"hasCapmonsterKey": app.settings.CapMonsterApiKey != "",
		"webhookUrl":       app.settings.WebhookURL,
		"queueKey":         app.settings.QueueKey,
		"challenges":       app.settings.Challenges,
		"activeProxySet":   app.settings.ActiveProxySet,
	})
}

func (app *App) handleConfigSave(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CaptchaProvider string   `json:"captcha_provider"`
		CapSolverKey    string   `json:"capsolver_api_key"`
		CapMonsterKey   string   `json:"capMonster_api_key"`
		QueueURL        string   `json:"queue_url"`
		TaskCount       *int     `json:"taskCount"`
		WebhookURL      string   `json:"webhook_url"`
		QueueKey        string   `json:"queueKey"`
		LayoutName      string   `json:"layout_name"`
		Challenges      []string `json:"challenges"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, 400)
		return
	}
	if req.CaptchaProvider != "" {
		app.settings.CaptchaProvider = req.CaptchaProvider
	}
	if req.CapSolverKey != "" {
		app.settings.CapSolverApiKey = req.CapSolverKey
	}
	if req.CapMonsterKey != "" {
		app.settings.CapMonsterApiKey = req.CapMonsterKey
	}
	if req.QueueURL != "" {
		app.settings.QueueURL = req.QueueURL
		app.parsedQueueUrl, _ = url.Parse(req.QueueURL)
		app.customerId = app.parsedQueueUrl.Query().Get("c")
		if eid := app.parsedQueueUrl.Query().Get("e"); eid != "" {
			app.eventId = eid
			app.settings.EventId = eid
		}
	}
	if req.TaskCount != nil {
		app.settings.TaskCount = *req.TaskCount
	}
	if req.WebhookURL != "" {
		app.settings.WebhookURL = req.WebhookURL
	}
	if req.QueueKey != "" {
		app.settings.QueueKey = req.QueueKey
	}
	if req.LayoutName != "" {
		app.settings.LayoutName = req.LayoutName
	}
	if req.Challenges != nil {
		app.settings.Challenges = req.Challenges
	}
	data, _ := json.MarshalIndent(app.settings, "", "  ")
	os.WriteFile("settings.json", data, 0644)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"ok": "saved"})
}

func (app *App) handleProxySets(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method == "GET" {
		type setInfo struct {
			Name  string `json:"name"`
			Count int    `json:"count"`
			InUse bool   `json:"inUse"`
		}
		var sets []setInfo
		for _, ps := range app.proxySets {
			sets = append(sets, setInfo{Name: ps.Name, Count: len(ps.Proxies), InUse: ps.Name == app.settings.ActiveProxySet})
		}
		if sets == nil {
			sets = []setInfo{}
		}
		total := 0
		for _, s := range sets {
			total += s.Count
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"sets": sets, "total": total, "active": app.settings.ActiveProxySet})
		return
	}

	if r.Method == "POST" {
		var req struct {
			Action  string `json:"action"`
			Name    string `json:"name"`
			Proxies string `json:"proxies"`
		}
		json.NewDecoder(r.Body).Decode(&req)

		switch req.Action {
		case "add", "":
			if req.Name == "" {
				http.Error(w, `{"error":"name required"}`, 400)
				return
			}
			lines := strings.Split(strings.ReplaceAll(req.Proxies, "\r\n", "\n"), "\n")
			var proxies []string
			for _, l := range lines {
				l = strings.TrimSpace(l)
				if l != "" {
					proxies = append(proxies, l)
				}
			}
			found := false
			for i, ps := range app.proxySets {
				if ps.Name == req.Name {
					app.proxySets[i].Proxies = proxies
					found = true
					break
				}
			}
			if !found {
				app.proxySets = append(app.proxySets, ProxySet{Name: req.Name, Proxies: proxies})
			}
			app.saveProxySets()
			json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "count": len(proxies)})

		case "delete":
			for i, ps := range app.proxySets {
				if ps.Name == req.Name {
					app.proxySets = append(app.proxySets[:i], app.proxySets[i+1:]...)
					break
				}
			}
			if app.settings.ActiveProxySet == req.Name {
				app.settings.ActiveProxySet = ""
				app.proxies = nil
			}
			app.saveProxySets()
			json.NewEncoder(w).Encode(map[string]bool{"ok": true})

		case "activate":
			app.settings.ActiveProxySet = req.Name
			app.proxies = nil
			for _, ps := range app.proxySets {
				if ps.Name == req.Name {
					app.proxies = ps.Proxies
					break
				}
			}
			data, _ := json.MarshalIndent(app.settings, "", "  ")
			os.WriteFile("settings.json", data, 0644)
			json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "count": len(app.proxies)})

		case "get":
			for _, ps := range app.proxySets {
				if ps.Name == req.Name {
					json.NewEncoder(w).Encode(map[string]interface{}{"name": ps.Name, "proxies": strings.Join(ps.Proxies, "\n"), "count": len(ps.Proxies)})
					return
				}
			}
			http.Error(w, `{"error":"not found"}`, 404)
		}
		return
	}
}

func (app *App) handleState(w http.ResponseWriter, r *http.Request) {
	app.mu.RLock()
	defer app.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"running": app.running,
		"stats":   app.stats,
		"results": app.results,
	})
}

// ═══════════════════════════════════════════════════════
// Drops HTTP Handlers
// ═══════════════════════════════════════════════════════

func (app *App) handleDropAccounts(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method == "GET" {
		app.dropMu.RLock()
		accs := make([]DropAccount, len(app.dropAccounts))
		copy(accs, app.dropAccounts)
		app.dropMu.RUnlock()
		for i := range accs {
			if len(accs[i].Password) > 3 {
				accs[i].Password = accs[i].Password[:2] + "***"
			}
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"accounts": accs})
		return
	}

	if r.Method == "POST" {
		var req struct {
			Action    string `json:"action"`
			ID        string `json:"id"`
			Store     string `json:"store"`
			Email     string `json:"email"`
			Password  string `json:"password"`
			FirstName string `json:"firstName"`
			LastName  string `json:"lastName"`
			RUT       string `json:"rut"`
			Phone     string `json:"phone"`
			Address   string `json:"address"`
			City      string `json:"city"`
			Region    string `json:"region"`
			ZIP       string `json:"zip"`
		}
		json.NewDecoder(r.Body).Decode(&req)

		app.dropMu.Lock()
		defer app.dropMu.Unlock()

		switch req.Action {
		case "add":
			acc := DropAccount{
				ID: generateID(), Store: req.Store, Email: req.Email,
				Password: req.Password, FirstName: req.FirstName,
				LastName: req.LastName, RUT: req.RUT, Phone: req.Phone,
				Address: req.Address, City: req.City, Region: req.Region, ZIP: req.ZIP,
			}
			app.dropAccounts = append(app.dropAccounts, acc)
			app.saveDropAccounts()
			json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "id": acc.ID})

		case "delete":
			for i, a := range app.dropAccounts {
				if a.ID == req.ID {
					app.dropAccounts = append(app.dropAccounts[:i], app.dropAccounts[i+1:]...)
					break
				}
			}
			app.saveDropAccounts()
			json.NewEncoder(w).Encode(map[string]bool{"ok": true})

		case "update":
			for i, a := range app.dropAccounts {
				if a.ID == req.ID {
					if req.Email != "" {
						app.dropAccounts[i].Email = req.Email
					}
					if req.Password != "" {
						app.dropAccounts[i].Password = req.Password
					}
					if req.FirstName != "" {
						app.dropAccounts[i].FirstName = req.FirstName
					}
					if req.LastName != "" {
						app.dropAccounts[i].LastName = req.LastName
					}
					if req.RUT != "" {
						app.dropAccounts[i].RUT = req.RUT
					}
					if req.Phone != "" {
						app.dropAccounts[i].Phone = req.Phone
					}
					if req.Store != "" {
						app.dropAccounts[i].Store = req.Store
					}
					break
				}
			}
			app.saveDropAccounts()
			json.NewEncoder(w).Encode(map[string]bool{"ok": true})

		default:
			http.Error(w, `{"error":"unknown action"}`, 400)
		}
	}
}

func (app *App) handleDropCards(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method == "GET" {
		app.dropMu.RLock()
		cards := make([]DropCard, len(app.dropCards))
		for i, c := range app.dropCards {
			num := app.decrypt(c.Number)
			masked := "****"
			if len(num) >= 4 {
				masked = "****" + num[len(num)-4:]
			}
			cards[i] = DropCard{
				ID: c.ID, Label: c.Label, Number: masked,
				Expiry: c.Expiry, CVV: "***", Holder: c.Holder, Type: c.Type,
			}
		}
		app.dropMu.RUnlock()
		json.NewEncoder(w).Encode(map[string]interface{}{"cards": cards})
		return
	}

	if r.Method == "POST" {
		var req struct {
			Action string `json:"action"`
			ID     string `json:"id"`
			Label  string `json:"label"`
			Number string `json:"number"`
			Expiry string `json:"expiry"`
			CVV    string `json:"cvv"`
			Holder string `json:"holder"`
			Type   string `json:"type"`
		}
		json.NewDecoder(r.Body).Decode(&req)

		app.dropMu.Lock()
		defer app.dropMu.Unlock()

		switch req.Action {
		case "add":
			card := DropCard{
				ID: generateID(), Label: req.Label,
				Number: app.encrypt(req.Number), Expiry: req.Expiry,
				CVV: app.encrypt(req.CVV), Holder: req.Holder, Type: req.Type,
			}
			app.dropCards = append(app.dropCards, card)
			app.saveDropCards()
			json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "id": card.ID})

		case "delete":
			for i, c := range app.dropCards {
				if c.ID == req.ID {
					app.dropCards = append(app.dropCards[:i], app.dropCards[i+1:]...)
					break
				}
			}
			app.saveDropCards()
			json.NewEncoder(w).Encode(map[string]bool{"ok": true})

		default:
			http.Error(w, `{"error":"unknown action"}`, 400)
		}
	}
}

func (app *App) handleDropConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	if r.Method == "GET" {
		app.dropMu.RLock()
		defer app.dropMu.RUnlock()
		json.NewEncoder(w).Encode(app.dropConfig)
		return
	}

	if r.Method == "POST" {
		var cfg DropConfig
		json.NewDecoder(r.Body).Decode(&cfg)
		app.dropMu.Lock()
		app.dropConfig = cfg
		app.dropMu.Unlock()
		app.saveDropConfig()
		json.NewEncoder(w).Encode(map[string]bool{"ok": true})
	}
}

func (app *App) handleDropState(w http.ResponseWriter, r *http.Request) {
	app.dropMu.RLock()
	defer app.dropMu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"running": app.dropRunning,
		"stats":   app.dropStats,
		"results": app.dropResults,
	})
}

func (app *App) handleDropStart(w http.ResponseWriter, r *http.Request) {
	app.dropMu.Lock()
	if app.dropRunning {
		app.dropMu.Unlock()
		json.NewEncoder(w).Encode(map[string]string{"error": "Ya esta ejecutandose"})
		return
	}

	var req DropConfig
	json.NewDecoder(r.Body).Decode(&req)
	if req.Store == "" || req.ProductURL == "" || req.AccountID == "" {
		app.dropMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"error": "Faltan campos requeridos"})
		return
	}

	app.dropConfig = req
	app.saveDropConfig()

	taskCount := req.TaskCount
	if taskCount <= 0 {
		taskCount = 1
	}
	if taskCount > len(app.proxies) {
		taskCount = len(app.proxies)
	}
	if taskCount <= 0 {
		app.dropMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"error": "No hay proxies disponibles"})
		return
	}

	app.dropStats = DropStats{Total: taskCount, Status: "running"}
	app.dropResults = make([]DropResult, 0)
	app.dropRunning = true
	ctx, cancel := context.WithCancel(context.Background())
	app.dropCancel = cancel
	app.dropMu.Unlock()

	app.broadcast("dropStatus", map[string]interface{}{"running": true})
	app.broadcast("dropStats", app.dropStats)

	go app.runDropGeneration(ctx, taskCount)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "taskCount": taskCount})
}

func (app *App) handleDropStop(w http.ResponseWriter, r *http.Request) {
	app.dropMu.Lock()
	if app.dropCancel != nil {
		app.dropCancel()
	}
	app.dropRunning = false
	app.dropStats.Status = "stopped"
	app.dropMu.Unlock()

	app.broadcast("dropStatus", map[string]interface{}{"running": false})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (app *App) handleDropClear(w http.ResponseWriter, r *http.Request) {
	app.dropMu.Lock()
	app.dropResults = make([]DropResult, 0)
	app.dropStats = DropStats{}
	app.dropMu.Unlock()

	app.broadcast("dropStats", app.dropStats)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (app *App) handleDropCode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req struct {
		TaskID int    `json:"taskId"`
		Code   string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", 400)
		return
	}
	app.dropCodeMu.Lock()
	ch, ok := app.dropCodeChans[req.TaskID]
	app.dropCodeMu.Unlock()
	if ok {
		select {
		case ch <- req.Code:
		default:
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (app *App) addDropResult(entry DropResult) {
	app.dropMu.Lock()
	found := false
	for i, r := range app.dropResults {
		if r.ID == entry.ID {
			app.dropResults[i] = entry
			found = true
			break
		}
	}
	if !found {
		app.dropResults = append(app.dropResults, entry)
	}
	app.dropMu.Unlock()
	app.broadcast("dropResult", entry)
}

func (app *App) updateDropStat(status string) {
	app.dropMu.Lock()
	switch status {
	case "running":
		app.dropStats.Active++
	case "passed":
		app.dropStats.Passed++
	case "purchased":
		app.dropStats.Purchased++
		app.dropStats.Active--
	case "failed":
		app.dropStats.Failed++
		app.dropStats.Active--
	}
	app.dropMu.Unlock()
	app.broadcast("dropStats", app.dropStats)
}

func (app *App) handleStart(w http.ResponseWriter, r *http.Request) {
	app.mu.Lock()
	if app.running {
		app.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"error": "Ya esta ejecutandose"})
		return
	}

	var req struct {
		URL       string `json:"url"`
		TaskCount int    `json:"taskCount"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	if req.URL != "" {
		app.settings.QueueURL = req.URL
		app.parsedQueueUrl, _ = url.Parse(req.URL)
		app.customerId = app.parsedQueueUrl.Query().Get("c")
		if eid := app.parsedQueueUrl.Query().Get("e"); eid != "" {
			app.eventId = eid
			app.settings.EventId = eid
		}
	}

	taskCount := req.TaskCount
	if taskCount <= 0 {
		taskCount = app.settings.TaskCount
	}
	app.settings.TaskCount = taskCount
	data, _ := json.MarshalIndent(app.settings, "", "  ")
	os.WriteFile("settings.json", data, 0644)
	if taskCount > len(app.proxies) {
		taskCount = len(app.proxies)
	}
	if taskCount <= 0 {
		app.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"error": "No hay proxies disponibles"})
		return
	}

	app.stats = Stats{Total: taskCount}
	app.running = true
	ctx, cancel := context.WithCancel(context.Background())
	app.cancel = cancel
	app.mu.Unlock()

	app.broadcast("status", map[string]interface{}{"running": true})
	app.broadcastStats()

	go app.runGeneration(ctx, taskCount)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "taskCount": taskCount})
}

func (app *App) handleStop(w http.ResponseWriter, r *http.Request) {
	app.mu.Lock()
	if app.cancel != nil {
		app.cancel()
	}
	app.running = false
	app.mu.Unlock()

	app.broadcast("status", map[string]interface{}{"running": false})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (app *App) handleClear(w http.ResponseWriter, r *http.Request) {
	app.mu.Lock()
	app.results = make([]ResultEntry, 0)
	app.stats = Stats{}
	app.mu.Unlock()

	app.broadcastStats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

// ═══════════════════════════════════════════════════════
// Generation Runner
// ═══════════════════════════════════════════════════════

func (app *App) resolveQueueUrl() {
	if app.parsedQueueUrl == nil {
		return
	}
	if app.parsedQueueUrl.Query().Get("c") != "" && app.parsedQueueUrl.Query().Get("e") != "" {
		return
	}

	rawUrl := app.settings.QueueURL

	re := regexp.MustCompile(`puntoticket\.com/queue/enqueue/([^?&/]+)`)
	if m := re.FindStringSubmatch(rawUrl); len(m) > 1 {
		eventId := m[1]
		queueUrl := fmt.Sprintf("https://queue.puntoticket.com/?c=puntoticket&e=%s", eventId)
		log.Printf("  PuntoTicket URL detectada, evento: %s\n", eventId)
		log.Printf("  Queue-it URL construida: %s\n", queueUrl)
		parsed, _ := url.Parse(queueUrl)
		app.parsedQueueUrl = parsed
		app.settings.QueueURL = queueUrl
		app.customerId = "puntoticket"
		app.eventId = eventId
		app.settings.EventId = eventId
		return
	}

	re2 := regexp.MustCompile(`/enqueue/([^?&/]+)`)
	if m := re2.FindStringSubmatch(rawUrl); len(m) > 1 {
		eventId := m[1]
		host := app.parsedQueueUrl.Hostname()
		baseParts := strings.Split(host, ".")
		if len(baseParts) > 2 {
			baseParts[0] = "queue"
		}
		queueHost := strings.Join(baseParts, ".")
		queueUrl := fmt.Sprintf("https://%s/?c=puntoticket&e=%s", queueHost, eventId)
		log.Printf("  Enqueue URL detectada, evento: %s\n", eventId)
		log.Printf("  Queue-it URL construida: %s\n", queueUrl)
		parsed, _ := url.Parse(queueUrl)
		app.parsedQueueUrl = parsed
		app.settings.QueueURL = queueUrl
		app.customerId = "puntoticket"
		app.eventId = eventId
		app.settings.EventId = eventId
	}
}

func (app *App) runGeneration(ctx context.Context, taskCount int) {
	app.resolveQueueUrl()

	var wg sync.WaitGroup

	for i := 1; i <= taskCount; i++ {
		wg.Add(1)

		parts := strings.SplitN(app.proxies[i-1], ":", 4)
		if len(parts) < 4 {
			log.Printf("Task %d: invalid proxy format, skipping\n", i)
			wg.Done()
			continue
		}

		task := &Task{
			app:                app,
			ctx:                ctx,
			TaskNumber:         i,
			QueueStatusString:  "STARTING",
			ProxyDeconstructed: parts,
			UserAgent:          "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
		}

		go func() {
			defer wg.Done()
			task.run()
		}()
	}

	wg.Wait()

	app.mu.Lock()
	app.running = false
	app.mu.Unlock()
	app.broadcast("status", map[string]interface{}{"running": false})
}

// ═══════════════════════════════════════════════════════
// Task
// ═══════════════════════════════════════════════════════

type Task struct {
	app                *App
	ctx                context.Context
	TaskNumber         int
	QueueStatusString  string
	UserAgent          string
	QueueID            string
	ProxyDeconstructed []string
}

func (task *Task) cancelled() bool {
	select {
	case <-task.ctx.Done():
		return true
	default:
		return false
	}
}

func (task *Task) sleep(d time.Duration) bool {
	select {
	case <-task.ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (task *Task) emitResult(status, statusText, num, resultUrl string) {
	task.app.addResult(ResultEntry{
		ID:         task.TaskNumber,
		Time:       time.Now().Format("03:04:05 p. m."),
		Status:     status,
		StatusText: statusText,
		Event:      task.app.eventId,
		Num:        num,
		URL:        resultUrl,
	})
}

// ═══════════════════════════════════════════════════════
// Webhook
// ═══════════════════════════════════════════════════════

func (task *Task) sendWebhook(redirectUrl string) error {
	if task.app.settings.WebhookURL == "" {
		return nil
	}

	type Field struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}
	type Embed struct {
		Title     string  `json:"title"`
		URL       string  `json:"url"`
		Color     int     `json:"color"`
		Fields    []Field `json:"fields"`
		Footer    struct{ Text string `json:"text"` } `json:"footer"`
		Thumbnail struct{ URL string `json:"url"` } `json:"thumbnail"`
		Timestamp string  `json:"timestamp"`
	}

	embedData := struct {
		Embeds []Embed `json:"embeds"`
	}{
		Embeds: []Embed{{
			Title: "PUNTOTICKET - " + task.QueueStatusString,
			URL:   fmt.Sprintf("https://%s/?c=%s&e=%s&q=%s", task.app.parsedQueueUrl.Host, task.app.customerId, task.app.eventId, task.QueueID+task.app.settings.Param),
			Color: 16753920,
			Fields: []Field{
				{Name: "Link", Value: fmt.Sprintf("[REDIRECT](%s)", redirectUrl+task.app.settings.Param)},
				{Name: "Identificador de fila", Value: task.QueueID},
			},
			Footer:    struct{ Text string `json:"text"` }{Text: "PuntoTicket Gen"},
			Thumbnail: struct{ URL string `json:"url"` }{URL: task.app.settings.ThumbnailURL},
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		}},
	}

	for {
		if task.cancelled() {
			return nil
		}
		payload := new(bytes.Buffer)
		json.NewEncoder(payload).Encode(embedData)

		req, _ := http.NewRequestWithContext(task.ctx, "POST", task.app.settings.WebhookURL, payload)
		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return fmt.Errorf("webhook: %w", err)
		}
		resp.Body.Close()

		if resp.StatusCode == 429 {
			if !task.sleep(10 * time.Second) {
				return nil
			}
			continue
		}
		return nil
	}
}

// ═══════════════════════════════════════════════════════
// Captcha Solver (capsolver / capmonster API)
// ═══════════════════════════════════════════════════════

func (task *Task) solveCaptchaAPI(siteKey, pageURL string) (string, error) {
	provider := strings.ToLower(task.app.settings.CaptchaProvider)
	if provider == "" {
		if task.app.settings.CapSolverApiKey != "" {
			provider = "capsolver"
		} else {
			provider = "capmonster"
		}
	}

	var apiKey, baseURL string
	switch provider {
	case "capsolver":
		apiKey = task.app.settings.CapSolverApiKey
		baseURL = "https://api.capsolver.com"
	default:
		apiKey = task.app.settings.CapMonsterApiKey
		baseURL = "https://api.capmonster.cloud"
	}

	if apiKey == "" {
		return "", fmt.Errorf("no API key for %s", provider)
	}

	proxyPortInt, _ := strconv.Atoi(task.ProxyDeconstructed[1])

	typeName := "NoCaptchaTask"
	if provider == "capsolver" {
		typeName = "ReCaptchaV2Task"
	}

	taskPayload := struct {
		Type          string `json:"type"`
		WebsiteURL    string `json:"websiteURL"`
		WebsiteKey    string `json:"websiteKey"`
		ProxyType     string `json:"proxyType"`
		ProxyAddress  string `json:"proxyAddress"`
		ProxyPort     int    `json:"proxyPort"`
		ProxyLogin    string `json:"proxyLogin"`
		ProxyPassword string `json:"proxyPassword"`
		UserAgent     string `json:"userAgent"`
	}{
		Type: typeName, WebsiteURL: pageURL,
		WebsiteKey: siteKey, ProxyType: "http",
		ProxyAddress: task.ProxyDeconstructed[0], ProxyPort: proxyPortInt,
		ProxyLogin: task.ProxyDeconstructed[2], ProxyPassword: task.ProxyDeconstructed[3],
		UserAgent: task.UserAgent,
	}

	payload := new(bytes.Buffer)
	json.NewEncoder(payload).Encode(struct {
		ClientKey string      `json:"clientKey"`
		Task      interface{} `json:"task"`
	}{ClientKey: apiKey, Task: taskPayload})

	createReq, _ := http.NewRequestWithContext(task.ctx, "POST", baseURL+"/createTask", payload)
	createReq.Header.Set("Content-Type", "application/json")

	createResp, err := http.DefaultClient.Do(createReq)
	if err != nil {
		return "", fmt.Errorf("%s createTask: %w", provider, err)
	}

	var createRes struct {
		TaskId           string `json:"taskId"`
		ErrorId          int    `json:"errorId"`
		ErrorCode        string `json:"errorCode"`
		ErrorDescription string `json:"errorDescription"`
	}
	json.NewDecoder(createResp.Body).Decode(&createRes)
	createResp.Body.Close()

	if createRes.ErrorId != 0 {
		return "", fmt.Errorf("%s error: %s - %s", provider, createRes.ErrorCode, createRes.ErrorDescription)
	}
	if createRes.TaskId == "" {
		return "", fmt.Errorf("no taskId from %s", provider)
	}

	log.Printf("Task %d: %s task created: %s\n", task.TaskNumber, provider, createRes.TaskId)

	for {
		if task.cancelled() {
			return "", fmt.Errorf("cancelled")
		}
		if !task.sleep(3 * time.Second) {
			return "", fmt.Errorf("cancelled")
		}

		pollPayload := new(bytes.Buffer)
		json.NewEncoder(pollPayload).Encode(struct {
			ClientKey string `json:"clientKey"`
			TaskId    string `json:"taskId"`
		}{ClientKey: apiKey, TaskId: createRes.TaskId})

		req, _ := http.NewRequestWithContext(task.ctx, "POST", baseURL+"/getTaskResult", pollPayload)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		resultBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		var statusResp struct{ Status string `json:"status"` }
		json.Unmarshal(resultBytes, &statusResp)
		if statusResp.Status == "processing" {
			continue
		}

		var tokenResp struct {
			Solution struct {
				GRecaptchaResponse *string `json:"gRecaptchaResponse"`
			} `json:"solution"`
		}
		json.Unmarshal(resultBytes, &tokenResp)
		if tokenResp.Solution.GRecaptchaResponse == nil {
			return "", fmt.Errorf("no recaptcha token from %s", provider)
		}
		log.Printf("Task %d: captcha solved via %s\n", task.TaskNumber, provider)
		return *tokenResp.Solution.GRecaptchaResponse, nil
	}
}

// ═══════════════════════════════════════════════════════
// Browser-based Task Runner (rod)
// ═══════════════════════════════════════════════════════

func (task *Task) run() {
	defer func() {
		if rec := recover(); rec != nil {
			task.emitResult("error", "ERROR", "", fmt.Sprintf("panic: %v", rec))
			task.app.updateStat("failed")
		}
	}()

	proxy := task.ProxyDeconstructed[0] + ":" + task.ProxyDeconstructed[1]
	task.app.updateStat("running")
	task.emitResult("working", "LANZANDO BROWSER", "", "")

	proxyArg := "http://" + proxy
	proxyUser := task.ProxyDeconstructed[2]
	proxyPass := task.ProxyDeconstructed[3]
	log.Printf("Task %d: launching Chrome with proxy %s (user: %s)\n", task.TaskNumber, proxy, proxyUser)

	extDir, err := os.MkdirTemp("", fmt.Sprintf("proxyauth_%d_", task.TaskNumber))
	if err != nil {
		task.emitResult("error", "ERROR", "", "tmpdir: "+err.Error())
		task.app.updateStat("failed")
		return
	}
	defer os.RemoveAll(extDir)

	manifest := `{"version":"1.0.0","manifest_version":2,"name":"PA","permissions":["proxy","webRequest","webRequestBlocking","<all_urls>"],"background":{"scripts":["bg.js"]}}`
	bgJS := fmt.Sprintf(`chrome.webRequest.onAuthRequired.addListener(function(d){return{authCredentials:{username:"%s",password:"%s"}}},{urls:["<all_urls>"]},["blocking"]);`, proxyUser, proxyPass)

	os.WriteFile(extDir+"/manifest.json", []byte(manifest), 0644)
	os.WriteFile(extDir+"/bg.js", []byte(bgJS), 0644)

	l := launcher.New().
		Headless(false).
		Set(flags.ProxyServer, proxyArg).
		Set(flags.Flag("disable-blink-features"), "AutomationControlled").
		Set(flags.Flag("disable-features"), "AutomationControlled,IsolateOrigins,site-per-process").
		Set(flags.Flag("no-first-run")).
		Set(flags.Flag("no-default-browser-check")).
		Set(flags.Flag("disable-infobars")).
		Set(flags.Flag("disable-background-timer-throttling")).
		Set(flags.Flag("disable-backgrounding-occluded-windows")).
		Set(flags.Flag("disable-renderer-backgrounding")).
		Set(flags.Flag("disable-ipc-flooding-protection")).
		Set(flags.Flag("lang"), "es-CL").
		Set(flags.Flag("load-extension"), extDir).
		Set(flags.Flag("disable-extensions-except"), extDir).
		Set(flags.Flag("window-position"), fmt.Sprintf("%d,%d", task.TaskNumber*50, task.TaskNumber*50)).
		Set(flags.Flag("window-size"), "1280,800")

	controlURL, err := l.Launch()
	if err != nil {
		task.emitResult("error", "ERROR", "", "launch: "+err.Error())
		task.app.logError(task.TaskNumber, proxy, "browser", "launch: "+err.Error())
		task.app.updateStat("failed")
		return
	}

	browser := rod.New().ControlURL(controlURL)
	if err := browser.Connect(); err != nil {
		task.emitResult("error", "ERROR", "", "connect: "+err.Error())
		task.app.logError(task.TaskNumber, proxy, "browser", "connect: "+err.Error())
		task.app.updateStat("failed")
		return
	}
	defer browser.Close()

	pages, _ := browser.Pages()
	var page *rod.Page
	if len(pages) > 0 {
		page = pages[0]
	} else {
		page, err = browser.Page(proto.TargetCreateTarget{URL: ""})
		if err != nil {
			task.emitResult("error", "ERROR", "", "page: "+err.Error())
			task.app.logError(task.TaskNumber, proxy, "browser", "page: "+err.Error())
			task.app.updateStat("failed")
			return
		}
	}

	chromeUA := "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	_ = proto.NetworkSetUserAgentOverride{
		UserAgent:      chromeUA,
		AcceptLanguage: "es-CL,es;q=0.9,en-US;q=0.8,en;q=0.7",
		Platform:       "Win32",
	}.Call(page)

	_, _ = page.EvalOnNewDocument(`
		Object.defineProperty(navigator, 'webdriver', {get: () => undefined});

		if (!window.chrome) {
			window.chrome = {};
		}
		if (!window.chrome.runtime) {
			window.chrome.runtime = {
				connect: function(){},
				sendMessage: function(){},
				onMessage: {addListener: function(){}, removeListener: function(){}},
				id: undefined
			};
		}

		Object.defineProperty(navigator, 'plugins', {
			get: () => {
				const arr = [
					{name:'Chrome PDF Plugin',filename:'internal-pdf-viewer',description:'Portable Document Format',length:1},
					{name:'Chrome PDF Viewer',filename:'mhjfbmdgcfjbbpaeojofohoefgiehjai',description:'',length:1},
					{name:'Native Client',filename:'internal-nacl-plugin',description:'',length:2}
				];
				arr.item = i => arr[i];
				arr.namedItem = n => arr.find(p => p.name === n);
				arr.refresh = () => {};
				return arr;
			}
		});

		Object.defineProperty(navigator, 'mimeTypes', {
			get: () => {
				const arr = [
					{type:'application/pdf',suffixes:'pdf',description:'Portable Document Format',enabledPlugin:{name:'Chrome PDF Plugin'}},
					{type:'application/x-google-chrome-pdf',suffixes:'pdf',description:'Portable Document Format',enabledPlugin:{name:'Chrome PDF Viewer'}}
				];
				arr.item = i => arr[i];
				arr.namedItem = n => arr.find(m => m.type === n);
				return arr;
			}
		});

		Object.defineProperty(navigator, 'languages', {
			get: () => ['es-CL', 'es', 'en-US', 'en']
		});

		Object.defineProperty(navigator, 'platform', {
			get: () => 'Win32'
		});

		Object.defineProperty(navigator, 'hardwareConcurrency', {
			get: () => 8
		});

		Object.defineProperty(navigator, 'deviceMemory', {
			get: () => 8
		});

		Object.defineProperty(navigator, 'maxTouchPoints', {
			get: () => 0
		});

		const origQuery = window.navigator.permissions.query;
		window.navigator.permissions.query = (parameters) => (
			parameters.name === 'notifications' ?
				Promise.resolve({state: Notification.permission}) :
				origQuery(parameters)
		);

		const getParameter = WebGLRenderingContext.prototype.getParameter;
		WebGLRenderingContext.prototype.getParameter = function(param) {
			if (param === 37445) return 'Google Inc. (Intel)';
			if (param === 37446) return 'ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)';
			return getParameter.call(this, param);
		};

		const toDataURL = HTMLCanvasElement.prototype.toDataURL;
		HTMLCanvasElement.prototype.toDataURL = function(type) {
			if (this.width === 0 && this.height === 0) return toDataURL.apply(this, arguments);
			const ctx = this.getContext('2d');
			if (ctx) {
				const pixel = ctx.getImageData(0, 0, 1, 1);
				pixel.data[3] = pixel.data[3] ^ 1;
				ctx.putImageData(pixel, 0, 0);
			}
			return toDataURL.apply(this, arguments);
		};

		const toBlob = HTMLCanvasElement.prototype.toBlob;
		HTMLCanvasElement.prototype.toBlob = function() {
			const ctx = this.getContext('2d');
			if (ctx) {
				const pixel = ctx.getImageData(0, 0, 1, 1);
				pixel.data[3] = pixel.data[3] ^ 1;
				ctx.putImageData(pixel, 0, 0);
			}
			return toBlob.apply(this, arguments);
		};

		Object.defineProperty(navigator.connection || {}, 'rtt', {get: () => 50});

		(function() {
			window.__QUEUE_TOKEN_URL__ = null;
			const origAssign = window.location.assign;
			window.location.assign = function(url) {
				if (url && typeof url === 'string' && url.indexOf('queueittoken') !== -1) {
					window.__QUEUE_TOKEN_URL__ = url;
					return;
				}
				return origAssign.call(this, url);
			};
			const origReplace = window.location.replace;
			window.location.replace = function(url) {
				if (url && typeof url === 'string' && url.indexOf('queueittoken') !== -1) {
					window.__QUEUE_TOKEN_URL__ = url;
					return;
				}
				return origReplace.call(this, url);
			};
		})();
	`)

	if task.app.settings.StartTime != nil {
		now := time.Now()
		parts := strings.Split(*task.app.settings.StartTime, ":")
		if len(parts) >= 2 {
			hour, _ := strconv.Atoi(parts[0])
			minute, _ := strconv.Atoi(parts[1])
			target := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location())
			if wait := time.Until(target); wait > 0 {
				task.emitResult("working", fmt.Sprintf("ESPERANDO %dM", int(wait.Minutes())), "", "")
				if !task.sleep(wait) {
					return
				}
			}
		}
	}

	task.emitResult("working", "NAVEGANDO A FILA", "", "")

	navCtx, navCancel := context.WithTimeout(task.ctx, 60*time.Second)
	err = page.Context(navCtx).Navigate(task.app.settings.QueueURL)
	navCancel()
	if err != nil {
		task.emitResult("error", "ERROR", "", "navigate: "+err.Error())
		task.app.logError(task.TaskNumber, proxy, "navigate", err.Error())
		task.app.updateStat("failed")
		return
	}

	loadCtx, loadCancel := context.WithTimeout(task.ctx, 60*time.Second)
	_ = page.Context(loadCtx).WaitLoad()
	loadCancel()

	task.emitResult("working", "EN FILA", "", "")
	task.app.updateStat("entered")

	captchaSolved := false
	cookiesStored := false

	for {
		if task.cancelled() {
			return
		}

		interceptedResult, _ := page.Eval(`() => window.__QUEUE_TOKEN_URL__ || ''`)
		interceptedURL := ""
		if interceptedResult != nil {
			interceptedURL = interceptedResult.Value.Str()
		}

		if interceptedURL != "" {
			log.Printf("Task %d: INTERCEPTED queueittoken redirect: %s\n", task.TaskNumber, interceptedURL)
			tokenUrl := interceptedURL + task.app.settings.Param

			task.storeBrowserCookies(page, tokenUrl)
			task.QueueStatusString = "PASADO"
			task.emitResult("passed", "PASADO", "", tokenUrl)
			task.sendWebhook(interceptedURL)
			task.app.updateStat("passed")
			return
		}

		urlResult, err := page.Eval(`() => window.location.href`)
		if err != nil {
			if task.cancelled() {
				return
			}
			task.emitResult("error", "ERROR", "", "url eval: "+err.Error())
			task.app.logError(task.TaskNumber, proxy, "browser", "url eval: "+err.Error())
			task.app.updateStat("failed")
			return
		}
		currentURL := urlResult.Value.Str()

		if strings.Contains(currentURL, "queueittoken") {
			log.Printf("Task %d: queueittoken in URL (browser followed redirect): %s\n", task.TaskNumber, currentURL)
			tokenUrl := currentURL + task.app.settings.Param

			task.storeBrowserCookies(page, tokenUrl)
			task.QueueStatusString = "PASADO"
			task.emitResult("passed", "PASADO", "", tokenUrl)
			task.sendWebhook(currentURL)
			task.app.updateStat("passed")
			return
		}

		isQueuePage := strings.Contains(currentURL, "queue-it") ||
			strings.Contains(currentURL, "queue.puntoticket") ||
			strings.Contains(currentURL, "queue.")
		if !isQueuePage && !strings.Contains(currentURL, "about:blank") && !strings.Contains(currentURL, "chrome") {
			log.Printf("Task %d: left queue page, now at: %s\n", task.TaskNumber, currentURL)
			fullUrl := currentURL + task.app.settings.Param
			task.storeBrowserCookies(page, fullUrl)
			task.QueueStatusString = "PASADO"
			task.emitResult("passed", "PASADO", "", fullUrl)
			task.sendWebhook(currentURL)
			task.app.updateStat("passed")
			return
		}

		lowerURL := strings.ToLower(currentURL)
		if strings.Contains(lowerURL, "softblock") {
			log.Printf("Task %d: softblock detected, attempting reCAPTCHA recovery...\n", task.TaskNumber)
			task.emitResult("working", "SOFTBLOCK - RESOLVIENDO CAPTCHA", "", "")

			sbWaitCtx, sbWaitCancel := context.WithTimeout(task.ctx, 15*time.Second)
			_ = page.Context(sbWaitCtx).WaitLoad()
			sbWaitCancel()
			task.sleep(2 * time.Second)

			sbSiteKey, _ := page.Eval(`() => {
				let el = document.querySelector('[data-sitekey]');
				if (el) return el.getAttribute('data-sitekey');
				el = document.querySelector('.g-recaptcha');
				if (el) return el.getAttribute('data-sitekey');
				let scripts = document.querySelectorAll('script[src*="recaptcha"]');
				for (let s of scripts) {
					let m = s.src.match(/[?&]render=([^&]+)/);
					if (m) return m[1];
				}
				return '';
			}`)

			sk := ""
			if sbSiteKey != nil {
				sk = sbSiteKey.Value.Str()
			}
			if sk == "" {
				task.emitResult("softblock", "SOFTBLOCK", "", "")
				task.app.logError(task.TaskNumber, proxy, "softblock", "no sitekey found on softblock page")
				task.app.updateStat("softblock")
				return
			}

			log.Printf("Task %d: softblock reCAPTCHA siteKey=%s\n", task.TaskNumber, sk)
			sbToken, cerr := task.solveCaptchaAPI(sk, currentURL)
			if cerr != nil {
				task.emitResult("softblock", "SOFTBLOCK", "", "captcha error: "+cerr.Error())
				task.app.logError(task.TaskNumber, proxy, "softblock", "captcha: "+cerr.Error())
				task.app.updateStat("softblock")
				return
			}

			_, _ = page.Eval(`(token) => {
				document.querySelectorAll('[id*="g-recaptcha-response"]').forEach(el => {
					el.innerHTML = token;
					el.value = token;
				});
				if (typeof ___grecaptcha_cfg !== 'undefined' && ___grecaptcha_cfg.clients) {
					function findCallback(obj, depth) {
						if (depth > 10 || !obj) return;
						for (var key in obj) {
							if (typeof obj[key] === 'function' && key === 'callback') {
								obj[key](token);
								return true;
							}
							if (typeof obj[key] === 'object') {
								if (findCallback(obj[key], depth + 1)) return true;
							}
						}
					}
					for (var cid in ___grecaptcha_cfg.clients) {
						if (findCallback(___grecaptcha_cfg.clients[cid], 0)) break;
					}
				}
				let form = document.querySelector('form');
				if (form) form.submit();
				let btn = document.querySelector('button[type="submit"], input[type="submit"], .submit-btn, #submitButton');
				if (btn) btn.click();
			}`, sbToken)

			log.Printf("Task %d: softblock captcha solved and submitted\n", task.TaskNumber)
			task.emitResult("working", "CAPTCHA SOFTBLOCK RESUELTO", "", "")

			task.sleep(5 * time.Second)

			sbWaitCtx2, sbWaitCancel2 := context.WithTimeout(task.ctx, 15*time.Second)
			_ = page.Context(sbWaitCtx2).WaitLoad()
			sbWaitCancel2()

			captchaSolved = false
			continue
		}
		if strings.Contains(lowerURL, "afterevent") {
			task.emitResult("error", "EVENTO FINALIZADO", "", "")
			task.app.logError(task.TaskNumber, proxy, "event", "afterevent redirect")
			task.app.updateStat("failed")
			return
		}

		if !captchaSolved {
			hasRecaptcha, rerr := page.Eval(`() => !!(document.querySelector('[data-sitekey]') || document.querySelector('.g-recaptcha') || document.querySelector('#recaptcha'))`)
			if rerr == nil && hasRecaptcha.Value.Bool() {
				siteKeyResult, _ := page.Eval(`() => {
					let el = document.querySelector('[data-sitekey]');
					if (el) return el.getAttribute('data-sitekey');
					el = document.querySelector('.g-recaptcha');
					if (el) return el.getAttribute('data-sitekey');
					return '';
				}`)

				if siteKeyResult != nil {
					sk := siteKeyResult.Value.Str()
					if sk != "" {
						task.emitResult("working", "RESOLVIENDO CAPTCHA", "", "")
						log.Printf("Task %d: reCAPTCHA detected, siteKey=%s...\n", task.TaskNumber, sk[:min(8, len(sk))])

						token, cerr := task.solveCaptchaAPI(sk, currentURL)
						if cerr != nil {
							task.emitResult("error", "ERROR CAPTCHA", "", cerr.Error())
							task.app.logError(task.TaskNumber, proxy, "captcha", cerr.Error())
							task.app.updateStat("failed")
							return
						}

						_, _ = page.Eval(`(token) => {
							document.querySelectorAll('[id*="g-recaptcha-response"]').forEach(el => {
								el.innerHTML = token;
								el.value = token;
							});
							if (typeof ___grecaptcha_cfg !== 'undefined' && ___grecaptcha_cfg.clients) {
								function findCallback(obj, depth) {
									if (depth > 10 || !obj) return;
									for (var key in obj) {
										if (typeof obj[key] === 'function' && key === 'callback') {
											obj[key](token);
											return true;
										}
										if (typeof obj[key] === 'object') {
											if (findCallback(obj[key], depth + 1)) return true;
										}
									}
								}
								for (var cid in ___grecaptcha_cfg.clients) {
									if (findCallback(___grecaptcha_cfg.clients[cid], 0)) break;
								}
							}
						}`, token)

						captchaSolved = true
						log.Printf("Task %d: reCAPTCHA token injected\n", task.TaskNumber)
						task.emitResult("working", "CAPTCHA RESUELTO", "", "")
					}
				}
			}
		}

		if u, perr := url.Parse(currentURL); perr == nil {
			if qid := u.Query().Get("q"); qid != "" {
				task.QueueID = qid
			}
		}

		posResult, _ := page.Eval(`() => {
			let el = document.querySelector('#MainPart_lbUsersInLineAheadOfYou');
			if (el && el.textContent.trim()) return el.textContent.trim();
			el = document.querySelector('.queue-number, .users-in-line');
			if (el && el.textContent.trim()) return el.textContent.trim();
			return '';
		}`)

		if posResult != nil {
			pos := strings.TrimSpace(posResult.Value.Str())
			if pos != "" {
				queueLink := ""
				if task.QueueID != "" {
					queueLink = fmt.Sprintf("https://%s/?c=%s&e=%s&q=%s",
						task.app.parsedQueueUrl.Host, task.app.customerId, task.app.eventId, task.QueueID)
				}
				task.QueueStatusString = "Pos: " + pos
				task.emitResult("queue", "EN TURNO", pos, queueLink)

				if !cookiesStored {
					storeUrl := queueLink
					if storeUrl == "" {
						storeUrl = currentURL
					}
					task.storeBrowserCookies(page, storeUrl+task.app.settings.Param)
					cookiesStored = true
				}

				if task.app.settings.QueueFilter != nil {
					queuePlace, _ := strconv.Atoi(pos)
					if queuePlace > 0 && queuePlace <= *task.app.settings.QueueFilter && pos != "calculando..." {
						isPuntoticket := strings.Contains(task.app.parsedQueueUrl.Host, "puntoticket")
						if isPuntoticket {
							task.emitResult("queue", "CERCA · Pos "+pos, pos, "")
							task.sendWebhook(fmt.Sprintf("https://%s/?c=%s&e=%s&q=%s",
								task.app.parsedQueueUrl.Host, task.app.customerId, task.app.eventId, task.QueueID))
						}
					}
				}
			} else if !cookiesStored && task.QueueID != "" {
				queueLink := fmt.Sprintf("https://%s/?c=%s&e=%s&q=%s",
					task.app.parsedQueueUrl.Host, task.app.customerId, task.app.eventId, task.QueueID)
				task.storeBrowserCookies(page, queueLink+task.app.settings.Param)
				task.emitResult("queue", "EN TURNO", "", queueLink)
				cookiesStored = true
			}
		}

		_ = page.Mouse.MoveLinear(proto.Point{
			X: float64(100 + rand.Intn(1000)),
			Y: float64(80 + rand.Intn(500)),
		}, 8+rand.Intn(10))

		if rand.Intn(5) == 0 {
			_ = page.Mouse.Scroll(0, float64(-50+rand.Intn(100)), 3)
		}

		wait := 3 + rand.Intn(6)
		if !task.sleep(time.Duration(wait) * time.Second) {
			return
		}
	}
}

// ═══════════════════════════════════════════════════════
// Browser Cookie Export
// ═══════════════════════════════════════════════════════

func (task *Task) storeBrowserCookies(page *rod.Page, targetUrl string) {
	result, err := proto.NetworkGetAllCookies{}.Call(page)
	if err != nil {
		log.Printf("Task %d: error getting ALL browser cookies: %v\n", task.TaskNumber, err)
		return
	}

	log.Printf("Task %d: exported %d total cookies from browser\n", task.TaskNumber, len(result.Cookies))
	for _, c := range result.Cookies {
		log.Printf("Task %d:   cookie: %s=%s... (domain=%s path=%s)\n",
			task.TaskNumber, c.Name, c.Value[:min(20, len(c.Value))], c.Domain, c.Path)
	}

	var httpCookies []*http.Cookie
	for _, c := range result.Cookies {
		hc := &http.Cookie{
			Name:     c.Name,
			Value:    c.Value,
			Domain:   c.Domain,
			Path:     c.Path,
			Secure:   c.Secure,
			HttpOnly: c.HTTPOnly,
		}
		if c.Expires > 0 {
			hc.Expires = time.Unix(int64(c.Expires), 0)
		}
		switch c.SameSite {
		case proto.NetworkCookieSameSiteNone:
			hc.SameSite = http.SameSiteNoneMode
		case proto.NetworkCookieSameSiteLax:
			hc.SameSite = http.SameSiteLaxMode
		case proto.NetworkCookieSameSiteStrict:
			hc.SameSite = http.SameSiteStrictMode
		}
		httpCookies = append(httpCookies, hc)
	}

	task.app.storeTaskCookies(task.TaskNumber, httpCookies, targetUrl)
}

// ═══════════════════════════════════════════════════════
// Ticketomi Session Sharing
// ═══════════════════════════════════════════════════════

func generateToken(n int) string {
	const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	crand.Read(b)
	for i := range b {
		b[i] = chars[b[i]%byte(len(chars))]
	}
	return string(b)
}

func (app *App) storeTaskCookies(taskId int, cookies []*http.Cookie, targetUrl string) {
	if len(cookies) == 0 {
		return
	}

	app.taskCookiesMu.Lock()
	app.taskCookies[taskId] = &TaskCookieData{
		Cookies:   cookies,
		TargetUrl: targetUrl,
	}
	app.taskCookiesMu.Unlock()
}

func (app *App) handleShareCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "method not allowed", 405)
		return
	}

	var req struct {
		TaskId int `json:"taskId"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	app.taskCookiesMu.RLock()
	cookieData, ok := app.taskCookies[req.TaskId]
	app.taskCookiesMu.RUnlock()

	if !ok {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"error":   "No hay datos de sesión para esta tarea",
		})
		return
	}

	var sharedCookies []SharedCookie
	for _, c := range cookieData.Cookies {
		sc := SharedCookie{
			Name:     c.Name,
			Value:    c.Value,
			Domain:   c.Domain,
			Path:     c.Path,
			Secure:   c.Secure,
			HttpOnly: c.HttpOnly,
		}
		if sc.Path == "" {
			sc.Path = "/"
		}
		if !c.Expires.IsZero() {
			sc.ExpirationDate = float64(c.Expires.Unix())
		}
		switch c.SameSite {
		case http.SameSiteNoneMode:
			sc.SameSite = "none"
		case http.SameSiteLaxMode:
			sc.SameSite = "lax"
		case http.SameSiteStrictMode:
			sc.SameSite = "strict"
		}
		sharedCookies = append(sharedCookies, sc)
	}

	token := generateToken(16)
	session := &SharedSession{
		Cookies:   sharedCookies,
		TargetUrl: cookieData.TargetUrl,
		CreatedAt: time.Now(),
	}

	app.sharedMu.Lock()
	app.sharedSessions[token] = session
	app.sharedMu.Unlock()

	shareUrl := fmt.Sprintf("http://%s/s/%s", r.Host, token)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":  true,
		"shareUrl": shareUrl,
		"token":    token,
	})
}

func (app *App) handleShareGet(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/api/sessions/")
	if token == "" || token == r.URL.Path {
		http.Error(w, "token required", 400)
		return
	}

	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "x-extension-key, x-extension-version, Content-Type")
	if r.Method == "OPTIONS" {
		return
	}

	app.sharedMu.Lock()
	session, ok := app.sharedSessions[token]
	if !ok {
		app.sharedMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(404)
		json.NewEncoder(w).Encode(map[string]string{"code": "NOT_FOUND", "error": "El link no existe o ya expiró"})
		return
	}

	if time.Since(session.CreatedAt) > 30*time.Minute {
		delete(app.sharedSessions, token)
		app.sharedMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(410)
		json.NewEncoder(w).Encode(map[string]string{"code": "EXPIRED", "error": "El link ha expirado (30 min)"})
		return
	}

	app.sharedMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(session)
}

func (app *App) handleSharePage(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/s/")
	if token == "" {
		http.Error(w, "token required", 400)
		return
	}

	app.sharedMu.RLock()
	session, ok := app.sharedSessions[token]
	status := "valid"
	if !ok {
		status = "not_found"
	} else if time.Since(session.CreatedAt) > 30*time.Minute {
		status = "expired"
	}
	app.sharedMu.RUnlock()

	page := strings.Replace(shareHTML, "{{TOKEN}}", token, -1)
	page = strings.Replace(page, "{{STATUS}}", status, -1)
	page = strings.Replace(page, "{{API_BASE}}", "http://"+r.Host, -1)

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write([]byte(page))
}

func (app *App) cleanupSharedSessions() {
	for {
		time.Sleep(5 * time.Minute)
		app.sharedMu.Lock()
		for token, s := range app.sharedSessions {
			if time.Since(s.CreatedAt) > 35*time.Minute {
				delete(app.sharedSessions, token)
			}
		}
		app.sharedMu.Unlock()
	}
}

// ═══════════════════════════════════════════════════════
// Drop Runner (Purchase Automation)
// ═══════════════════════════════════════════════════════

func (app *App) runDropGeneration(ctx context.Context, taskCount int) {
	var wg sync.WaitGroup

	app.dropMu.RLock()
	cfg := app.dropConfig
	var account DropAccount
	var card DropCard
	for _, a := range app.dropAccounts {
		if a.ID == cfg.AccountID {
			account = a
			break
		}
	}
	for _, c := range app.dropCards {
		if c.ID == cfg.CardID {
			card = DropCard{
				ID: c.ID, Label: c.Label,
				Number: app.decrypt(c.Number), Expiry: c.Expiry,
				CVV: app.decrypt(c.CVV), Holder: c.Holder, Type: c.Type,
			}
			break
		}
	}
	app.dropMu.RUnlock()

	for i := 1; i <= taskCount; i++ {
		wg.Add(1)
		parts := strings.SplitN(app.proxies[i-1], ":", 4)
		if len(parts) < 4 {
			wg.Done()
			continue
		}

		taskNum := i
		go func() {
			defer wg.Done()
			app.runDropTask(ctx, taskNum, parts, cfg, account, card)
		}()
	}

	wg.Wait()

	app.dropMu.Lock()
	app.dropRunning = false
	app.dropStats.Status = "done"
	app.dropMu.Unlock()
	app.broadcast("dropStatus", map[string]interface{}{"running": false})
}

func newDropHTTPClient(proxy []string) *http.Client {
	jar, _ := cookiejar.New(nil)
	proxyURL, _ := url.Parse(fmt.Sprintf("http://%s:%s@%s:%s", proxy[2], proxy[3], proxy[0], proxy[1]))
	return &http.Client{
		Jar:     jar,
		Timeout: 20 * time.Second,
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: false,
		},
	}
}

func httpGet(ctx context.Context, client *http.Client, targetURL string) ([]byte, *http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "es-CL,es;q=0.9,en-US;q=0.8,en;q=0.7")
	resp, err := client.Do(req)
	if err != nil {
		return nil, resp, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return body, resp, err
}

func httpPost(ctx context.Context, client *http.Client, targetURL, contentType string, payload []byte) ([]byte, *http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", targetURL, bytes.NewReader(payload))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Accept-Language", "es-CL,es;q=0.9,en-US;q=0.8,en;q=0.7")
	resp, err := client.Do(req)
	if err != nil {
		return nil, resp, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return body, resp, err
}

func transferCookiesToBrowser(page *rod.Page, client *http.Client, storeURL string) {
	parsed, err := url.Parse(storeURL)
	if err != nil {
		return
	}
	cookies := client.Jar.Cookies(parsed)
	for _, c := range cookies {
		_, _ = proto.NetworkSetCookie{
			Name:   c.Name,
			Value:  c.Value,
			URL:    storeURL,
			Domain: parsed.Hostname(),
			Path:   "/",
		}.Call(page)
	}
}

func launchDropBrowser(proxy []string, headless bool) (*rod.Browser, *rod.Page, string, error) {
	proxyArg := "http://" + proxy[0] + ":" + proxy[1]

	extDir, err := os.MkdirTemp("", "dropauth_")
	if err != nil {
		return nil, nil, "", err
	}

	manifest := `{"version":"1.0.0","manifest_version":2,"name":"PA","permissions":["proxy","webRequest","webRequestBlocking","<all_urls>"],"background":{"scripts":["bg.js"]}}`
	bgJS := fmt.Sprintf(`chrome.webRequest.onAuthRequired.addListener(function(d){return{authCredentials:{username:"%s",password:"%s"}}},{urls:["<all_urls>"]},["blocking"]);`, proxy[2], proxy[3])
	os.WriteFile(extDir+"/manifest.json", []byte(manifest), 0644)
	os.WriteFile(extDir+"/bg.js", []byte(bgJS), 0644)

	l := launcher.New().
		Headless(headless).
		Set(flags.ProxyServer, proxyArg).
		Set(flags.Flag("disable-blink-features"), "AutomationControlled").
		Set(flags.Flag("disable-features"), "AutomationControlled,IsolateOrigins,site-per-process").
		Set(flags.Flag("no-first-run")).
		Set(flags.Flag("no-default-browser-check")).
		Set(flags.Flag("disable-infobars")).
		Set(flags.Flag("disable-background-timer-throttling")).
		Set(flags.Flag("disable-backgrounding-occluded-windows")).
		Set(flags.Flag("disable-renderer-backgrounding")).
		Set(flags.Flag("disable-ipc-flooding-protection")).
		Set(flags.Flag("lang"), "es-CL").
		Set(flags.Flag("load-extension"), extDir).
		Set(flags.Flag("disable-extensions-except"), extDir).
		Set(flags.Flag("window-size"), "1280,800")

	controlURL, err := l.Launch()
	if err != nil {
		os.RemoveAll(extDir)
		return nil, nil, "", err
	}

	browser := rod.New().ControlURL(controlURL)
	if err := browser.Connect(); err != nil {
		os.RemoveAll(extDir)
		return nil, nil, "", err
	}

	pages, _ := browser.Pages()
	var page *rod.Page
	if len(pages) > 0 {
		page = pages[0]
	} else {
		page, _ = browser.Page(proto.TargetCreateTarget{URL: ""})
	}

	chromeUA := "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	_ = proto.NetworkSetUserAgentOverride{
		UserAgent: chromeUA, AcceptLanguage: "es-CL,es;q=0.9,en-US;q=0.8,en;q=0.7", Platform: "Win32",
	}.Call(page)

	_, _ = page.EvalOnNewDocument(`
		Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
		if (!window.chrome) window.chrome = {};
		if (!window.chrome.runtime) window.chrome.runtime = {connect:function(){},sendMessage:function(){},onMessage:{addListener:function(){},removeListener:function(){}},id:undefined};
		Object.defineProperty(navigator, 'plugins', {get:()=>{const a=[{name:'Chrome PDF Plugin',filename:'internal-pdf-viewer',description:'Portable Document Format',length:1},{name:'Chrome PDF Viewer',filename:'mhjfbmdgcfjbbpaeojofohoefgiehjai',description:'',length:1},{name:'Native Client',filename:'internal-nacl-plugin',description:'',length:2}];a.item=i=>a[i];a.namedItem=n=>a.find(p=>p.name===n);a.refresh=()=>{};return a}});
		Object.defineProperty(navigator, 'languages', {get:()=>['es-CL','es','en-US','en']});
		Object.defineProperty(navigator, 'platform', {get:()=>'Win32'});
		Object.defineProperty(navigator, 'hardwareConcurrency', {get:()=>8});
		Object.defineProperty(navigator, 'deviceMemory', {get:()=>8});
		Object.defineProperty(navigator, 'maxTouchPoints', {get:()=>0});
	`)

	return browser, page, extDir, nil
}

func (app *App) runDropTask(ctx context.Context, taskNum int, proxy []string, cfg DropConfig, account DropAccount, card DropCard) {
	defer func() {
		if rec := recover(); rec != nil {
			app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "error", StatusText: fmt.Sprintf("panic: %v", rec), Store: cfg.Store})
			app.updateDropStat("failed")
		}
	}()

	app.updateDropStat("running")

	cancelled := func() bool {
		select {
		case <-ctx.Done():
			return true
		default:
			return false
		}
	}
	sleep := func(d time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
			return true
		}
	}

	client := newDropHTTPClient(proxy)

	if cfg.QueueURL != "" {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "ENTRANDO A FILA (HEADLESS)", Store: cfg.Store})

		qBrowser, qPage, qExtDir, err := launchDropBrowser(proxy, true)
		if err != nil {
			app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "error", StatusText: "QUEUE LAUNCH ERROR", Store: cfg.Store})
			app.updateDropStat("failed")
			return
		}

		navCtx, navCancel := context.WithTimeout(ctx, 60*time.Second)
		_ = qPage.Context(navCtx).Navigate(cfg.QueueURL)
		navCancel()
		loadCtx, loadCancel := context.WithTimeout(ctx, 60*time.Second)
		_ = qPage.Context(loadCtx).WaitLoad()
		loadCancel()

		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "queue", StatusText: "EN FILA", Store: cfg.Store})

		passed := false
		for {
			if cancelled() {
				qBrowser.Close()
				os.RemoveAll(qExtDir)
				return
			}
			urlResult, err := qPage.Eval(`() => window.location.href`)
			if err != nil {
				if cancelled() {
					qBrowser.Close()
					os.RemoveAll(qExtDir)
					return
				}
				app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "error", StatusText: "QUEUE ERROR", Store: cfg.Store})
				app.updateDropStat("failed")
				qBrowser.Close()
				os.RemoveAll(qExtDir)
				return
			}
			currentURL := urlResult.Value.Str()

			isQueuePage := strings.Contains(currentURL, "queue-it") ||
				strings.Contains(currentURL, "queue.") ||
				strings.Contains(currentURL, "about:blank")

			if !isQueuePage && !strings.Contains(currentURL, "chrome") {
				log.Printf("Drop Task %d: passed queue, now at: %s\n", taskNum, currentURL)
				app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "passed", StatusText: "PASÓ LA FILA", Store: cfg.Store, URL: currentURL})
				app.updateDropStat("passed")

				cookies, _ := qPage.Eval(`() => document.cookie`)
				if cookies != nil {
					cookieStr := cookies.Value.Str()
					parsedStore, _ := url.Parse(currentURL)
					if parsedStore != nil {
						for _, part := range strings.Split(cookieStr, ";") {
							part = strings.TrimSpace(part)
							eqIdx := strings.Index(part, "=")
							if eqIdx < 0 {
								continue
							}
							client.Jar.SetCookies(parsedStore, []*http.Cookie{{
								Name:  part[:eqIdx],
								Value: part[eqIdx+1:],
								Path:  "/",
							}})
						}
					}
				}

				allCookies, _ := proto.NetworkGetAllCookies{}.Call(qPage)
				if allCookies != nil {
					for _, c := range allCookies.Cookies {
						storeHost := "https://" + c.Domain
						if strings.HasPrefix(c.Domain, ".") {
							storeHost = "https://" + c.Domain[1:]
						}
						parsedC, _ := url.Parse(storeHost)
						if parsedC != nil {
							client.Jar.SetCookies(parsedC, []*http.Cookie{{
								Name:  c.Name,
								Value: c.Value,
								Path:  c.Path,
							}})
						}
					}
				}

				passed = true
				break
			}

			if strings.Contains(strings.ToLower(currentURL), "softblock") {
				app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "error", StatusText: "SOFTBLOCK", Store: cfg.Store})
				app.updateDropStat("failed")
				qBrowser.Close()
				os.RemoveAll(qExtDir)
				return
			}

			_ = qPage.Mouse.MoveLinear(proto.Point{X: float64(100 + rand.Intn(1000)), Y: float64(80 + rand.Intn(500))}, 8+rand.Intn(10))
			if !sleep(2*time.Second + time.Duration(rand.Intn(2))*time.Second) {
				qBrowser.Close()
				os.RemoveAll(qExtDir)
				return
			}
		}

		qBrowser.Close()
		os.RemoveAll(qExtDir)

		if !passed {
			return
		}
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "COMPRANDO (HTTP)", Store: cfg.Store})

	var purchaseErr error
	switch cfg.Store {
	case "bold":
		purchaseErr = app.purchaseBold(ctx, taskNum, cfg, account, card, proxy, client, cancelled, sleep)
	case "moredrops":
		purchaseErr = app.purchaseMoredrops(ctx, taskNum, cfg, account, card, proxy, client, cancelled, sleep)
	default:
		purchaseErr = fmt.Errorf("tienda no soportada: %s", cfg.Store)
	}

	if purchaseErr != nil {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "error", StatusText: "FALLO: " + purchaseErr.Error(), Store: cfg.Store})
		app.updateDropStat("failed")
		return
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "purchased", StatusText: "COMPRADO!", Store: cfg.Store})
	app.updateDropStat("purchased")

	if app.settings.WebhookURL != "" {
		payload := new(bytes.Buffer)
		json.NewEncoder(payload).Encode(map[string]interface{}{
			"embeds": []map[string]interface{}{{
				"title": fmt.Sprintf("DROP %s - COMPRADO!", strings.ToUpper(cfg.Store)),
				"color": 65280,
				"fields": []map[string]string{
					{"name": "Producto", "value": cfg.ProductURL},
					{"name": "Cuenta", "value": account.Email},
					{"name": "Task", "value": fmt.Sprintf("#%d", taskNum)},
				},
				"timestamp": time.Now().UTC().Format(time.RFC3339),
			}},
		})
		req, _ := http.NewRequest("POST", app.settings.WebhookURL, payload)
		req.Header.Set("Content-Type", "application/json")
		http.DefaultClient.Do(req)
	}
}

func (app *App) purchaseBold(ctx context.Context, taskNum int, cfg DropConfig, account DropAccount, card DropCard, proxy []string, client *http.Client, cancelled func() bool, sleep func(time.Duration) bool) error {
	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	handle := ""
	parts := strings.Split(strings.TrimRight(cfg.ProductURL, "/"), "/")
	if len(parts) > 0 {
		handle = parts[len(parts)-1]
		if idx := strings.Index(handle, "?"); idx >= 0 {
			handle = handle[:idx]
		}
	}
	if handle == "" {
		return fmt.Errorf("no se pudo extraer handle del producto")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "OBTENIENDO PRODUCTO", Store: cfg.Store})

	productBody, _, err := httpGet(ctx, client, fmt.Sprintf("https://bold.cl/products/%s.js", handle))
	if err != nil {
		return fmt.Errorf("error obteniendo producto: %v", err)
	}

	var product struct {
		Variants []struct {
			ID        int64  `json:"id"`
			Title     string `json:"title"`
			Option1   string `json:"option1"`
			Available bool   `json:"available"`
		} `json:"variants"`
	}
	if err := json.Unmarshal(productBody, &product); err != nil {
		return fmt.Errorf("error parseando producto: %v", err)
	}

	var variantID int64
	var variantTitle string
	for _, v := range product.Variants {
		if !v.Available {
			continue
		}
		title := strings.ToUpper(strings.TrimSpace(v.Title))
		opt1 := strings.ToUpper(strings.TrimSpace(v.Option1))
		for _, sz := range cfg.Sizes {
			szUp := strings.ToUpper(strings.TrimSpace(sz))
			if title == szUp || strings.Contains(title, szUp) || strings.Contains(title, "US "+szUp) ||
				opt1 == szUp || strings.Contains(opt1, szUp) || strings.Contains(opt1, "US "+szUp) {
				variantID = v.ID
				variantTitle = v.Title
				break
			}
		}
		if variantID != 0 {
			break
		}
	}
	if variantID == 0 {
		for _, v := range product.Variants {
			if v.Available {
				variantID = v.ID
				variantTitle = v.Title
				break
			}
		}
	}
	if variantID == 0 {
		return fmt.Errorf("no hay variantes disponibles")
	}

	log.Printf("Drop Task %d: Bold variant selected: %s (ID: %d)\n", taskNum, variantTitle, variantID)

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "AGREGANDO AL CARRO", Store: cfg.Store})

	cartPayload, _ := json.Marshal(map[string]interface{}{
		"items": []map[string]interface{}{
			{"id": variantID, "quantity": 1},
		},
	})
	cartBody, cartResp, err := httpPost(ctx, client, "https://bold.cl/cart/add.js", "application/json", cartPayload)
	if err != nil {
		return fmt.Errorf("error agregando al carro: %v", err)
	}
	if cartResp != nil && cartResp.StatusCode >= 400 {
		return fmt.Errorf("error carro HTTP %d: %s", cartResp.StatusCode, string(cartBody))
	}

	log.Printf("Drop Task %d: Bold cart add OK\n", taskNum)

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "ABRIENDO CHECKOUT", Store: cfg.Store})

	browser, page, extDir, err := launchDropBrowser(proxy, card.Number != "")
	if err != nil {
		return fmt.Errorf("error lanzando browser: %v", err)
	}
	defer browser.Close()
	defer os.RemoveAll(extDir)

	transferCookiesToBrowser(page, client, "https://bold.cl")

	navCtx, navCancel := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(navCtx).Navigate("https://bold.cl/checkout")
	navCancel()

	loadCtx, loadCancel := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(loadCtx).WaitLoad()
	loadCancel()
	sleep(500 * time.Millisecond)

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "LLENANDO CHECKOUT", Store: cfg.Store})

	_, _ = page.Eval(`(firstName, lastName, phone, rut, address, city, region, zip, email) => {
		function fill(sel, val) {
			let el = document.querySelector(sel);
			if (el && val && !el.value.trim()) {
				el.focus();
				el.value = val;
				el.dispatchEvent(new Event('input', {bubbles:true}));
				el.dispatchEvent(new Event('change', {bubbles:true}));
				el.dispatchEvent(new Event('blur', {bubbles:true}));
			}
		}
		function selectByText(sel, text) {
			let el = document.querySelector(sel);
			if (!el || !text) return;
			for (let opt of el.options) {
				if (opt.text.toLowerCase().includes(text.toLowerCase()) || opt.value.toLowerCase().includes(text.toLowerCase())) {
					el.value = opt.value;
					el.dispatchEvent(new Event('change', {bubbles:true}));
					return;
				}
			}
		}
		fill('input[name*="email"], #checkout_email, input[autocomplete="email"]', email);
		fill('input[name*="firstName"], input[name*="first_name"], #checkout_shipping_address_first_name', firstName);
		fill('input[name*="lastName"], input[name*="last_name"], #checkout_shipping_address_last_name', lastName);
		fill('input[name*="phone"], #checkout_shipping_address_phone', phone);
		fill('input[name*="rut"], input[placeholder*="RUT"], input[placeholder*="rut"]', rut);
		fill('input[name*="address1"], input[name*="address"], #checkout_shipping_address_address1', address);
		fill('input[name*="city"], #checkout_shipping_address_city', city);
		fill('input[name*="zip"], input[name*="postal"], #checkout_shipping_address_zip', zip);
		selectByText('select[name*="province"], select[name*="region"], #checkout_shipping_address_province', region);
		setTimeout(() => {
			let btn = document.querySelector('button[type="submit"], #continue_button, [data-step="contact_information"] button');
			if (btn) btn.click();
		}, 300);
	}`, account.FirstName, account.LastName, account.Phone, account.RUT, account.Address, account.City, account.Region, account.ZIP, account.Email)

	sleep(1500 * time.Millisecond)

	loadCtx2, loadCancel2 := context.WithTimeout(ctx, 15*time.Second)
	_ = page.Context(loadCtx2).WaitLoad()
	loadCancel2()

	if card.Number != "" {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "INGRESANDO PAGO", Store: cfg.Store})

		sleep(500 * time.Millisecond)

		_, _ = page.Eval(`(num, exp, cvv, holder) => {
			function fillFrame(doc) {
				function fill(sel, val) {
					let el = doc.querySelector(sel);
					if (el && val) { el.value = val; el.dispatchEvent(new Event('input', {bubbles:true})); el.dispatchEvent(new Event('change', {bubbles:true})); }
				}
				fill('input[name*="number"], input[placeholder*="Card number"], input[autocomplete="cc-number"]', num);
				fill('input[name*="name"], input[placeholder*="Name on card"], input[autocomplete="cc-name"]', holder);
				fill('input[name*="expiry"], input[placeholder*="Expiration"], input[autocomplete="cc-exp"]', exp);
				fill('input[name*="verification"], input[name*="cvv"], input[placeholder*="Security code"], input[autocomplete="cc-csc"]', cvv);
			}
			fillFrame(document);
			document.querySelectorAll('iframe').forEach(iframe => {
				try { fillFrame(iframe.contentDocument); } catch(e) {}
			});
		}`, card.Number, card.Expiry, card.CVV, card.Holder)

		sleep(500 * time.Millisecond)
	}

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "COMPLETANDO COMPRA", Store: cfg.Store})

	_, _ = page.Eval(`() => {
		let btn = document.querySelector('#checkout-pay-button, button[type="submit"]:last-of-type, .step__footer__continue-btn, [data-step] button[type="submit"]');
		if (btn) btn.click();
	}`)

	sleep(3 * time.Second)

	loadCtx3, loadCancel3 := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(loadCtx3).WaitLoad()
	loadCancel3()

	confirmResult, _ := page.Eval(`() => {
		let url = window.location.href;
		let body = document.body.innerText.toLowerCase();
		if (url.includes('thank_you') || url.includes('orders/') || body.includes('gracias') || body.includes('confirmado') || body.includes('thank you')) return 'success';
		if (body.includes('error') || body.includes('rechazad') || body.includes('declined')) return 'error';
		return 'unknown';
	}`)
	if confirmResult != nil && confirmResult.Value.Str() == "error" {
		return fmt.Errorf("pago rechazado")
	}

	return nil
}

func (app *App) purchaseMoredrops(ctx context.Context, taskNum int, cfg DropConfig, account DropAccount, card DropCard, proxy []string, client *http.Client, cancelled func() bool, sleep func(time.Duration) bool) error {
	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	if cfg.AutoLogin && account.Email != "" && account.Password != "" {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "LOGIN MOREDROPS (HTTP)", Store: cfg.Store})

		loginData := fmt.Sprintf("j_username=%s&j_password=%s", url.QueryEscape(account.Email), url.QueryEscape(account.Password))
		_, loginResp, err := httpPost(ctx, client, "https://www.moredrops.cl/j_spring_security_check", "application/x-www-form-urlencoded", []byte(loginData))
		if err != nil {
			log.Printf("Drop Task %d: Moredrops login error: %v\n", taskNum, err)
		} else {
			log.Printf("Drop Task %d: Moredrops login status: %d\n", taskNum, loginResp.StatusCode)
		}
	}

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "OBTENIENDO PRODUCTO", Store: cfg.Store})

	productBody, _, err := httpGet(ctx, client, cfg.ProductURL)
	if err != nil {
		return fmt.Errorf("error obteniendo producto: %v", err)
	}
	pageHTML := string(productBody)

	csrfToken := ""
	csrfRe := regexp.MustCompile(`name="CSRFToken"\s+value="([^"]+)"`)
	if m := csrfRe.FindStringSubmatch(pageHTML); len(m) > 1 {
		csrfToken = m[1]
	}
	if csrfToken == "" {
		csrfRe2 := regexp.MustCompile(`CSRFToken['"]\s*(?:value|content)\s*=\s*['"]([^'"]+)`)
		if m := csrfRe2.FindStringSubmatch(pageHTML); len(m) > 1 {
			csrfToken = m[1]
		}
	}
	if csrfToken == "" {
		csrfRe3 := regexp.MustCompile(`csrf[._-]?token['":\s]+['"]([^'"]+)`)
		if m := csrfRe3.FindStringSubmatch(strings.ToLower(pageHTML)); len(m) > 1 {
			csrfReUpper := regexp.MustCompile(`(?i)csrf[._-]?token['":\s]+['"]([^'"]+)`)
			if m2 := csrfReUpper.FindStringSubmatch(pageHTML); len(m2) > 1 {
				csrfToken = m2[1]
			}
		}
	}

	productCode := ""
	codeRe := regexp.MustCompile(`addToCartForm.*?productCodePost.*?value="([^"]+)"`)
	if m := codeRe.FindStringSubmatch(pageHTML); len(m) > 1 {
		productCode = m[1]
	}
	if productCode == "" {
		codeRe2 := regexp.MustCompile(`"productCode"\s*:\s*"([^"]+)"`)
		if m := codeRe2.FindStringSubmatch(pageHTML); len(m) > 1 {
			productCode = m[1]
		}
	}
	if productCode == "" {
		codeRe3 := regexp.MustCompile(`productCodePost.*?value="([^"]+)"`)
		if m := codeRe3.FindStringSubmatch(pageHTML); len(m) > 1 {
			productCode = m[1]
		}
	}

	if len(cfg.Sizes) > 0 {
		sizeCodeRe := regexp.MustCompile(`data-(?:product-code|variant|sku)="([^"]+)"[^>]*>([^<]*(?:US\s*)?[\d]+(?:\.[\d]+)?[^<]*)`)
		matches := sizeCodeRe.FindAllStringSubmatch(pageHTML, -1)
		for _, m := range matches {
			code := m[1]
			label := strings.ToUpper(strings.TrimSpace(m[2]))
			for _, sz := range cfg.Sizes {
				szUp := strings.ToUpper(strings.TrimSpace(sz))
				if strings.Contains(label, szUp) || strings.Contains(label, "US "+szUp) || label == szUp {
					productCode = code
					log.Printf("Drop Task %d: Moredrops size match: %s -> code %s\n", taskNum, label, code)
					break
				}
			}
			if productCode != "" && productCode == code {
				break
			}
		}

		if productCode == "" || len(matches) == 0 {
			variantRe := regexp.MustCompile(`['"]code['"]\s*:\s*['"]([^'"]+)['"].*?['"](?:size|talla|name)['"]\s*:\s*['"]([^'"]+)['"]`)
			vMatches := variantRe.FindAllStringSubmatch(pageHTML, -1)
			for _, m := range vMatches {
				code := m[1]
				label := strings.ToUpper(strings.TrimSpace(m[2]))
				for _, sz := range cfg.Sizes {
					szUp := strings.ToUpper(strings.TrimSpace(sz))
					if strings.Contains(label, szUp) || strings.Contains(label, "US "+szUp) {
						productCode = code
						log.Printf("Drop Task %d: Moredrops variant JSON match: %s -> code %s\n", taskNum, label, code)
						break
					}
				}
				if productCode != "" {
					break
				}
			}
		}
	}

	if productCode == "" {
		return fmt.Errorf("no se encontró código de producto")
	}

	log.Printf("Drop Task %d: Moredrops product code: %s, CSRF: %s\n", taskNum, productCode, csrfToken)

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "AGREGANDO AL CARRO (HTTP)", Store: cfg.Store})

	cartData := fmt.Sprintf("productCodePost=%s&qty=1", url.QueryEscape(productCode))
	if csrfToken != "" {
		cartData += "&CSRFToken=" + url.QueryEscape(csrfToken)
	}

	cartBody, cartResp, err := httpPost(ctx, client, "https://www.moredrops.cl/cart/add", "application/x-www-form-urlencoded", []byte(cartData))
	if err != nil {
		return fmt.Errorf("error agregando al carro: %v", err)
	}

	if cartResp != nil && cartResp.StatusCode >= 400 {
		ajaxCartData := cartData
		cartBody2, cartResp2, err2 := httpPost(ctx, client, "https://www.moredrops.cl/cart/add?ajax=true", "application/x-www-form-urlencoded", []byte(ajaxCartData))
		if err2 != nil || (cartResp2 != nil && cartResp2.StatusCode >= 400) {
			return fmt.Errorf("error carro HTTP %d: %s", cartResp.StatusCode, string(cartBody))
		}
		_ = cartBody2
	}
	_ = cartBody

	log.Printf("Drop Task %d: Moredrops cart add OK\n", taskNum)

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "ABRIENDO CHECKOUT", Store: cfg.Store})

	browser, page, extDir, err := launchDropBrowser(proxy, card.Number != "")
	if err != nil {
		return fmt.Errorf("error lanzando browser: %v", err)
	}
	defer browser.Close()
	defer os.RemoveAll(extDir)

	transferCookiesToBrowser(page, client, "https://www.moredrops.cl")

	navCtx, navCancel := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(navCtx).Navigate("https://www.moredrops.cl/checkout")
	navCancel()

	loadCtx, loadCancel := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(loadCtx).WaitLoad()
	loadCancel()
	sleep(500 * time.Millisecond)

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "LLENANDO DATOS", Store: cfg.Store})

	_, _ = page.Eval(`(firstName, lastName, phone, rut, address, city, region, zip) => {
		function fill(sel, val) {
			document.querySelectorAll(sel).forEach(el => {
				if (el && val && !el.value) { el.value = val; el.dispatchEvent(new Event('input', {bubbles:true})); el.dispatchEvent(new Event('change', {bubbles:true})); }
			});
		}
		function selectByText(sel, text) {
			document.querySelectorAll(sel).forEach(el => {
				if (!text) return;
				for (let opt of el.options) {
					if (opt.text.toLowerCase().includes(text.toLowerCase()) || opt.value.toLowerCase().includes(text.toLowerCase())) {
						el.value = opt.value;
						el.dispatchEvent(new Event('change', {bubbles:true}));
						return;
					}
				}
			});
		}
		fill('input[name*="firstName"], input[name*="first_name"]', firstName);
		fill('input[name*="lastName"], input[name*="last_name"]', lastName);
		fill('input[name*="phone"], input[name*="cellphone"]', phone);
		fill('input[name*="rut"], input[name*="documentNumber"]', rut);
		fill('input[name*="address1"], input[name*="address"], input[name*="line1"]', address);
		fill('input[name*="city"], input[name*="townCity"]', city);
		fill('input[name*="zip"], input[name*="postcode"], input[name*="postalCode"]', zip);
		selectByText('select[name*="region"], select[name*="province"]', region);
	}`, account.FirstName, account.LastName, account.Phone, account.RUT, account.Address, account.City, account.Region, account.ZIP)

	sleep(500 * time.Millisecond)

	hasCaptcha, _ := page.Eval(`() => !!(document.querySelector('[data-sitekey]') || document.querySelector('.g-recaptcha') || document.querySelector('#recaptcha'))`)
	if hasCaptcha != nil && hasCaptcha.Value.Bool() {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "RESOLVIENDO CAPTCHA", Store: cfg.Store})

		siteKeyResult, _ := page.Eval(`() => {
			let el = document.querySelector('[data-sitekey]');
			if (el) return el.getAttribute('data-sitekey');
			el = document.querySelector('.g-recaptcha');
			if (el) return el.getAttribute('data-sitekey');
			return '';
		}`)
		siteKey := ""
		if siteKeyResult != nil {
			siteKey = siteKeyResult.Value.Str()
		}
		if siteKey != "" {
			urlResult, _ := page.Eval(`() => window.location.href`)
			pageURL := ""
			if urlResult != nil {
				pageURL = urlResult.Value.Str()
			}

			solverTask := &Task{
				app: app, ctx: ctx, TaskNumber: taskNum,
				ProxyDeconstructed: proxy,
				UserAgent:          "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
			}
			captchaToken, cerr := solverTask.solveCaptchaAPI(siteKey, pageURL)
			if cerr == nil && captchaToken != "" {
				_, _ = page.Eval(`(token) => {
					document.querySelectorAll('[id*="g-recaptcha-response"]').forEach(el => { el.innerHTML = token; el.value = token; });
					if (typeof ___grecaptcha_cfg !== 'undefined' && ___grecaptcha_cfg.clients) {
						function findCb(obj, d) { if (d>10||!obj) return; for (var k in obj) { if (typeof obj[k]==='function'&&k==='callback'){obj[k](token);return true;} if(typeof obj[k]==='object'){if(findCb(obj[k],d+1))return true;}} }
						for (var c in ___grecaptcha_cfg.clients) { if (findCb(___grecaptcha_cfg.clients[c],0)) break; }
					}
				}`, captchaToken)
			}
		}
	}

	sleep(500 * time.Millisecond)

	_, _ = page.Eval(`() => {
		let btns = document.querySelectorAll('button[type="submit"], .checkout-next, .btn-primary');
		for (let b of btns) { if (b.offsetParent !== null) { b.click(); break; } }
	}`)

	sleep(2 * time.Second)

	loadCtx2, loadCancel2 := context.WithTimeout(ctx, 20*time.Second)
	_ = page.Context(loadCtx2).WaitLoad()
	loadCancel2()

	if card.Number != "" {
		app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "INGRESANDO PAGO", Store: cfg.Store})

		sleep(1 * time.Second)
		_, _ = page.Eval(`(num, exp, cvv, holder) => {
			function fill(sel, val) {
				document.querySelectorAll(sel).forEach(el => {
					if (el && val) { el.value = val; el.dispatchEvent(new Event('input', {bubbles:true})); el.dispatchEvent(new Event('change', {bubbles:true})); }
				});
			}
			fill('input[name*="cardNumber"], input[name*="card_number"], input[autocomplete="cc-number"]', num);
			fill('input[name*="nameOnCard"], input[name*="card_name"], input[autocomplete="cc-name"]', holder);
			fill('input[name*="expiryDate"], input[name*="card_expiry"], input[autocomplete="cc-exp"]', exp);
			fill('input[name*="cvv"], input[name*="securityCode"], input[name*="cvc"], input[autocomplete="cc-csc"]', cvv);
			document.querySelectorAll('iframe').forEach(iframe => {
				try {
					let doc = iframe.contentDocument;
					if (doc) {
						let inputs = doc.querySelectorAll('input');
						inputs.forEach(el => {
							let n = (el.name||el.placeholder||'').toLowerCase();
							if (n.includes('number')||n.includes('card')) el.value = num;
							else if (n.includes('expir')||n.includes('fecha')) el.value = exp;
							else if (n.includes('cvv')||n.includes('cvc')||n.includes('security')) el.value = cvv;
							else if (n.includes('name')||n.includes('holder')||n.includes('titular')) el.value = holder;
							el.dispatchEvent(new Event('input', {bubbles:true}));
						});
					}
				} catch(e) {}
			});
		}`, card.Number, card.Expiry, card.CVV, card.Holder)

		sleep(500 * time.Millisecond)
	}

	if cancelled() {
		return fmt.Errorf("cancelado")
	}

	app.addDropResult(DropResult{ID: taskNum, Time: time.Now().Format("15:04:05"), Status: "working", StatusText: "COMPLETANDO COMPRA", Store: cfg.Store})

	_, _ = page.Eval(`() => {
		let btns = document.querySelectorAll('#placeOrderForm button, button.place-order, button[type="submit"], .checkout-place-order');
		for (let b of btns) { if (b.offsetParent !== null) { b.click(); break; } }
	}`)

	sleep(3 * time.Second)

	loadCtx3, loadCancel3 := context.WithTimeout(ctx, 30*time.Second)
	_ = page.Context(loadCtx3).WaitLoad()
	loadCancel3()

	confirmResult, _ := page.Eval(`() => {
		let url = window.location.href;
		let body = document.body.innerText.toLowerCase();
		if (url.includes('confirmation') || url.includes('order-confirmation') || body.includes('gracias') || body.includes('pedido confirmado') || body.includes('compra exitosa')) return 'success';
		if (body.includes('error') || body.includes('rechazad') || body.includes('declined')) return 'error';
		return 'unknown';
	}`)
	if confirmResult != nil && confirmResult.Value.Str() == "error" {
		return fmt.Errorf("pago rechazado")
	}

	return nil
}

func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("cmd", "/c", "start", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	cmd.Start()
}

func main() {
	app := NewApp()
	if err := app.loadConfig(); err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", app.handleIndex)
	mux.HandleFunc("/events", app.handleEvents)
	mux.HandleFunc("/api/config", app.handleConfig)
	mux.HandleFunc("/api/state", app.handleState)
	mux.HandleFunc("/api/start", app.handleStart)
	mux.HandleFunc("/api/stop", app.handleStop)
	mux.HandleFunc("/api/clear", app.handleClear)
	mux.HandleFunc("/api/proxy-sets", app.handleProxySets)
	mux.HandleFunc("/api/logs", app.handleLogs)
	mux.HandleFunc("/api/share", app.handleShareCreate)
	mux.HandleFunc("/api/sessions/", app.handleShareGet)
	mux.HandleFunc("/s/", app.handleSharePage)

	mux.HandleFunc("/api/drops/accounts", app.handleDropAccounts)
	mux.HandleFunc("/api/drops/cards", app.handleDropCards)
	mux.HandleFunc("/api/drops/config", app.handleDropConfig)
	mux.HandleFunc("/api/drops/state", app.handleDropState)
	mux.HandleFunc("/api/drops/start", app.handleDropStart)
	mux.HandleFunc("/api/drops/stop", app.handleDropStop)
	mux.HandleFunc("/api/drops/clear", app.handleDropClear)
	mux.HandleFunc("/api/drops/code", app.handleDropCode)

	go app.cleanupSharedSessions()

	addr := ":3847"
	fmt.Println()
	fmt.Println("  ⚡ PuntoTicket Generator v2.0 (rod)")
	fmt.Printf("  Servidor en http://localhost%s\n", addr)
	fmt.Printf("  Proxies cargados: %d\n", len(app.proxies))
	fmt.Printf("  Evento: %s\n", app.eventId)
	fmt.Println("  Presiona Ctrl+C para detener")
	fmt.Println()

	go func() {
		time.Sleep(500 * time.Millisecond)
		openBrowser("http://localhost" + addr)
	}()

	log.Fatal(http.ListenAndServe(addr, mux))
}
