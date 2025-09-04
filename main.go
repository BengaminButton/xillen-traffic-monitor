package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"time"
)

var author = "t.me/Bengamin_Button t.me/XillenAdapter"

type TrafficData struct {
	Timestamp  time.Time `json:"timestamp"`
	SourceIP   string    `json:"source_ip"`
	DestIP     string    `json:"dest_ip"`
	SourcePort int       `json:"source_port"`
	DestPort   int       `json:"dest_port"`
	Protocol   string    `json:"protocol"`
	Bytes      int64     `json:"bytes"`
	Packets    int64     `json:"packets"`
	Duration   int64     `json:"duration_ms"`
}

type TrafficStats struct {
	TotalBytes      int64            `json:"total_bytes"`
	TotalPackets    int64            `json:"total_packets"`
	Connections     int64            `json:"connections"`
	TopSources      map[string]int64 `json:"top_sources"`
	TopDestinations map[string]int64 `json:"top_destinations"`
	Protocols       map[string]int64 `json:"protocols"`
	Ports           map[int]int64    `json:"ports"`
	StartTime       time.Time        `json:"start_time"`
	LastUpdate      time.Time        `json:"last_update"`
}

type TrafficMonitor struct {
	trafficData       []TrafficData
	stats             TrafficStats
	mu                sync.RWMutex
	config            Config
	alerts            []Alert
	activeConnections map[string]time.Time
	bandwidthLimits   map[string]int64
}

type Config struct {
	Interface      string `json:"interface"`
	Port           int    `json:"port"`
	LogFile        string `json:"log_file"`
	MaxLogSize     int64  `json:"max_log_size"`
	AlertThreshold int64  `json:"alert_threshold"`
	BandwidthLimit int64  `json:"bandwidth_limit"`
	EnableLogging  bool   `json:"enable_logging"`
	MonitorMode    string `json:"monitor_mode"`
}

type Alert struct {
	Timestamp time.Time `json:"timestamp"`
	Type      string    `json:"type"`
	Message   string    `json:"message"`
	Severity  string    `json:"severity"`
	SourceIP  string    `json:"source_ip"`
	DestIP    string    `json:"dest_ip"`
}

func NewTrafficMonitor() *TrafficMonitor {
	return &TrafficMonitor{
		trafficData:       make([]TrafficData, 0),
		alerts:            make([]Alert, 0),
		activeConnections: make(map[string]time.Time),
		bandwidthLimits:   make(map[string]int64),
		config: Config{
			Interface:      "eth0",
			Port:           8080,
			LogFile:        "traffic.log",
			MaxLogSize:     100 * 1024 * 1024,
			AlertThreshold: 1000,
			BandwidthLimit: 100 * 1024 * 1024,
			EnableLogging:  true,
			MonitorMode:    "passive",
		},
		stats: TrafficStats{
			TopSources:      make(map[string]int64),
			TopDestinations: make(map[string]int64),
			Protocols:       make(map[string]int64),
			Ports:           make(map[int]int64),
			StartTime:       time.Now(),
		},
	}
}

func (tm *TrafficMonitor) LoadConfig(filename string) error {
	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &tm.config)
}

func (tm *TrafficMonitor) SaveConfig(filename string) error {
	data, err := json.MarshalIndent(tm.config, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filename, data, 0644)
}

func (tm *TrafficMonitor) StartMonitoring() {
	fmt.Println("🔍 Запуск мониторинга трафика...")

	go tm.monitorNetworkInterface()
	go tm.processTrafficData()
	go tm.checkAlerts()
	go tm.cleanupOldData()

	fmt.Println("✅ Мониторинг трафика запущен")
}

func (tm *TrafficMonitor) monitorNetworkInterface() {
	for {
		interfaces, err := net.Interfaces()
		if err != nil {
			fmt.Printf("❌ Ошибка получения интерфейсов: %v\n", err)
			time.Sleep(5 * time.Second)
			continue
		}

		for _, iface := range interfaces {
			if iface.Name == tm.config.Interface {
				tm.monitorInterface(iface)
			}
		}

		time.Sleep(1 * time.Second)
	}
}

func (tm *TrafficMonitor) monitorInterface(iface net.Interface) {
	addrs, err := iface.Addrs()
	if err != nil {
		return
	}

	for _, addr := range addrs {
		if ipNet, ok := addr.(*net.IPNet); ok && !ipNet.IP.IsLoopback() {
			if ipNet.IP.To4() != nil {
				tm.simulateTraffic(ipNet.IP.String())
			}
		}
	}
}

func (tm *TrafficMonitor) simulateTraffic(ip string) {
	conn, err := net.Dial("tcp", "8.8.8.8:53")
	if err != nil {
		return
	}
	defer conn.Close()

	data := TrafficData{
		Timestamp:  time.Now(),
		SourceIP:   ip,
		DestIP:     "8.8.8.8",
		SourcePort: 12345,
		DestPort:   53,
		Protocol:   "tcp",
		Bytes:      int64(64 + (time.Now().UnixNano() % 1000)),
		Packets:    1,
		Duration:   int64(10 + (time.Now().UnixNano() % 100)),
	}

	tm.addTrafficData(data)
}

func (tm *TrafficMonitor) addTrafficData(data TrafficData) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tm.trafficData = append(tm.trafficData, data)

	if len(tm.trafficData) > 10000 {
		tm.trafficData = tm.trafficData[1000:]
	}

	tm.updateStats(data)
}

func (tm *TrafficMonitor) updateStats(data TrafficData) {
	tm.stats.TotalBytes += data.Bytes
	tm.stats.TotalPackets += data.Packets
	tm.stats.Connections++
	tm.stats.LastUpdate = time.Now()

	tm.stats.TopSources[data.SourceIP] += data.Bytes
	tm.stats.TopDestinations[data.DestIP] += data.Bytes
	tm.stats.Protocols[data.Protocol] += data.Packets
	tm.stats.Ports[data.DestPort] += data.Packets

	connectionKey := fmt.Sprintf("%s:%d->%s:%d", data.SourceIP, data.SourcePort, data.DestIP, data.DestPort)
	tm.activeConnections[connectionKey] = time.Now()
}

func (tm *TrafficMonitor) processTrafficData() {
	for {
		time.Sleep(5 * time.Second)

		tm.mu.Lock()
		if len(tm.trafficData) > 0 {
			recentData := tm.trafficData[len(tm.trafficData)-100:]
			tm.mu.Unlock()

			tm.analyzeTraffic(recentData)
		} else {
			tm.mu.Unlock()
		}
	}
}

func (tm *TrafficMonitor) analyzeTraffic(data []TrafficData) {
	for _, d := range data {
		if d.Bytes > tm.config.AlertThreshold {
			tm.createAlert("high_bandwidth", fmt.Sprintf("Высокий трафик: %d байт", d.Bytes), "warning", d.SourceIP, d.DestIP)
		}

		if d.Duration > 30000 {
			tm.createAlert("long_connection", fmt.Sprintf("Долгое соединение: %d мс", d.Duration), "info", d.SourceIP, d.DestIP)
		}

		if d.Protocol == "tcp" && d.DestPort == 22 {
			tm.createAlert("ssh_connection", "SSH соединение", "info", d.SourceIP, d.DestIP)
		}
	}
}

func (tm *TrafficMonitor) createAlert(alertType, message, severity, sourceIP, destIP string) {
	alert := Alert{
		Timestamp: time.Now(),
		Type:      alertType,
		Message:   message,
		Severity:  severity,
		SourceIP:  sourceIP,
		DestIP:    destIP,
	}

	tm.mu.Lock()
	tm.alerts = append(tm.alerts, alert)
	if len(tm.alerts) > 1000 {
		tm.alerts = tm.alerts[100:]
	}
	tm.mu.Unlock()

	if tm.config.EnableLogging {
		tm.logAlert(alert)
	}
}

func (tm *TrafficMonitor) logAlert(alert Alert) {
	logMessage := fmt.Sprintf("[%s] [%s] %s: %s (%s -> %s)\n",
		alert.Timestamp.Format("2006-01-02 15:04:05"),
		alert.Severity,
		alert.Type,
		alert.Message,
		alert.SourceIP,
		alert.DestIP)

	file, err := os.OpenFile(tm.config.LogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	file.WriteString(logMessage)
}

func (tm *TrafficMonitor) checkAlerts() {
	for {
		time.Sleep(10 * time.Second)

		tm.mu.RLock()
		recentAlerts := make([]Alert, 0)
		for _, alert := range tm.alerts {
			if time.Since(alert.Timestamp) < 5*time.Minute {
				recentAlerts = append(recentAlerts, alert)
			}
		}
		tm.mu.RUnlock()

		if len(recentAlerts) > 10 {
			fmt.Printf("⚠️  Обнаружено %d предупреждений за последние 5 минут\n", len(recentAlerts))
		}
	}
}

func (tm *TrafficMonitor) cleanupOldData() {
	for {
		time.Sleep(1 * time.Minute)

		tm.mu.Lock()
		cutoff := time.Now().Add(-1 * time.Hour)

		newData := make([]TrafficData, 0)
		for _, data := range tm.trafficData {
			if data.Timestamp.After(cutoff) {
				newData = append(newData, data)
			}
		}
		tm.trafficData = newData

		for key, timestamp := range tm.activeConnections {
			if timestamp.Before(cutoff) {
				delete(tm.activeConnections, key)
			}
		}
		tm.mu.Unlock()
	}
}

func (tm *TrafficMonitor) ShowStatistics() {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	uptime := time.Since(tm.stats.StartTime)

	fmt.Println("\n=== СТАТИСТИКА ТРАФИКА ===")
	fmt.Printf("Автор: %s\n", author)
	fmt.Printf("Время работы: %v\n", uptime)
	fmt.Printf("Всего байт: %d\n", tm.stats.TotalBytes)
	fmt.Printf("Всего пакетов: %d\n", tm.stats.TotalPackets)
	fmt.Printf("Соединений: %d\n", tm.stats.Connections)
	fmt.Printf("Активных соединений: %d\n", len(tm.activeConnections))
	fmt.Printf("Предупреждений: %d\n", len(tm.alerts))
	fmt.Printf("Последнее обновление: %s\n", tm.stats.LastUpdate.Format("15:04:05"))

	fmt.Println("\nТОП ИСТОЧНИКИ:")
	for ip, bytes := range tm.stats.TopSources {
		if bytes > 1000 {
			fmt.Printf("  %s: %d байт\n", ip, bytes)
		}
	}

	fmt.Println("\nТОП НАЗНАЧЕНИЯ:")
	for ip, bytes := range tm.stats.TopDestinations {
		if bytes > 1000 {
			fmt.Printf("  %s: %d байт\n", ip, bytes)
		}
	}

	fmt.Println("\nПРОТОКОЛЫ:")
	for protocol, packets := range tm.stats.Protocols {
		fmt.Printf("  %s: %d пакетов\n", protocol, packets)
	}
}

func (tm *TrafficMonitor) ShowAlerts() {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	fmt.Println("\n=== ПРЕДУПРЕЖДЕНИЯ ===")
	if len(tm.alerts) == 0 {
		fmt.Println("Предупреждений нет")
		return
	}

	recentAlerts := tm.alerts
	if len(recentAlerts) > 20 {
		recentAlerts = recentAlerts[len(recentAlerts)-20:]
	}

	for _, alert := range recentAlerts {
		fmt.Printf("[%s] [%s] %s: %s\n",
			alert.Timestamp.Format("15:04:05"),
			alert.Severity,
			alert.Type,
			alert.Message)
	}
}

func (tm *TrafficMonitor) ShowActiveConnections() {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	fmt.Println("\n=== АКТИВНЫЕ СОЕДИНЕНИЯ ===")
	if len(tm.activeConnections) == 0 {
		fmt.Println("Активных соединений нет")
		return
	}

	for connection, timestamp := range tm.activeConnections {
		duration := time.Since(timestamp)
		fmt.Printf("  %s (активно %v)\n", connection, duration.Truncate(time.Second))
	}
}

func (tm *TrafficMonitor) ExportData(filename string) error {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	exportData := map[string]interface{}{
		"metadata": map[string]interface{}{
			"author":     author,
			"timestamp":  time.Now().Format(time.RFC3339),
			"version":    "2.0.0",
			"statistics": tm.stats,
		},
		"traffic_data": tm.trafficData,
		"alerts":       tm.alerts,
	}

	jsonData, err := json.MarshalIndent(exportData, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(filename, jsonData, 0644)
}

func (tm *TrafficMonitor) InteractiveMode() {
	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Println("\n📊 Xillen Traffic Monitor")
		fmt.Printf("👨‍💻 Автор: %s\n", author)
		fmt.Println("\nОпции:")
		fmt.Println("1. Показать статистику")
		fmt.Println("2. Показать предупреждения")
		fmt.Println("3. Показать активные соединения")
		fmt.Println("4. Экспорт данных")
		fmt.Println("5. Настройки")
		fmt.Println("6. Очистить данные")
		fmt.Println("7. Запустить мониторинг")
		fmt.Println("8. Остановить мониторинг")
		fmt.Println("0. Выход")

		fmt.Print("\nВыберите опцию: ")
		scanner.Scan()
		choice := scanner.Text()

		switch choice {
		case "1":
			tm.ShowStatistics()

		case "2":
			tm.ShowAlerts()

		case "3":
			tm.ShowActiveConnections()

		case "4":
			fmt.Print("Введите имя файла: ")
			scanner.Scan()
			filename := scanner.Text()
			if err := tm.ExportData(filename); err != nil {
				fmt.Printf("❌ Ошибка экспорта: %v\n", err)
			} else {
				fmt.Printf("✅ Данные экспортированы в %s\n", filename)
			}

		case "5":
			tm.showSettings(scanner)

		case "6":
			tm.clearData()

		case "7":
			tm.StartMonitoring()

		case "8":
			fmt.Println("🛑 Мониторинг остановлен")

		case "0":
			fmt.Println("👋 До свидания!")
			return

		default:
			fmt.Println("❌ Неверный выбор")
		}
	}
}

func (tm *TrafficMonitor) showSettings(scanner *bufio.Scanner) {
	fmt.Printf("\n=== НАСТРОЙКИ ===\n")
	fmt.Printf("Интерфейс: %s\n", tm.config.Interface)
	fmt.Printf("Порт: %d\n", tm.config.Port)
	fmt.Printf("Файл логов: %s\n", tm.config.LogFile)
	fmt.Printf("Порог предупреждений: %d\n", tm.config.AlertThreshold)
	fmt.Printf("Лимит пропускной способности: %d\n", tm.config.BandwidthLimit)
	fmt.Printf("Логирование: %t\n", tm.config.EnableLogging)
	fmt.Printf("Режим мониторинга: %s\n", tm.config.MonitorMode)
}

func (tm *TrafficMonitor) clearData() {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tm.trafficData = make([]TrafficData, 0)
	tm.alerts = make([]Alert, 0)
	tm.activeConnections = make(map[string]time.Time)

	tm.stats = TrafficStats{
		TopSources:      make(map[string]int64),
		TopDestinations: make(map[string]int64),
		Protocols:       make(map[string]int64),
		Ports:           make(map[int]int64),
		StartTime:       time.Now(),
	}

	fmt.Println("✅ Данные очищены")
}

func main() {
	fmt.Println(author)

	monitor := NewTrafficMonitor()

	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "start":
			monitor.StartMonitoring()
			select {}
		case "config":
			if len(os.Args) > 2 {
				monitor.LoadConfig(os.Args[2])
			}
		}
	}

	monitor.InteractiveMode()
}
