package main

import (
	"bufio"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// LogMessage represents a log structure sent through our channel
type LogMessage struct {
	ServerName string `json:"server_name"`
	Content    string `json:"content"`
}

// Global variables for handling WebSocket clients safely
var (
	clients   = make(map[*websocket.Conn]bool) // Map tracking all active connections
	clientsMu sync.Mutex                       // Protects the clients map from concurrent read/write crashes
	upgrader  = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true // Allow connections from anywhere
		},
	}
)

func main() {
	logChannel := make(chan LogMessage)

	logFiles := []string{
		"logs/server1.log",
		"logs/server2.log",
		"logs/server3.log",
	}

	fmt.Println("🦆 Quack Engine starting...")

	// 1. Spin up the background Goroutines to watch files
	for _, filename := range logFiles {
		go watchFile(filename, logChannel)
	}

	// 2. Spin up a background broadcast loop
	// This pulls logs out of logChannel and shoots them to ALL connected WebSocket clients
	go broadcastLogs(logChannel)

	// 3. Set up the Gin Web Server
	gin.SetMode(gin.DebugMode)
	r := gin.Default()

	// 🆕 Serve our dashboard frontend file directly on the root path
	r.StaticFile("/", "./index.html")

	// WebSocket Endpoint
	r.GET("/stream", handleConnections)

	fmt.Println("🦆 Quack Engine online! Server running on http://localhost:8080")
	_ = r.Run(":8080")
}

// handleConnections upgrades incoming HTTP requests to WebSocket protocol
func handleConnections(c *gin.Context) {
	ws, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		fmt.Printf("WebSocket upgrade error: %v\n", err)
		return
	}
	defer ws.Close()

	// Register new client safely using the Mutex lock
	clientsMu.Lock()
	clients[ws] = true
	clientsMu.Unlock()

	fmt.Println("🆕 A dashboard client connected to Quack!")

	// Keep the connection open and listen for client disconnecting
	for {
		_, _, err := ws.ReadMessage()
		if err != nil {
			// Client disconnected, clean them up safely
			clientsMu.Lock()
			delete(clients, ws)
			clientsMu.Unlock()
			fmt.Println("❌ A dashboard client disconnected.")
			break
		}
	}
}

// broadcastLogs listens to the central log channel and fan-outs messages to all clients
func broadcastLogs(ch chan LogMessage) {
	for msg := range ch {
		// 1. Strip hidden null bytes (\x00) and trim typical trailing whitespace/newlines
		msg.Content = strings.ReplaceAll(msg.Content, "\x00", "")
		msg.Content = strings.TrimSpace(msg.Content)

		if msg.Content == "" {
			continue // Skip blank lines entirely!
		}

		// Send to everyone connected
		clientsMu.Lock()
		for client := range clients {
			err := client.WriteJSON(msg)
			if err != nil {
				fmt.Printf("Error sending JSON to client: %v\n", err)
				client.Close()
				delete(clients, client)
			}
		}
		clientsMu.Unlock()

		// Still print to our server console so we can see it working locally
		fmt.Printf("[%s] ➡️ %s\n", msg.ServerName, msg.Content)
	}
}

// watchFile opens a file and acts like a local tail -f stream
// watchFile opens a file and acts like a local tail -f stream
func watchFile(filename string, ch chan LogMessage) {
	var lastSize int64

	// Get initial file size so we only read future logs
	if info, err := os.Stat(filename); err == nil {
		lastSize = info.Size()
	}

	for {
		time.Sleep(300 * time.Millisecond) // Poll every 300ms

		info, err := os.Stat(filename)
		if err != nil {
			continue
		}

		currentSize := info.Size()

		// If the file shrank (e.g., cleared out), reset our tracker
		if currentSize < lastSize {
			lastSize = currentSize
			continue
		}

		// If the file size grew, something new was written!
		if currentSize > lastSize {
			file, err := os.Open(filename)
			if err != nil {
				continue
			}

			// Seek directly to where we left off last time
			_, _ = file.Seek(lastSize, 0)

			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Text()
				if strings.TrimSpace(line) != "" {
					ch <- LogMessage{
						ServerName: filename,
						Content:    line,
					}
				}
			}
			file.Close()
			lastSize = currentSize // Update our cursor pointer
		}
	}
}
