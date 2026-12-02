package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

type Server struct {
	mu      sync.Mutex
	clients map[net.Conn]string
}

func NewServer() *Server {
	return &Server{
		clients: make(map[net.Conn]string),
	}
}

func (s *Server) addClient(conn net.Conn) string {
	addr := conn.RemoteAddr().String()

	s.mu.Lock()
	s.clients[conn] = addr
	s.mu.Unlock()

	fmt.Printf("[ПІДКЛЮЧЕННЯ] Новий клієнт підключився: %s\n", addr)
	s.broadcast(fmt.Sprintf("[СИСТЕМА] Підключився новий клієнт: %s\n", addr), conn)

	return addr
}

func (s *Server) removeClient(conn net.Conn, addr string) {
	s.mu.Lock()
	delete(s.clients, conn)
	s.mu.Unlock()

	_ = conn.Close()
	fmt.Printf("[ВІДКЛЮЧЕННЯ] Клієнт відключився: %s\n", addr)
	s.broadcast(fmt.Sprintf("[СИСТЕМА] Клієнт відключився: %s\n", addr), nil)
}

func (s *Server) broadcast(message string, exclude net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for client := range s.clients {
		if client == exclude {
			continue
		}
		_, _ = client.Write([]byte(message))
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	addr := s.addClient(conn)
	defer s.removeClient(conn, addr)

	_, _ = conn.Write([]byte("[СЕРВЕР] Ласкаво просимо! Команди: ECHO <текст>, TIME, BROADCAST <текст>, MSG <текст>, CLOSE, QUIT\n"))

	reader := bufio.NewReader(conn)
	for {
		rawLine, err := reader.ReadString('\n')
		if err != nil {
			return
		}

		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, " ", 2)
		cmd := strings.ToUpper(parts[0])
		arg := ""
		if len(parts) > 1 {
			arg = strings.TrimSpace(parts[1])
		}

		switch cmd {
		case "ECHO":
			if arg == "" {
				_, _ = conn.Write([]byte("[ПОМИЛКА] Вкажіть текст: ECHO <повідомлення>\n"))
				continue
			}
			_, _ = conn.Write([]byte(fmt.Sprintf("[ECHO]: %s\n", arg)))

		case "TIME":
			_, _ = conn.Write([]byte(fmt.Sprintf("[TIME]: %s\n", time.Now().Format(time.RFC3339))))

		case "BROADCAST", "MSG":
			if arg == "" {
				_, _ = conn.Write([]byte("[ПОМИЛКА] Вкажіть текст: BROADCAST <повідомлення>\n"))
				continue
			}
			fmt.Printf("[РОЗСИЛКА] Від %s -> %q\n", addr, arg)
			s.broadcast(fmt.Sprintf("[СПОВІЩЕННЯ від %s]: %s\n", addr, arg), conn)
			_, _ = conn.Write([]byte("[СЕРВЕР] Повідомлення успішно розіслано.\n"))

		case "CLOSE", "QUIT":
			_, _ = conn.Write([]byte("[СЕРВЕР] До побачення! З'єднання закрито.\n"))
			return

		default:
			_, _ = conn.Write([]byte("[ПОМИЛКА] Невідома команда. Доступні команди: ECHO <текст>, TIME, BROADCAST <текст>, MSG <текст>, CLOSE, QUIT\n"))
		}
	}
}

func main() {
	const port = ":9000"

	listener, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Не вдалося відкрити TCP-порт %s: %v", port, err)
	}
	defer listener.Close()

	server := NewServer()

	fmt.Println("=== Мережевий TCP-сервер команд і розсилки (порт 9000) ===")
	fmt.Println("[СЕРВЕР] TCP-слухач успішно відкрито на порту 9000")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("[ПОМИЛКА] Помилка прийняття з'єднання: %v", err)
			continue
		}
		go server.handleConnection(conn)
	}
}
