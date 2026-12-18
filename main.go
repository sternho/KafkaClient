// Command kafkaclient is a portable Kafka GUI: a single executable that
// serves a web UI on localhost and opens it in the default browser.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/kafka"
	"github.com/sternho/kafkaclient/internal/server"
	"github.com/sternho/kafkaclient/web"
)

var version = "dev"

const defaultPort = 9871

func main() {
	port := flag.Int("port", defaultPort, "port to listen on (0 = any free port; falls back to a free port if busy)")
	cfgPath := flag.String("config", "", "config file (default: config.yaml next to the executable)")
	noBrowser := flag.Bool("no-browser", false, "do not open the browser")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("kafkaclient", version)
		return
	}
	if *cfgPath == "" {
		*cfgPath = config.DefaultPath()
	}
	store, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}

	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)))
	if err != nil && *port != 0 {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		fatal(err)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port

	tok := make([]byte, 16)
	_, _ = rand.Read(tok)
	token := hex.EncodeToString(tok)

	mgr := kafka.NewManager(store)
	srv := &server.Server{Store: store, Manager: mgr, Token: token, Version: version, Static: web.FS(), Port: strconv.Itoa(actualPort)}
	httpSrv := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}

	url := fmt.Sprintf("http://127.0.0.1:%d/#token=%s", actualPort, token)
	fmt.Printf("KafkaClient %s\n", version)
	fmt.Printf("Config: %s\n", store.Path())
	for _, w := range store.Warnings {
		fmt.Println("Warning:", w)
	}
	fmt.Printf("\nOpen this link in your browser:\n  %s\n\nKeep this window open while you use the app. Press Ctrl+C to quit.\n", url)

	if !*noBrowser {
		go func() {
			time.Sleep(300 * time.Millisecond)
			if err := openBrowser(url); err != nil {
				log.Printf("could not open browser: %v", err)
			}
		}()
	}

	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	fmt.Println("Shutting down...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	mgr.CloseAll()
}

func openBrowser(url string) error {
	switch runtime.GOOS {
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
	case "darwin":
		return exec.Command("open", url).Start()
	default:
		return exec.Command("xdg-open", url).Start()
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "Error:", err)
	if runtime.GOOS == "windows" {
		fmt.Fprintln(os.Stderr, "Press Enter to exit.")
		_, _ = fmt.Scanln()
	}
	os.Exit(1)
}
