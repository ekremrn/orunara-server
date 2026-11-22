package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-co-op/gocron/v2"

	"orunara.local/server/internal/platform"
)

func run() error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var cmd []string
	sample, machine := false, false
	for _, a := range os.Args[1:] {
		switch a {
		case "--sample":
			sample = true
		case "--json":
			machine = true
		default:
			cmd = append(cmd, a)
		}
	}
	if len(cmd) == 0 {
		return errors.New("use serve, scheduler, fixture, data discover|bootstrap|sync|validate|repair|report, scenarios build|verify or jobs status")
	}
	p, e := platform.Open(platform.Env("ORUNARA_STATE", "state"))
	if e != nil {
		return e
	}
	defer p.DB.Close()
	name := strings.Join(cmd, " ")
	switch name {
	case "serve":
		srv := &http.Server{Addr: platform.Env("LISTEN", "127.0.0.1:8080"), Handler: p.Handler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second}
		go func() {
			<-ctx.Done()
			stop, c := context.WithTimeout(context.Background(), 5*time.Second)
			defer c()
			srv.Shutdown(stop)
		}()
		slog.Info("listening", "address", srv.Addr)
		e = srv.ListenAndServe()
		if errors.Is(e, http.ErrServerClosed) {
			return nil
		}
		return e
	case "scheduler":
		s, e := gocron.NewScheduler()
		if e != nil {
			return e
		}
		defer s.Shutdown()
		_, e = s.NewJob(gocron.DurationJob(6*time.Hour), gocron.NewTask(func() {
			var sample bool
			if err := p.DB.QueryRow("SELECT COALESCE(json_extract(details,'$.Sample'),0) FROM job_runs WHERE name='data bootstrap' ORDER BY id DESC LIMIT 1").Scan(&sample); err == nil {
				p.Run(ctx, "data sync", sample)
			}
		}))
		if e != nil {
			return e
		}
		s.Start()
		<-ctx.Done()
		return nil
	case "jobs status", "data report":
		v, e := p.Status(name == "jobs status")
		if e != nil {
			return e
		}
		if machine {
			return json.NewEncoder(os.Stdout).Encode(v)
		}
		for _, row := range v {
			if name == "jobs status" {
				summary, _ := row["details"].(platform.Report)
				fmt.Printf("#%v  %v  %v  %v  ok=%d failed=%d bytes=%d  %s\n", row["id"], row["started"], row["result"], row["name"], summary.Success, summary.Failures, summary.Bytes, summary.Checkpoint)
			} else {
				fmt.Printf("%v  %v  eligible=%v  %v/%v segments verified  %v bytes  checkpoint=%v\n", row["id"], row["origin"], row["eligible"], row["verified"], row["planned"], row["bytes"], row["checkpoint"])
			}
		}
		if len(v) == 0 {
			fmt.Println("No records yet.")
		}
		return nil
	default:
		r, e := p.Run(ctx, name, sample)
		if machine {
			json.NewEncoder(os.Stdout).Encode(r)
		} else {
			fmt.Printf("%s: %d successes, %d failures, %d exclusions, %d archive bytes transferred, %d planned bytes, %d free bytes\n", name, r.Success, r.Failures, r.Excluded, r.Bytes, r.PlannedBytes, r.FreeBytes)
			for _, d := range r.Details {
				fmt.Println(d)
			}
		}
		return e
	}
}
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if e := run(); e != nil {
		slog.Error("command failed", "error", e)
		os.Exit(1)
	}
}
