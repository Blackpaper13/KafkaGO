package main

import (
	"bytes"
	"context"
	"fmt"
	"image/color"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/dialog"
	"fyne.io/fyne/v2/layout"
	"fyne.io/fyne/v2/widget"
	"github.com/segmentio/kafka-go"
)

// --- DATA MODELS ---
type WorkerUpdate struct {
	WorkerID int
	State    string
	Message  string
}

type WorkerRow struct {
	ID        int
	Name      string
	Delay     int
	Cancel    context.CancelFunc
	Container *fyne.Container
	Status    *widget.Label
	Box       *canvas.Rectangle
	Logs      *widget.Label
	NameLabel *widget.Label
}

func main() {
	// 1. LOGGING SETUP (File & Terminal)
	today := time.Now().Format("2006-01-02")
	logFileName := fmt.Sprintf("warehouse_%s.log", today)
	f, _ := os.OpenFile(logFileName, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	wrt := io.MultiWriter(os.Stdout, f)
	slog.SetDefault(slog.New(slog.NewJSONHandler(wrt, nil)))

	// 2. CONFIGURATION
	const (
		KafkaURL   = "localhost:9092"
		Topic      = "warehouse-stock"
		GroupID    = "warehouse-service-v1"
		TargetAPI  = "http://localhost:8081/apipgdcsor"
		MaxWorkers = 15  // Batas atas auto-scale
		MaxLogLine = 100 // Batas baris log di GUI agar RAM stabil
	)

	myApp := app.New()
	window := myApp.NewWindow("Warehouse Pro - " + logFileName)
	window.Resize(fyne.NewSize(1000, 650))

	var (
		workerCounter     int
		activeWorkers     sync.Map
		msgChan           = make(chan kafka.Message, 500)
		updateChan        = make(chan WorkerUpdate, 100)
		sysCtx, sysCancel = context.WithCancel(context.Background())
		reader            *kafka.Reader
	)

	workerListContainer := container.NewVBox()
	mainLog := widget.NewMultiLineEntry()
	mainLog.Disable()

	// --- 3. HELPER: UPDATE LOG WITH LIMITER (Agar RAM Irit) ---
	updateMainLog := func(msg string) {
		timestamp := time.Now().Format("15:04:05")
		newEntry := fmt.Sprintf("[%s] %s", timestamp, msg)

		// Gabungkan log baru di posisi paling atas
		currentText := newEntry + "\n" + mainLog.Text

		// Potong jika melebihi MaxLogLine
		lines := strings.Split(currentText, "\n")
		if len(lines) > MaxLogLine {
			currentText = strings.Join(lines[:MaxLogLine], "\n")
		}

		mainLog.SetText(currentText)
	}

	// --- 4. API PUSH FUNCTION ---
	processToAPI := func(ctx context.Context, data []byte) error {
		client := &http.Client{Timeout: 5 * time.Second}
		req, err := http.NewRequestWithContext(ctx, "POST", TargetAPI, bytes.NewBuffer(data))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		return nil
	}

	// --- 5. ADD WORKER LOGIC ---
	addWorker := func() {
		workerCounter++
		id := workerCounter
		wCtx, wCancel := context.WithCancel(sysCtx)

		w := &WorkerRow{
			ID: id, Name: fmt.Sprintf("Worker-%d", id), Delay: 0, Cancel: wCancel,
			Status: widget.NewLabel("IDLE"), Logs: widget.NewLabel("Ready"),
			Box: canvas.NewRectangle(color.NRGBA{150, 150, 150, 255}), NameLabel: widget.NewLabel(""),
		}
		w.NameLabel.SetText(fmt.Sprintf("%s (W-%d)", w.Name, w.ID))
		w.Box.SetMinSize(fyne.NewSize(24, 24))

		btnEdit := widget.NewButton("Edit", func() {
			n, d := widget.NewEntry(), widget.NewEntry()
			n.SetText(w.Name)
			d.SetText(fmt.Sprintf("%d", w.Delay))
			dialog.ShowForm("Settings", "Save", "Cancel", []*widget.FormItem{
				{Text: "Name", Widget: n}, {Text: "Delay (Sec)", Widget: d},
			}, func(b bool) {
				if b {
					w.Name = n.Text
					fmt.Sscanf(d.Text, "%d", &w.Delay)
					w.NameLabel.SetText(fmt.Sprintf("%s (W-%d)", w.Name, w.ID))
				}
			}, window)
		})

		btnDel := widget.NewButton("Del", func() {
			w.Cancel()
			workerListContainer.Remove(w.Container)
			activeWorkers.Delete(id)
			updateMainLog(fmt.Sprintf("Worker-%d dihapus manual.", id))
		})

		w.Container = container.NewHBox(w.Box, w.NameLabel, w.Status, layout.NewSpacer(), w.Logs, btnEdit, btnDel)
		activeWorkers.Store(id, w)
		workerListContainer.Add(w.Container)

		go func(ctx context.Context, wr *WorkerRow) {
			for {
				updateChan <- WorkerUpdate{wr.ID, "IDLE", "Listening..."}
				select {
				case <-ctx.Done():
					return
				case msg := <-msgChan:
					updateChan <- WorkerUpdate{wr.ID, "BUSY", "Sending to API..."}
					err := processToAPI(ctx, msg.Value)
					if wr.Delay > 0 {
						time.Sleep(time.Duration(wr.Delay) * time.Second)
					}
					if err != nil {
						updateChan <- WorkerUpdate{wr.ID, "ERROR", "Failed"}
						slog.Error("API Fail", "id", wr.ID, "err", err)
					} else {
						updateChan <- WorkerUpdate{wr.ID, "SUCCESS", "Pushed"}
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
		}(wCtx, w)
	}

	// --- 6. SYSTEM CONTROLS ---
	btnStart := widget.NewButton("START SYSTEM", func() {
		sysCtx, sysCancel = context.WithCancel(context.Background())
		reader = kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{KafkaURL},
			Topic:   Topic,
			GroupID: GroupID,
		})
		go func() {
			for {
				m, err := reader.ReadMessage(sysCtx)
				if err != nil {
					if sysCtx.Err() != nil {
						return
					}
					continue
				}
				msgChan <- m
			}
		}()
		addWorker()
		updateMainLog("System Online - Koneksi Kafka Berhasil")
	})

	btnStop := widget.NewButton("STOP ALL", func() {
		sysCancel()
		if reader != nil {
			reader.Close()
		}
		workerListContainer.Objects = nil
		workerListContainer.Refresh()
		updateMainLog("System Offline - Semua Worker Dimatikan")
	})

	// --- 7. UI REFRESHER (DISPATCHER) ---
	go func() {
		for up := range updateChan {
			if val, ok := activeWorkers.Load(up.WorkerID); ok {
				w := val.(*WorkerRow)
				w.Status.SetText(up.State)
				w.Logs.SetText(up.Message)
				switch up.State {
				case "BUSY":
					w.Box.FillColor = color.NRGBA{0, 160, 255, 255}
				case "SUCCESS":
					w.Box.FillColor = color.NRGBA{40, 200, 40, 255}
				case "ERROR":
					w.Box.FillColor = color.NRGBA{255, 50, 50, 255}
				default:
					w.Box.FillColor = color.NRGBA{150, 150, 150, 255}
				}
				w.Box.Refresh()
			}
		}
	}()

	// --- 8. AUTO-SCALE GOROUTINE ---
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		for {
			select {
			case <-sysCtx.Done():
				continue
			case <-ticker.C:
				qSize := len(msgChan)
				count := 0
				activeWorkers.Range(func(_, _ interface{}) bool { count++; return true })
				if qSize > 10 && count < MaxWorkers {
					addWorker()
					updateMainLog(fmt.Sprintf("AUTO-SCALE: Antrean %d, menambah worker otomatis.", qSize))
				}
			}
		}
	}()

	// --- 9. LAYOUT ---
	header := container.NewVBox(
		widget.NewLabelWithStyle("WAREHOUSE LOGISTICS MONITOR PRO", fyne.TextAlignCenter, fyne.TextStyle{Bold: true}),
		container.NewHBox(btnStart, widget.NewButton("ADD WORKER (+)", addWorker), btnStop),
		widget.NewSeparator(),
	)
	split := container.NewVSplit(
		container.NewVScroll(workerListContainer),
		container.NewVBox(widget.NewLabel("LIVE SYSTEM LOGS (Last 100):"), container.NewStack(mainLog)),
	)
	split.SetOffset(0.6)
	window.SetContent(container.NewBorder(header, nil, nil, nil, split))
	window.ShowAndRun()
}
