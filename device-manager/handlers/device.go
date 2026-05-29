package handlers

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	redisclient "device-manager/redis"
	"device-manager/models"

	"github.com/gorilla/mux"
)

var (
	devices   = make(map[string]*models.Device)
	tasks     = make(map[string]*models.UpgradeTask)
	mu        sync.RWMutex
)

func RegisterDevice(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID              string `json:"id"`
		Name            string `json:"name"`
		Model           string `json:"model"`
		Region          string `json:"region"`
		HardwareVersion string `json:"hardware_version"`
		FirmwareVer     string `json:"firmware_version"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	mu.Lock()
	defer mu.Unlock()

	device := &models.Device{
		ID:              req.ID,
		Name:            req.Name,
		Model:           req.Model,
		Region:          req.Region,
		HardwareVersion: req.HardwareVersion,
		FirmwareVer:     req.FirmwareVer,
		Status:          "online",
		LastOnline:      time.Now(),
	}
	devices[req.ID] = device

	_ = redisclient.Publish(r.Context(), "device:status", map[string]string{
		"device_id": req.ID,
		"status":    "online",
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(device)
}

func GetDevice(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	deviceID := vars["id"]

	mu.RLock()
	device, ok := devices[deviceID]
	mu.RUnlock()

	if !ok {
		http.Error(w, "Device not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(device)
}

func ListDevices(w http.ResponseWriter, r *http.Request) {
	region := r.URL.Query().Get("region")
	hwVer := r.URL.Query().Get("hardware_version")
	model := r.URL.Query().Get("model")
	status := r.URL.Query().Get("status")

	mu.RLock()
	list := make([]*models.Device, 0)
	for _, d := range devices {
		if region != "" && d.Region != region {
			continue
		}
		if hwVer != "" && d.HardwareVersion != hwVer {
			continue
		}
		if model != "" && d.Model != model {
			continue
		}
		if status != "" && d.Status != status {
			continue
		}
		list = append(list, d)
	}
	mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(list)
}

func UpdateDeviceStatus(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	deviceID := vars["id"]

	var req struct {
		Status       string `json:"status"`
		FirmwareVer  string `json:"firmware_version,omitempty"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	mu.Lock()
	device, ok := devices[deviceID]
	if !ok {
		mu.Unlock()
		http.Error(w, "Device not found", http.StatusNotFound)
		return
	}

	device.Status = req.Status
	device.LastOnline = time.Now()
	if req.FirmwareVer != "" {
		device.FirmwareVer = req.FirmwareVer
	}

	if req.Status == "upgraded" {
		device.PendingTask = nil
		delete(tasks, deviceID)
	}
	mu.Unlock()

	_ = redisclient.Publish(r.Context(), "device:status", map[string]string{
		"device_id": deviceID,
		"status":    req.Status,
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(device)
}

func PullUpgrade(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	deviceID := vars["id"]

	mu.RLock()
	task, ok := tasks[deviceID]
	mu.RUnlock()

	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"status":  "no_pending_upgrade",
			"message": "No upgrade available",
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(task)
}

func StartSubscriber(ctx context.Context) {
	sub := redisclient.Subscribe(ctx, "upgrade:tasks")
	ch := sub.Channel()

	go func() {
		for msg := range ch {
			var task models.UpgradeTask
			if err := json.Unmarshal([]byte(msg.Payload), &task); err != nil {
				log.Printf("Failed to unmarshal task: %v", err)
				continue
			}

			mu.Lock()
			if device, ok := devices[task.DeviceID]; ok {
				device.PendingTask = &task
				tasks[task.DeviceID] = &task
				log.Printf("Assigned upgrade task %s to device %s", task.TaskID, task.DeviceID)
			} else {
				log.Printf("Device %s not found for task %s", task.DeviceID, task.TaskID)
			}
			mu.Unlock()
		}
	}()
}
