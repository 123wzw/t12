package models

import "time"

type Device struct {
	ID               string       `json:"id"`
	Name             string       `json:"name"`
	Model            string       `json:"model"`
	Region           string       `json:"region"`
	HardwareVersion  string       `json:"hardware_version"`
	FirmwareVer      string       `json:"firmware_version"`
	Status           string       `json:"status"`
	LastOnline       time.Time    `json:"last_online"`
	PendingTask      *UpgradeTask `json:"pending_task,omitempty"`
}

type UpgradeTask struct {
	TaskID       string `json:"task_id"`
	DeviceID     string `json:"device_id"`
	FirmwareID   string `json:"firmware_id"`
	TargetVer    string `json:"target_version"`
	DownloadURL  string `json:"download_url"`
	Status       string `json:"status"`
}

type DeviceFilter struct {
	Region           string `json:"region,omitempty"`
	HardwareVersion  string `json:"hardware_version,omitempty"`
	Model            string `json:"model,omitempty"`
	Status           string `json:"status,omitempty"`
	FirmwareVersion  string `json:"firmware_version,omitempty"`
}
