package server

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/Autumn-27/artex/config"
	"github.com/Autumn-27/artex/traffic"
)

// trafficBackupOptions keeps runtime parsing out of the config package. Remote
// validation and rclone availability are owned by Traffic.StartBackup.
func trafficBackupOptions(cfg config.TrafficBackup) (traffic.BackupOptions, error) {
	opts := traffic.BackupOptions{
		Remote:        cfg.Remote,
		RclonePath:    strings.TrimSpace(cfg.RclonePath),
		Interval:      time.Hour,
		UploadTimeout: 10 * time.Minute,
		BatchSize:     cfg.BatchSize,
	}
	if opts.RclonePath == "" {
		opts.RclonePath = "rclone"
	}
	if opts.BatchSize < 0 {
		return opts, fmt.Errorf("traffic_backup.batch_size must be positive")
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 200
	}
	for _, field := range []struct {
		name   string
		value  string
		target *time.Duration
	}{
		{"interval", cfg.Interval, &opts.Interval},
		{"upload_timeout", cfg.UploadTimeout, &opts.UploadTimeout},
	} {
		value := strings.TrimSpace(field.value)
		if value == "" {
			continue
		}
		duration, err := time.ParseDuration(value)
		if err != nil {
			return opts, fmt.Errorf("traffic_backup.%s: %w", field.name, err)
		}
		if duration <= 0 {
			return opts, fmt.Errorf("traffic_backup.%s must be positive", field.name)
		}
		*field.target = duration
	}
	return opts, nil
}

type trafficBackupStarter interface {
	StartBackup(traffic.BackupOptions) error
}

// Backup failures must not prevent the recording proxy from starting.
func startTrafficBackup(tr trafficBackupStarter, cfg config.TrafficBackup) {
	if !cfg.Enabled {
		return
	}
	opts, err := trafficBackupOptions(cfg)
	if err == nil {
		err = tr.StartBackup(opts)
	}
	if err != nil {
		log.Printf("[traffic] cloud backup disabled: %v (recording proxy remains available)", err)
	}
}
