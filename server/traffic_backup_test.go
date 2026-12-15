package server

import (
	"bytes"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/Autumn-27/artex/config"
	"github.com/Autumn-27/artex/traffic"
)

func TestTrafficBackupOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  config.TrafficBackup
		want traffic.BackupOptions
	}{
		{
			name: "defaults",
			want: traffic.BackupOptions{RclonePath: "rclone", Interval: time.Hour, UploadTimeout: 10 * time.Minute, BatchSize: 200},
		},
		{
			name: "explicit values",
			cfg:  config.TrafficBackup{Remote: "cloud:traffic", RclonePath: "/opt/bin/rclone", Interval: "2h30m", UploadTimeout: "45s", BatchSize: 75},
			want: traffic.BackupOptions{Remote: "cloud:traffic", RclonePath: "/opt/bin/rclone", Interval: 150 * time.Minute, UploadTimeout: 45 * time.Second, BatchSize: 75},
		},
		{
			name: "whitespace defaults",
			cfg:  config.TrafficBackup{RclonePath: "  ", Interval: " ", UploadTimeout: "\t"},
			want: traffic.BackupOptions{RclonePath: "rclone", Interval: time.Hour, UploadTimeout: 10 * time.Minute, BatchSize: 200},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := trafficBackupOptions(tc.cfg)
			if err != nil || got != tc.want {
				t.Fatalf("options = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestTrafficBackupOptionsRejectInvalid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   config.TrafficBackup
		field string
	}{
		{"malformed interval", config.TrafficBackup{Interval: "hourly"}, "interval"},
		{"zero interval", config.TrafficBackup{Interval: "0s"}, "interval"},
		{"negative interval", config.TrafficBackup{Interval: "-1h"}, "interval"},
		{"overflow interval", config.TrafficBackup{Interval: "999999999999999999h"}, "interval"},
		{"malformed timeout", config.TrafficBackup{UploadTimeout: "ten minutes"}, "upload_timeout"},
		{"zero timeout", config.TrafficBackup{UploadTimeout: "0"}, "upload_timeout"},
		{"negative timeout", config.TrafficBackup{UploadTimeout: "-1m"}, "upload_timeout"},
		{"negative batch size", config.TrafficBackup{BatchSize: -1}, "batch_size"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := trafficBackupOptions(tc.cfg)
			if err == nil || !strings.Contains(err.Error(), "traffic_backup."+tc.field) {
				t.Fatalf("error = %v, want error naming %s", err, tc.field)
			}
		})
	}
}

type backupStarterStub struct {
	calls int
	opts  traffic.BackupOptions
	err   error
}

func (s *backupStarterStub) StartBackup(opts traffic.BackupOptions) error {
	s.calls++
	s.opts = opts
	return s.err
}

func TestStartTrafficBackup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cfg       config.TrafficBackup
		startErr  error
		wantCalls int
		wantLog   string
	}{
		{"disabled ignores invalid settings", config.TrafficBackup{Interval: "invalid"}, nil, 0, ""},
		{"enabled", config.TrafficBackup{Enabled: true, Remote: "cloud:traffic"}, nil, 1, ""},
		{"invalid config", config.TrafficBackup{Enabled: true, UploadTimeout: "-1m"}, nil, 0, "traffic_backup.upload_timeout"},
		{"unavailable rclone", config.TrafficBackup{Enabled: true}, errors.New("rclone executable not found"), 1, "rclone executable not found"},
		{"invalid remote", config.TrafficBackup{Enabled: true, Remote: "invalid"}, errors.New("invalid backup remote"), 1, "invalid backup remote"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&logs)
			t.Cleanup(func() { log.SetOutput(previous) })
			starter := &backupStarterStub{err: tc.startErr}
			startTrafficBackup(starter, tc.cfg)
			if starter.calls != tc.wantCalls {
				t.Fatalf("StartBackup calls = %d, want %d", starter.calls, tc.wantCalls)
			}
			if tc.wantLog == "" {
				if logs.Len() != 0 {
					t.Fatalf("unexpected log: %s", logs.String())
				}
			} else if !strings.Contains(logs.String(), tc.wantLog) || !strings.Contains(logs.String(), "recording proxy remains available") {
				t.Fatalf("log = %q, want cause %q and proxy availability", logs.String(), tc.wantLog)
			}
			if starter.calls == 1 && (starter.opts.Remote != tc.cfg.Remote || starter.opts.Interval != time.Hour) {
				t.Fatalf("unexpected startup options: %+v", starter.opts)
			}
		})
	}
}
