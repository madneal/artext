package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadTrafficBackup(t *testing.T) {
	for _, tc := range []struct {
		name string
		json string
		want TrafficBackup
	}{
		{"omitted", `{"database":{"host":"localhost"}}`, TrafficBackup{}},
		{"configured", `{"traffic_backup":{"enabled":true,"remote":"cloud:artex/traffic","rclone_path":"/opt/bin/rclone","interval":"2h","upload_timeout":"5m","batch_size":75}}`, TrafficBackup{
			Enabled: true, Remote: "cloud:artex/traffic", RclonePath: "/opt/bin/rclone",
			Interval: "2h", UploadTimeout: "5m", BatchSize: 75,
		}},
		{"disabled retains settings", `{"traffic_backup":{"enabled":false,"remote":"cloud:traffic"}}`, TrafficBackup{Remote: "cloud:traffic"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.json), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("ARTEX_CONFIG", path)
			if got := Load().TrafficBackup; got != tc.want {
				t.Fatalf("TrafficBackup = %+v, want %+v", got, tc.want)
			}
		})
	}
}
