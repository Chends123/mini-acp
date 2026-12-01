package migrations_test

import (
	"io/fs"
	"strings"
	"testing"

	"github.com/Chends123/mini-acp/migrations"
)

func TestInitMigrationEmbeddedAndValid(t *testing.T) {
	data, err := fs.ReadFile(migrations.FS, "001_init.sql")
	if err != nil {
		t.Fatalf("read embedded 001_init.sql: %v", err)
	}

	sqlText := strings.TrimSpace(string(data))
	if sqlText == "" {
		t.Fatal("001_init.sql must not be empty")
	}

	upper := strings.ToUpper(sqlText)
	if strings.Contains(upper, "FOREIGN KEY") {
		t.Fatal("001_init.sql must not contain FOREIGN KEY clauses")
	}
	if strings.Contains(upper, " REFERENCES ") {
		t.Fatal("001_init.sql must not contain inline REFERENCES constraints")
	}

	requiredTables := []string{
		"CREATE TABLE nodes",
		"CREATE TABLE gpu_slots",
		"CREATE TABLE node_reservations",
		"CREATE TABLE tasks",
		"CREATE TABLE task_attempts",
	}
	for _, stmt := range requiredTables {
		if !strings.Contains(sqlText, stmt) {
			t.Errorf("001_init.sql missing table definition %q", stmt)
		}
	}

	requiredIndexes := []string{
		"CREATE INDEX idx_gpu_slots_task_id ON gpu_slots (task_id) WHERE task_id IS NOT NULL;",
		"CREATE INDEX idx_tasks_active_queue ON tasks (status, created_at, task_id) WHERE status IN ('QUEUED', 'RUNNING');",
	}
	for _, idx := range requiredIndexes {
		if !strings.Contains(sqlText, idx) {
			t.Errorf("001_init.sql missing index definition %q", idx)
		}
	}
}
