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
		"CREATE TABLE IF NOT EXISTS nodes",
		"CREATE TABLE IF NOT EXISTS gpu_slots",
		"CREATE TABLE IF NOT EXISTS node_reservations",
		"CREATE TABLE IF NOT EXISTS tasks",
		"CREATE TABLE IF NOT EXISTS task_attempts",
	}
	for _, stmt := range requiredTables {
		if !strings.Contains(sqlText, stmt) {
			t.Errorf("001_init.sql missing table definition %q", stmt)
		}
	}

	requiredIndexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_gpu_slots_task_id ON gpu_slots (task_id) WHERE task_id IS NOT NULL;",
		"CREATE INDEX IF NOT EXISTS idx_tasks_active_queue ON tasks (status, created_at, task_id) WHERE status IN ('QUEUED', 'RUNNING');",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_task_attempts_one_running ON task_attempts (task_id) WHERE status = 'RUNNING';",
		"CREATE INDEX IF NOT EXISTS idx_task_attempts_running_node ON task_attempts (node_id, task_id) WHERE status = 'RUNNING';",
	}
	for _, idx := range requiredIndexes {
		if !strings.Contains(sqlText, idx) {
			t.Errorf("001_init.sql missing index definition %q", idx)
		}
	}
}
