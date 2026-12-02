// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestDashboardEndlessObserverBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "dashboard_endless_observer_browser.mjs")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("endless observer browser: %v\n%s", err, output)
	}
	t.Log(string(output))
}
