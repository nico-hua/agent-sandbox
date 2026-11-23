package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nico-hua/agent-sandbox/sandbox_agent/command"
)

const retainedOutputWaitBudget = 3 * time.Second

type outputHolder struct {
	argv      []string
	readyPath string
	pipeFD    string
}

// newOutputHolder gives the test one finite-lived descendant holding only the selected stream.
func newOutputHolder(t *testing.T, pipeFD string, exitCode int) outputHolder {
	t.Helper()
	readyPath := filepath.Join(t.TempDir(), "child-pids")
	otherStream := "2>/dev/null"
	if pipeFD == "2" {
		otherStream = ">/dev/null"
	}
	script := `sleep 12 ` + otherStream + ` & printf '%s %s\n' "$$" "$!" > "$1"; exit "$2"`
	return outputHolder{
		argv:      []string{"sh", "-c", script, "output-holder", readyPath, strconv.Itoa(exitCode)},
		readyPath: readyPath,
		pipeFD:    pipeFD,
	}
}

// waitForDirectExit verifies the direct process was reaped while the descendant still owns the pipe.
func (holder outputHolder) waitForDirectExit(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var parentPID, childPID int
	for {
		data, err := os.ReadFile(holder.readyPath)
		if err == nil && bytes.HasSuffix(data, []byte("\n")) {
			if _, err := fmt.Sscanf(string(data), "%d %d", &parentPID, &childPID); err != nil || parentPID <= 0 || childPID <= 0 {
				t.Fatalf("invalid process readiness signal: %q", data)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("output holder did not report readiness: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	child, err := os.FindProcess(childPID)
	if err != nil {
		t.Fatalf("find output holder: %v", err)
	}
	t.Cleanup(func() {
		if err := child.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("stop test output holder: %v", err)
		}
		_ = child.Release()
	})
	parentPath := filepath.Join("/proc", strconv.Itoa(parentPID))
	for {
		if _, err := os.Stat(parentPath); errors.Is(err, os.ErrNotExist) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("direct process was not reaped")
		}
		time.Sleep(10 * time.Millisecond)
	}
	fdPath := filepath.Join("/proc", strconv.Itoa(childPID), "fd", holder.pipeFD)
	target, err := os.Readlink(fdPath)
	if err != nil || !strings.HasPrefix(target, "pipe:[") {
		t.Fatalf("descendant does not hold the selected output pipe: %q, %v", target, err)
	}
}

// TestRunnerBoundsWaitAfterDirectChildExit distinguishes pipe expiry from cancellation and a user exit.
func TestRunnerBoundsWaitAfterDirectChildExit(t *testing.T) {
	for _, test := range []struct {
		name     string
		pipeFD   string
		cancel   bool
		exitCode int
		wantCode int
		wantErr  error
	}{
		{name: "stdout", pipeFD: "1", wantCode: -1, wantErr: exec.ErrWaitDelay},
		{name: "stderr", pipeFD: "2", wantCode: -1, wantErr: exec.ErrWaitDelay},
		{name: "canceled", pipeFD: "1", cancel: true, wantCode: -1, wantErr: context.Canceled},
		{name: "nonzero-exit", pipeFD: "1", exitCode: 7, wantCode: 7},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			holder := newOutputHolder(t, test.pipeFD, test.exitCode)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			outcome := make(chan streamOutcome, 1)
			go func() {
				var stdout, stderr bytes.Buffer
				result, err := command.Run(ctx, command.Request{Argv: holder.argv}, nil, &stdout, &stderr)
				outcome <- streamOutcome{result: result, err: err}
			}()
			holder.waitForDirectExit(t)
			if test.cancel {
				cancel()
			}
			select {
			case got := <-outcome:
				if got.result.ExitCode != test.wantCode || !errors.Is(got.err, test.wantErr) {
					t.Fatalf("Run() = %+v, %v; want exit %d, error %v", got.result, got.err, test.wantCode, test.wantErr)
				}
			case <-time.After(retainedOutputWaitBudget):
				t.Fatal("Runner still waiting three seconds after direct process exit")
			}
		})
	}
}

// TestAgentReusesSlotAfterInheritedOutputTimeout checks the real Runner, HTTP timeout, and shared slot.
func TestAgentReusesSlotAfterInheritedOutputTimeout(t *testing.T) {
	handler := newTestHandler(t, command.Run, 1)
	holder := newOutputHolder(t, "1", 0)
	body, err := json.Marshal(runCommandRequest{Argv: holder.argv})
	if err != nil {
		t.Fatal(err)
	}
	outcome := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		outcome <- taskRequest(handler, http.MethodPost, "/v1/commands:run", string(body))
	}()
	holder.waitForDirectExit(t)
	select {
	case response := <-outcome:
		assertErrorResponse(t, response, http.StatusGatewayTimeout, "command execution timed out")
	case <-time.After(retainedOutputWaitBudget):
		t.Fatal("Agent still waiting three seconds after direct process exit")
	}
	next := taskRequest(handler, http.MethodPost, "/v1/commands:run", `{"argv":["printf","next"]}`)
	if next.Code != http.StatusOK {
		t.Fatalf("Agent execution slot was not reusable: %d %s", next.Code, next.Body.String())
	}
	if result := decodeCommandResponse(t, next); result.ExitCode != 0 || result.Stdout != "next" || result.Stderr != "" {
		t.Fatalf("unexpected result after slot reuse: %+v", result)
	}
}
