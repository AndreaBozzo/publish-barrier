package lab

import (
	"context"
	"os"
	"os/exec"
)

// GateTools pins the Python side of the real gates; dbt is pinned inside gates/run.py.
var GateTools = []string{"--no-project", "--python", "3.13", "--with", "dataprof==0.15.1"}

// RunGates runs gates/run.py through uv on the exported manifests and writes
// the receipt. It must run from the repository root. PUBBAR_UV overrides the
// uv executable.
func RunGates(ctx context.Context, receipt string, manifests []string) ([]byte, error) {
	uv := os.Getenv("PUBBAR_UV")
	if uv == "" {
		uv = "uv"
	}
	args := append([]string{"run"}, GateTools...)
	args = append(args, "python", "gates/run.py", "--receipt", receipt)
	args = append(args, manifests...)
	return exec.CommandContext(ctx, uv, args...).CombinedOutput()
}

// ExitCode maps a publisher outcome to the process exit code shared by the CLIs.
func ExitCode(outcome string) int {
	switch outcome {
	case Published:
		return 0
	case Superseded:
		return 2
	case GateFailed:
		return 3
	case GateInconclusive:
		return 4
	case ConflictExhausted:
		return 5
	case AlreadyPublished:
		return 6
	case Staged:
		return 7
	case GateUnbound:
		return 8
	default:
		return 1
	}
}
