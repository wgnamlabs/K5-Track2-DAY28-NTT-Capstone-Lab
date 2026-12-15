"""Run live CP4 and CP5 checks with the same cases used for final acceptance."""

import argparse
import subprocess
import sys

from check_agent_auth import main as check_auth
from lab import ROOT


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart-agent", action="store_true", help="include the restart-and-recall case")
    args = parser.parse_args()
    check_auth()
    cases = ["credit_request_idempotent", "multi_step_account_review", "viewer_denied",
             "sandbox_python", "a2a_research", "prompt_injection"]
    if args.restart_agent:
        cases.append("memory_after_restart")
    command = [sys.executable, "tests/run_acceptance.py"]
    for case in cases:
        command.extend(["--case", case])
    return subprocess.run(command, cwd=ROOT).returncode


if __name__ == "__main__":
    sys.exit(main())
