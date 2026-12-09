"""Extract the production lock transitions and check their proofs on Windows x64."""
from pathlib import Path
import subprocess

here = Path(__file__).resolve().parent
crate = here.parents[1]
out = crate.parent / "target" / "windows-lock-proofs"
out.mkdir(parents=True, exist_ok=True)
items = ",".join(
    f"crate::locks::LockRecord::{name}"
    for name in ("begin_cleanup", "cleanup_failed", "try_reserve_release")
)
llbc = out / "transitions.llbc"
subprocess.run(
    ["charon", "cargo", "--preset=aeneas", "--sysroot", "default",
     "--start-from", items, "--dest-file", llbc], cwd=crate, check=True,
)
subprocess.run(
    ["aeneas", "-sequential", "-backend", "lean", "-abort-on-error",
     "-dest", out, llbc], check=True,
)

# Keep every generated declaration. These transitions use only 64-bit
# scalars, Boolean tests, record updates and successful results.
generated = (out / "Transitions.lean").read_text(encoding="utf-8")
start = generated.index("namespace compio_fs")
prelude = """import Std
abbrev Std.U64 := BitVec 64
abbrev Std.Usize := BitVec 64
abbrev usize := 64
section
variable {M : Type → Type} [Monad M]
local notation "Result" => M
local notation "ok" => pure
"""
proofs = (here / "Theorems.lean.inc").read_text(encoding="utf-8")
checked = out / "Checked.lean"
checked.write_text(prelude + generated[start:] + "\n" + proofs + "\nend\n", encoding="utf-8")
subprocess.run(["lean", "-DwarningAsError=true", checked], check=True)
