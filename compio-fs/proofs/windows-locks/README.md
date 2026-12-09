# Windows byte-range lock proofs

Lean checks two properties of the production `LockRecord` methods:

- An eligible cleanup reserves its own byte range. An ordinary unlock failure restores the entire eligible record, so the same range can be retried. Windows reporting `ERROR_NOT_LOCKED` takes a separate path.
- A clone's release reservation preserves the record on rejection. It succeeds only when a held acquisition is available, no exclusive acquisition is owed to cleanup, and no acquisition or release is pending. Success sets only the release reservation.

On Windows x64, install Python 3, [Lean 4.36.0](https://github.com/leanprover/lean4/releases/tag/v4.36.0), and the [matching native Charon and Aeneas binaries](https://github.com/kixel-ai/aeneas/releases/tag/rind-nightly-2026.11.29-b434e6e). Put `charon`, `aeneas` and `lean` on PATH. From this directory run:

```powershell
rustup toolchain install nightly-2026-11-25 --profile minimal
python verify.py
```

The script extracts the three methods from the current crate and writes generated files under `target/windows-lock-proofs/`. It checks the Aeneas declaration bodies verbatim with 64-bit scalar types and a generic result monad. The mutex, caller sequencing, and native Windows calls are outside the proof.
