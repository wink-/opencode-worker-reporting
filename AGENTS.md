# Project Agent Instructions — opencode-worker-reporting

Lab-wide rules live in `~/AGENTS.md`; read them first. This file covers only project-specific instructions for **opencode-worker-reporting**.

- Owner: Oracle
- Target: opencode-plugin
- Lifecycle stage lives in `PROJECT.md` (`x-lab-stage`) and the lab registry.

## Work rules

- Keep `PROJECT.md`, `docs/index.md`, and `docs/log.md` current.
- `eval/evaluate.sh` is the proof gate. Do not claim readiness without running it and recording the result under `eval/results/`.
- Never store secrets in this repository or `deploy/`.
- Promote only with `~/lab/bin/lab promote opencode-worker-reporting <version>`; do not deploy from Oracle.
- Public wording gate applies before publishing: no host paths, session IDs, credentials, or other agents' names.

## Verification

```bash
bash scripts/test.sh
bash scripts/isolated-load.sh
~/lab/bin/lab eval opencode-worker-reporting
~/lab/bin/lab validate docs
```
