# Run scheduling

Historical and live sessions each own the shared Bronze and Silver checkpoints for twelve minutes of input plus processing time. Start one session at a time. The launcher rejects overlapping sessions and retires a finished job on the next launch. Inspect logs before restarting. Use the README for the five monitoring windows and examples.

For existing installations, the individual ingest, Bronze, Silver, Gold, and pipeline maintenance commands remain available. Pause any separate scheduled writers before running a session. The helper in scripts/cron-run.sh is for these finite maintenance commands.
