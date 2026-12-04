# Monitoring, reruns and scheduling

The project namespace is `market-streaming`. Kafka runs in `kafka-0`. Each data command creates a Job named `market-session`. A capture has one producer container. A live or historical run adds a Spark driver in the same pod. The producer waits for the Delta sinks to initialize, then starts the 12-minute input clock. Spark drains Kafka into Bronze, validates and deduplicates trades into Silver, then refreshes Gold and writes the interval CSV. Replaying a capture creates a new CSV run folder while Silver continues to deduplicate trades by symbol, original timestamp, exchange and trade ID.

## Inspect a run

The launcher opens the log views automatically in interactive Windows sessions. To attach another terminal to a running job, run `python main.py watch producer`, `python main.py watch spark` or `python main.py watch gold` from the project root. The broker log shows Kafka server activity. The Kafka record view shows newly arriving messages. In a quiet period both can be silent.

For pod startup failures, or to inspect a finished job before its ten-minute retention expires, use:

```powershell
az aks get-credentials -g rg-market-streaming -n aks-market-streaming --overwrite-existing
kubectl -n market-streaming get pods -o wide
kubectl -n market-streaming describe job market-session
kubectl -n market-streaming get events --sort-by=.lastTimestamp
kubectl -n market-streaming logs job/market-session -c producer --tail=60
kubectl -n market-streaming logs job/market-session -c spark --tail=100
```

Use the Spark log command for live and historical jobs. An API authentication error appears in the producer log. A successful capture prints its count and blob name. If the capture had zero trades, pick an earlier populated blob with `historical --capture FILENAME`. Inspect Spark logs and the CSV view if Kafka has records but the CSV has yet to appear.

## Rerun or schedule

Rerun the same command after completion. The launcher retires the previous finished job and Kubernetes rejects overlapping jobs with the same name. Closing the main terminal stops local monitoring. The submitted Kubernetes Job continues. Check its status before starting another run.

To schedule on a machine with an authenticated Azure CLI, invoke `python main.py live` or `python main.py historical` from the project directory, with the project subscription in `ARM_SUBSCRIPTION_ID`. Allow for startup and processing beyond the 12 minutes of input. The existing Linux helper `bash scripts/cron-run.sh pipeline` runs a finite maintenance drain when the platform is ready. Keep maintenance writers and streaming sessions on separate schedules because they share checkpoints.

## Preserve captures across teardown

Download the blobs under `exports/<SYMBOL>/history/windows/` from Storage browser before destroying the project. To restore a capture, upload the same gzip file under the same prefix and filename in the rebuilt account. Historical playback derives the UTC window start from its filename. The older content-addressed files in `historical-data/<SYMBOL>/` use the separate `maintenance upload` and `maintenance replay FILENAME` commands.
