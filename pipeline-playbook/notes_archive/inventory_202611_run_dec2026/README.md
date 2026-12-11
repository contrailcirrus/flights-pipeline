# Inventory 2026 November (run: Dec 2026)

## Setup

### Job ID compilation
Created a new Job ID table for October using the following BQ query:

```sql
CREATE TABLE contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_jobs AS
WITH main_tb AS (SELECT flight_id, min(timestamp) AS min_ts, max(altitude_baro) AS max_alt_baro
                 FROM contrails-301217.flights_pipeline_prod.spire_flights_raw_prod
                 WHERE timestamp BETWEEN "2026-10-31T00:00:00" AND "2026-11-30T23:59:59"
                 GROUP BY flight_id),
     target_tb AS (SELECT flight_id, min_ts, TIMESTAMP_TRUNC(min_ts, DAY) AS day_bin
                   FROM main_tb
                   WHERE max_alt_baro > 18000 AND min_ts >= "2026-11-01T00:00:00"),
     job_grp_tb AS (SELECT *,
                           SUBSTR(TO_HEX(SHA256(CONCAT(
                                   CAST(CAST(0.001 * ROW_NUMBER() OVER (PARTITION BY day_bin ORDER BY min_ts) AS INT64) AS STRING),
                                   CAST(day_bin AS STRING)))), 1, 32) AS job_id
                    FROM target_tb),
     agg_tb AS (SELECT job_id,
                       ARRAY_AGG(day_bin)   AS day_bin_arr,
                       ARRAY_AGG(flight_id) AS flight_id_list
                FROM job_grp_tb
                WHERE flight_id IS NOT NULL
                GROUP BY job_id)
SELECT job_id, FORMAT_DATE('%Y-%m-%d', ARRAY_FIRST(day_bin_arr)) AS day, flight_id_list
FROM agg_tb
```

The job table has 3,140 entries with no null or zero-length `flight_id_list`s.

Created the job lists with `SELECT job_id FROM `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_jobs`;`, exporting the result as CSV, removing the column name top row, and changing the file name to `202611_job_id_list.txt`.

### Hyperdisk Setup

The 2026 October ERA5 met data was put into the standard GCP bucket `gs://contrails-301217-ecmwf-era5-zarr-v2-staging` using the `copy_era5_gcs_to_staging.sh` script.  This dataset includes zarr stores from 2026-09-30 through 2026-11-02:

```shell
./copy_era5_gcs_to_staging.sh 2026-10-31 2026-12-02 gs://contrails-301217-ecmwf-era5-zarr-v2/ gs://contrails-301217-ecmwf-era5-zarr-v2-staging/
```


To create the hyperdisk, we used the existing [GCSDataSource](../../pre_process/hyperdisk-setup/gcs-era5-zarr-data-source.yaml) and the one-month [PVC](../../pre_process/era5-zarr-gcs-pvc-useast4c_1month.yaml) for a 1-month dataset, opting to start the disk with 600MB/s bandwidth referencing the `hyperdiskml-useast4c-storage-class.yaml` storage class and and planning to scale bandwidth up.

Created the hyperdisk with:

```shell
kubectl apply -f era5-zarr-gcs-pvc-useast4c_1month.yaml -n flights-pipeline-prod
```

### Warm the GCS Spire Cache

On a VM, check out the `flights-pipeline` repo, and navigate to the `spire-cache-heater` subdirectory.

Set the `CACHE_START` and `CACHE_END` variables in the `main.py` file, and skip existing cached entries:

```python
# USER DEFINED
# SET START AND END TIME (INCLUSIVE) FOR CACHE WARMING
CACHE_START = "2026-10-31T00"  # hour resolution
CACHE_END = "2026-12-02T00"  # hour resolution
SKIP_EXISTING = True  # skip any hours where a pq file is found in GCS already
```

Activate the environment for the cache heater:

```shell
source .venv/bin/activate
source .env
python main.py 2>&1 | tee 202611_cache_warming.log &
```

All date/hours already warmed.

### Truncate results table

The results table contained only 2026 10 results.

Truncating the results table before the runs:

```sql
TRUNCATE TABLE `contrails-301217.flights_pipeline_prod.trajectory_cocip_prod`;
```

## October Run
```text
Started run at 20:20:55 UTC on 2026-12-09.

On my laptop, I changed the `pipeline-cli/services.py` file to point to the production TWJF PubSub queue `projects/contrails-301217/topics/prod-fp-twjd-ingress`, then ran:
```

```shell
./cli.py jobworker submit -j /Users/joffreypeters/repos/flights-pipeline/pipeline-playbook/notes_archive/inventory_202611_run_dec2026/202611_job_id_list.txt -l inventory_202611_run_dec2026_jobs -w gcs -s era5 -t > 202611_cli_run.log 2>&1
```

```text
20:26 UTC cli finished - all jobs published to TWJF queue.
```

```text
20:37 UTC
Noted appropriate TWJF logs. Seeing TWJF and TW message queues building. Scaling TWJF to 400 workers.
```



```text
Requested hyperdisk bandwidth:  120000MB/s 20:39 UTC.
```

```text
Spinning up one c3dhighcpu90 node to start in on TW and get hyperdisk scaling request in. 20:40 UTC.
```


```text
20:55 UTC: can't create TW pods... perhaps again because of the hyperdisk bandwidth update. I'll set max horizontal scaling pod number to 87 in anticipation of it picking up.
```

```text
21:02
Hyperdisk updated: `Successfully updated disk "pvc-261ea0a6-81c9-4ffb-b3d0-6985bdbdb06a".`
And I see TW workers starting up. 

```text
21:04 UTC:

Going up to 55 nodes. Scaling to 4750 TW workers.
```

```text
21:46 UTC: TWJF done. Scaled workers back to 1.

1 TWJF dead lettered message. Need to check in on that.
```



```text
22:19 UTC

All nodes up and running and seems to be going smoothly. Using only ~27GB/s of 120GB/s allocated. Weird. ~5.8 acks/min/CPU (not per worker).

Going very fast in spite of low bandwidth use.
```


```text
TW finished around 22:52 UTC.
TW Backup queue empty. TW backup deadletter empty.

Everything smooth and fast on only a month.

TW replicas auto scaled to 1; set max replicas to 1 as well. Scaling nodes to 0. Keeping hyperdisk for now, so I can re-inject the one job that failed and see if we can run it through later.
```

```text
23:43 UTC

Here's the TWJF message from the dead-letter queue:

{"day": null, "met_source": "era5", "telemetry_source": "gcs", "full_traj": true, "airline_iata": null, "flight_id": null, "job_id": "cb191c900de31eabf4766b7df0f84d72", "job_lookup_table": "inventory_202611_run_dec2026_jobs", "dry_run": false, "export_waypoints": false}

I will acknowledge it, and try to re-inject that job id from the CLI.
```

```text
23:53 UTC

Re-injection with:
`./cli.py jobworker submit -j cb191c900de31eabf4766b7df0f84d72 -l inventory_202611_run_dec2026_jobs -w gcs -s era5 -t > 202611_cli_run_deadletter.log 2>&1`

I see that the TWJF is working from logs.

Spinning up 1 node and 87 TW workers.
```

```text
23:59 UTC
TWJF finished per logs. No dead letter.
```

```text
23:59 UTC
TW done also. No backup or dead letter flights.

Scaling c3dhighcpu90 nodes to 0.

Removing hyperdisk. Note that hyperdisk usage peaked around 75GB/s. I think we can provision more like 80GB/s and be fine.
```


## Closeout
### BQ tables
Summary and per-segment BigQuery tables were copied from the pipeline output.

```sql
CREATE TABLE `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_summary_temp`
PARTITION BY DATE(time_start) AS 
  (SELECT *
    FROM `contrails-301217.flights_pipeline_prod.trajectory_cocip_prod`
    WHERE seg_cnt > 1)
```
This generated a table with 2,426,281 entries.

```sql
CREATE TABLE `contrails-301217.flights_pipeline_prod.inventory_202611run_dec2026_segments_temp` 
PARTITION BY DATE(time_start) AS 
  (SELECT *
    FROM `contrails-301217.flights_pipeline_prod.trajectory_cocip_prod`
    WHERE seg_cnt = 1)
```
This generated a table with 357,835,468 entries.

Did not use a `_processed_at` statement in the temp table generation, since I cleared the `trajectory_cocip_prod` table myself before the run.


#### Dedupe BQ tables
The following two queries were executed to dedupe the segments table and the summary table for the Q1 results.

```sql
CREATE OR REPLACE TABLE `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_summary` 
PARTITION BY DATE(time_start) AS (
  SELECT *  
    FROM `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_summary_temp`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY CONCAT(flight_id, time_start) ORDER BY _processed_at DESC) = 1);
```
This created a table with 2,425,324 entries, less than a 0.1% drop.

```sql
CREATE OR REPLACE TABLE `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_segments` 
PARTITION BY DATE(time_start) AS (
  SELECT *
    FROM `contrails-301217.flights_pipeline_prod.inventory_202611_run_dec2026_segments_temp`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY CONCAT(flight_id, time_start) ORDER BY _processed_at DESC) = 1);
```
This created a table with 357,607,922 rows, less than a 0.1% drop.

### Logs 

Copied logs for the TWJF, TW, and TW-Backup for Q3 run:

```shell
gcloud storage cp -r gs://contrails-301217-fp-prod-trajectory-worker-job-factory/stderr/2026/12/ gs://contrails-301217-flights-pipeline-prod/logs/inventory_202611_run_dec2026/twjf-logs/
gcloud storage cp -r gs://contrails-301217-fp-prod-trajectory-worker/stderr/2026/12/ gs://contrails-301217-flights-pipeline-prod/logs/inventory_202611_run_dec2026/tw-logs/
gcloud storage cp -r gs://contrails-301217-fp-prod-trajectory-worker-backup/stderr/2026/12/ gs://contrails-301217-flights-pipeline-prod/logs/inventory_202611_run_dec2026/tw-backup-logs/
```

And clean up the log sink buckets in preparation for the the Nov. run:

```shell
gcloud storage rm -r gs://contrails-301217-fp-prod-trajectory-worker-job-factory/stderr/
gcloud storage rm -r gs://contrails-301217-fp-prod-trajectory-worker-backup/stderr/
gcloud storage rm -r gs://contrails-301217-fp-prod-trajectory-worker/stderr/
```

#### Loading logs to BQ

Updated the `bq_load_*_logs.sh` scripts to set the log source prefix for the new data run (in `gs://contrails-301217-flights-pipeline-prod/logs/inventory_202611_run_dec2026`) as well as the destination table for the new run (`flights_pipeline_prod.logs_inventory_202611_run_dec2026`). Removed the `--max_bad_records` flag from the `bq load` command.

Ran scripts:
```shell
./bq_load_twjf_logs.sh 2>&1 | tee logs/bq_load_twjf_logs_202611_run_dec2026.log
./bq_load_tw_logs.sh 2>&1 | tee logs/bq_load_tw_logs_202611_run_dec2026.log 
./bq_load_tw_backup_logs.sh  2>&1 | tee logs/bq_load_tw_backup_logs_202611_run_dec2026.log
```

All logs loaded to the `flights_pipeline_prod.logs_inventory_202611_run_dec2026` BQ table.


### Clean up ERA5 staging bucket

Remove data from the ERA5 staging bucket so it is empty and ready for the next run.

```shell
gsutil -m rm -r gs://contrails-301217-ecmwf-era5-zarr-v2-staging/*
```