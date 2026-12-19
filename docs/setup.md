# Deploy to Google Cloud

Run everything in Cloud Shell from the repository root. If the session restarts, run step 1 again.

Running this creates billable resources. At this data volume the cost is small, but set a budget alert first.

## 1. Variables and APIs

Bucket names must be unique across Google Cloud, so they are built from your project ID.

```bash
export GCP_PROJECT=your-gcp-project
export REGION=europe-west3
export RAW=$GCP_PROJECT-ai4i-raw PROCESSED=$GCP_PROJECT-ai4i-processed CURATED=$GCP_PROJECT-ai4i-curated
gcloud config set project $GCP_PROJECT
export PN=$(gcloud projects describe $GCP_PROJECT --format='value(projectNumber)')
export INVOKER=group9-ai4i-invoker-sa@$GCP_PROJECT.iam.gserviceaccount.com
export DASHBOARD_SA=group9-ai4i-dashboard-sa@$GCP_PROJECT.iam.gserviceaccount.com
gcloud services enable dataproc.googleapis.com bigquery.googleapis.com pubsub.googleapis.com run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com cloudscheduler.googleapis.com
```

## 2. Batch pipeline

```bash
for b in $RAW $PROCESSED $CURATED; do gcloud storage buckets create gs://$b --location=$REGION --uniform-bucket-level-access; done
gcloud storage cp data/ai4i2020.csv gs://$RAW/
gcloud storage cp src/transform.py src/enrich.py gs://$PROCESSED/code/
gcloud dataproc batches submit pyspark gs://$PROCESSED/code/transform.py --region=$REGION --version=2.2 --deps-bucket=gs://$PROCESSED -- gs://$RAW/ai4i2020.csv gs://$PROCESSED/warehouse
gcloud dataproc batches submit pyspark gs://$PROCESSED/code/enrich.py --region=$REGION --version=2.2 --deps-bucket=gs://$PROCESSED -- gs://$PROCESSED/warehouse gs://$CURATED/warehouse
```

## 3. Warehouse

`--replace` is used only for the staging table and the dimensions, never for `fact_machine_cycle`.

```bash
bq --location=$REGION mk --dataset ai4i_warehouse
for t in dim_machine dim_date dim_product_type dim_failure_mode dim_wear_band; do bq load --source_format=PARQUET --replace ai4i_warehouse.$t "gs://$CURATED/warehouse/$t/*.parquet"; done
bq load --source_format=PARQUET --replace ai4i_warehouse.stg_fact_machine_cycle "gs://$CURATED/warehouse/fact_machine_cycle/*.parquet"
for f in 01_create_tables 02_merge_batch 03_analysis_views 04_dashboard_view; do bq query --use_legacy_sql=false < sql/$f.sql; done
```

Check the result with the queries in [`sql/checks/`](../sql/checks).

## 4. Streaming

Create the topics, the caller identity and the private consumer service:

```bash
gcloud pubsub topics create group9-ai4i-events-topic
gcloud pubsub topics create group9-ai4i-events-dlq
gcloud iam service-accounts create group9-ai4i-invoker-sa
cp streaming/ai4i_rules.py streaming/consumer/
gcloud run deploy group9-ai4i-consumer --source streaming/consumer --region $REGION --no-allow-unauthenticated --max-instances 3 --set-env-vars GCP_PROJECT=$GCP_PROJECT
gcloud run services add-iam-policy-binding group9-ai4i-consumer --region $REGION --member=serviceAccount:$INVOKER --role=roles/run.invoker
gcloud pubsub topics add-iam-policy-binding group9-ai4i-events-topic --member=serviceAccount:$PN-compute@developer.gserviceaccount.com --role=roles/pubsub.publisher
export URL=$(gcloud run services describe group9-ai4i-consumer --region $REGION --format='value(status.url)')
```

The service runs as the default compute service account. In projects where that account has no broad role by default, also grant it `roles/bigquery.dataEditor`, `roles/bigquery.jobUser` and, for the build, `roles/cloudbuild.builds.builder`.

Connect Pub/Sub to the service, with a dead-letter topic:

```bash
gcloud pubsub subscriptions create group9-ai4i-events-push-sub --topic=group9-ai4i-events-topic --push-endpoint=$URL/events --push-auth-service-account=$INVOKER --push-auth-token-audience=$URL --ack-deadline=60 --dead-letter-topic=group9-ai4i-events-dlq --max-delivery-attempts=5
gcloud pubsub topics add-iam-policy-binding group9-ai4i-events-dlq --member=serviceAccount:service-$PN@gcp-sa-pubsub.iam.gserviceaccount.com --role=roles/pubsub.publisher
gcloud pubsub subscriptions add-iam-policy-binding group9-ai4i-events-push-sub --member=serviceAccount:service-$PN@gcp-sa-pubsub.iam.gserviceaccount.com --role=roles/pubsub.subscriber
gcloud pubsub subscriptions create group9-ai4i-events-dlq-sub --topic=group9-ai4i-events-dlq
```

Send 20 test events. The script counts the rows before and after:

```bash
pip3 install --user -r streaming/requirements.txt
python3 streaming/publisher.py --count 20
```

## 5. Scheduled jobs

```bash
gcloud scheduler jobs create http group9-ai4i-generator-job --location=$REGION --schedule="*/10 * * * *" --time-zone="Europe/Berlin" --uri="$URL/generate?count=1" --http-method=POST --oidc-service-account-email=$INVOKER --oidc-token-audience=$URL
gcloud scheduler jobs create http group9-ai4i-daily-summary-job --location=$REGION --schedule="0 8 * * *" --time-zone="Europe/Berlin" --uri=$URL/summary --http-method=POST --oidc-service-account-email=$INVOKER --oidc-token-audience=$URL
```

## 6. Dashboard

The dashboard has its own identity that can only read. `--allow-unauthenticated` makes it public; leave it out to keep the dashboard private.

```bash
gcloud iam service-accounts create group9-ai4i-dashboard-sa
gcloud projects add-iam-policy-binding $GCP_PROJECT --member=serviceAccount:$DASHBOARD_SA --role=roles/bigquery.jobUser --condition=None
bq query --use_legacy_sql=false "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA ai4i_warehouse TO 'serviceAccount:$DASHBOARD_SA'"
gcloud run deploy group9-ai4i-dashboard --source dashboard --region $REGION --service-account $DASHBOARD_SA --allow-unauthenticated --max-instances 2 --memory 1Gi --session-affinity --timeout 3600 --set-env-vars GCP_PROJECT=$GCP_PROJECT
```

## 7. Stop the costs

```bash
gcloud scheduler jobs pause group9-ai4i-generator-job --location=$REGION
gcloud scheduler jobs pause group9-ai4i-daily-summary-job --location=$REGION
```

Cloud Run scales to zero by itself. What remains is a small amount of storage.
