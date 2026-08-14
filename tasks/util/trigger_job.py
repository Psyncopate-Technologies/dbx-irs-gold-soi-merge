import argparse

from databricks.sdk import WorkspaceClient

parser = argparse.ArgumentParser()
parser.add_argument("--job-id", required=True, type=int)
args = parser.parse_args()

w = WorkspaceClient()
run = w.jobs.run_now(job_id=args.job_id)
print(f"Triggered job {args.job_id}, run_id={run.run_id}")
