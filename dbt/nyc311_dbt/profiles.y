  outputs:
    dev:
      dataset: nyc311_dbt
      job_execution_timeout_seconds: 300
      job_retries: 1
      location: US
      method: oauth
      priority: interactive
      project: civic-311-data-platform
      threads: 4
      type: bigquery
  target: dev


