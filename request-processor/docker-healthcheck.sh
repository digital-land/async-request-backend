# Checks health by checking worker process is running along with connectivity checks of SQS and Postgres

# Check Celery process is running
pgrep celery > /dev/null 2> /dev/null
exit_code=$?

# Check the queue with the worker's boto3 to avoid installing the AWS CLI and its Debian dependencies.
if [ -n "${AWS_REGION:-}" ]; then
  export AWS_DEFAULT_REGION="$AWS_REGION"
fi
if python -c 'import boto3; boto3.client("sqs").get_queue_url(QueueName="celery")' > /dev/null 2> /dev/null
then
  sqs_status="HEALTHY"
else
  sqs_status="UNHEALTHY";
  exit_code=1;
fi

# Check Postgres DB is ready
if pg_isready -d "$DATABASE_URL" > /dev/null 2> /dev/null
then
  pg_status="HEALTHY"
else
  pg_status="UNHEALTHY";
  exit_code=1;
fi

# Provide JSON output
jq ".version=\"$GIT_COMMIT\" | (.dependencies[] | select(.name==\"request-db\")).status=\"$pg_status\" | (.dependencies[] | select(.name==\"sqs\")).status=\"$sqs_status\"" healthcheck-output-template.json

exit $exit_code

# Note use of  > /dev/null 2> /dev/null which suppresses stout and stderr
