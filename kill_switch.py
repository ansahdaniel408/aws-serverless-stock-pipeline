"""
Budget kill switch (AWS Lambda, Python 3.12+).

Subscribed to the "billing-alerts" SNS topic. When AWS Budgets reports that spending
hit 100% of the monthly budget, this disables the EventBridge rule that runs the
stock pipeline, so it stops running until you turn it back on.

Environment variables
  SCHEDULE_RULE_NAME   name of the EventBridge rule that triggers the pipeline Lambda

To turn the pipeline back on: EventBridge console > Rules > select the rule > Enable.
"""

import os

import boto3


def lambda_handler(event, context):
    rule_name = os.environ["SCHEDULE_RULE_NAME"]

    for record in event.get("Records", []):
        sns = record.get("Sns", {})
        print("Budget alert received:", sns.get("Subject"))
        print((sns.get("Message") or "")[:1000])

    boto3.client("events").disable_rule(Name=rule_name)
    print(f"Disabled EventBridge rule: {rule_name}")
    return {"disabled_rule": rule_name}
