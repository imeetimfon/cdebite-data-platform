"""Inspect PostgreSQL credential structure without exposing secrets."""

import json

import boto3

AWS_PROFILE = "cde-source"
AWS_REGION = "eu-central-1"

PARAMETER_NAME = "/production/supabase/database/credentials"


def main():
    session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    ssm = session.client("ssm")

    response = ssm.get_parameter(
        Name=PARAMETER_NAME,
        WithDecryption=True,
    )

    parameter = response["Parameter"]

    print("SSM connectivity: PASS")
    print(f"Parameter name: {parameter['Name']}")
    print(f"Parameter type: {parameter['Type']}")
    print(f"Parameter version: {parameter['Version']}")

    try:
        credentials = json.loads(parameter["Value"])
    except json.JSONDecodeError:
        print("Credential format: Non-JSON")
        return

    if isinstance(credentials, dict):
        print("Credential format: JSON object")
        print("\nAvailable configuration fields:")

        for field in credentials:
            print(f"  - {field}")
    else:
        print("Credential format: Other JSON structure")


if __name__ == "__main__":
    main()