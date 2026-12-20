from extract import extract
from storage import upload_to_s3


def main():
    json_content = extract()
    s3_key = upload_to_s3(json_content)

    print(f"Extracted {len(json_content)} bytes")
    print(f"Content saved in {s3_key}")

    return s3_key


def lambda_handler(event, context):
    s3_key = main()
    return {"statusCode": 200, "s3_key": s3_key}


if __name__ == "__main__":
    main()
