from extract import extract


def main():
    csv_content = extract()
    print(f"Extracted {len(csv_content)} bytes")


if __name__ == "__main__":
    main()