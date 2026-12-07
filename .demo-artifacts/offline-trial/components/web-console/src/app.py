"""web-console application (version 2, health endpoint)."""


def health() -> dict[str, str]:
    return {"status": "ok", "version": "2"}


def main() -> str:
    return "web-console v2"


if __name__ == "__main__":
    print(main())
