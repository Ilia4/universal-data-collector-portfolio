
import argparse
import json
import os

import requests


def main():
    parser = argparse.ArgumentParser(
        description="Universal AI Data Collector CLI"
    )

    commands = parser.add_subparsers(
        dest="command",
        required=True
    )

    # Запуск исследования
    research = commands.add_parser(
        "research",
        help="Запустить фоновое исследование"
    )

    research.add_argument("query")
    research.add_argument(
        "--limit",
        type=int,
        choices=range(1, 6),
        default=3
    )

    # Проверка исследования
    status = commands.add_parser(
        "status",
        help="Получить статус исследования"
    )

    status.add_argument("research_id")

    records = commands.add_parser(
        "records",
        help="Получить извлечённые объекты исследования"
    )

    records.add_argument("research_id")

    save_record = commands.add_parser(
        "save-record",
        help="Сохранить извлечённый объект исследования"
    )

    save_record.add_argument("research_id")
    save_record.add_argument("record_type")
    save_record.add_argument("source_url")

    save_record.add_argument(
        "--data-file",
        required=True,
        help="Путь к JSON-файлу с полями объекта"
    )

    read = commands.add_parser(
        "read",
        help="Прочитать веб-страницу"
    )

    read.add_argument("url")

    search = commands.add_parser(
        "search",
        help="Поиск информации в интернете"
    )

    search.add_argument("query")

    search.add_argument(
        "--limit",
        type=int,
        choices=range(1, 21),
        default=5
    )

    collect = commands.add_parser(
        "collect",
        help="Найти и прочитать несколько веб-страниц"
    )

    collect.add_argument("query")
    collect.add_argument(
        "--limit",
        type=int,
        choices=range(1, 6),
        default=3
    )

    args = parser.parse_args()

    api_key = os.getenv("UDC_API_KEY")

    if not api_key:
        parser.error("Не задан UDC_API_KEY")

    api_url = os.getenv(
        "UDC_API_URL",
        "http://127.0.0.1:8000"
    ).rstrip("/")

    headers = {
        "X-UDC-API-Key": api_key
    }

    try:
        if args.command == "research":
            response = requests.post(
                f"{api_url}/research",
                json={
                    "query": args.query,
                    "limit": args.limit
                },
                headers=headers,
                timeout=20
            )

        elif args.command == "status":
            response = requests.get(
                f"{api_url}/research/{args.research_id}",
                headers=headers,
                timeout=20
            )

        elif args.command == "records":
            response = requests.get(
                f"{api_url}/research/{args.research_id}/records",
                headers=headers,
                timeout=20
            )

        elif args.command == "save-record":
            try:
                with open(
                    args.data_file,
                    "r",
                    encoding="utf-8-sig"
                ) as file:
                    data = json.load(file)

            except (OSError, json.JSONDecodeError) as error:
                parser.error(
                    f"Не удалось прочитать JSON-файл: {error}"
                )

            if not isinstance(data, dict) or not data:
                parser.error(
                    "JSON должен содержать непустой объект"
                )

            response = requests.post(
                f"{api_url}/research/{args.research_id}/records",
                json={
                    "record_type": args.record_type,
                    "data": data,
                    "source_url": args.source_url
                },
                headers=headers,
                timeout=20
            )


        elif args.command == "read":
            response = requests.get(
                f"{api_url}/read",
                params={"url": args.url},
                headers=headers,
                timeout=30
            )

        elif args.command == "search":
            response = requests.get(
                f"{api_url}/search",
                params={
                    "q": args.query,
                    "limit": args.limit
                },
                headers=headers,
                timeout=30
            )

        elif args.command == "collect":
            response = requests.get(
                f"{api_url}/collect",
                params={
                    "q": args.query,
                    "limit": args.limit
                },
                headers=headers,
                timeout=90
            )

        response.raise_for_status()

        print(json.dumps(
            response.json(),
            ensure_ascii=False,
            indent=2
        ))

    except requests.RequestException as error:
        print(f"Ошибка UDC: {error}")
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
