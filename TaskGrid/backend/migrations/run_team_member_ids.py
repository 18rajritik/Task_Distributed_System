"""Run the team member ID migration against the configured database."""

import argparse

from ..config import get_settings
from ..database import create_client
from .team_member_ids import migrate


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    settings = get_settings()
    with create_client(settings) as client:
        result = migrate(client[settings.mongo_db_name], dry_run=args.dry_run)
    print(result)


if __name__ == "__main__":
    main()
