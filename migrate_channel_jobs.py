from __future__ import annotations

from channel_jobs import migrate_channel_jobs_database


def main() -> None:
    result = migrate_channel_jobs_database()
    print(f"Channel-job schema version: {result.schema_version}")
    print(f"Migration applied: {'yes' if result.version_applied else 'no'}")
    print(f"Legacy jobs imported: {result.jobs_imported}")
    if result.backup_path is not None:
        print(f"Pre-migration backup: {result.backup_path}")


if __name__ == "__main__":
    main()
