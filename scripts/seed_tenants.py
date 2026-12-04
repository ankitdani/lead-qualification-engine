import asyncio
import hashlib

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings

DEMO_TENANTS = [
    {"slug": "tenant-a", "name": "Tenant A", "webhook_secret": "secret-a", "api_key": "key-a"},
    {"slug": "tenant-b", "name": "Tenant B", "webhook_secret": "secret-b", "api_key": "key-b"},
]


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


async def main():
    engine = create_async_engine(settings.MIGRATIONS_DATABASE_URL)
    async with engine.begin() as conn:
        for t in DEMO_TENANTS:
            await conn.execute(
                text(
                    "INSERT INTO tenants (id, slug, name, webhook_secret, api_key_hash) "
                    "VALUES (gen_random_uuid(), :slug, :name, :webhook_secret, :api_key_hash) "
                    "ON CONFLICT (slug) DO UPDATE SET api_key_hash = EXCLUDED.api_key_hash"
                ),
                {
                    "slug": t["slug"],
                    "name": t["name"],
                    "webhook_secret": t["webhook_secret"],
                    "api_key_hash": hash_api_key(t["api_key"]),
                },
            )
        rows = await conn.execute(text("SELECT slug, id FROM tenants ORDER BY slug"))
        for slug, tenant_id in rows:
            print(f"{slug}: {tenant_id}")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
