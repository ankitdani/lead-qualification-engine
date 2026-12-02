import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from app.config import settings

DEMO_TENANTS = [
    {"slug": "tenant-a", "name": "Tenant A", "webhook_secret": "secret-a"},
    {"slug": "tenant-b", "name": "Tenant B", "webhook_secret": "secret-b"}
]

async def main():
    engine = create_async_engine(settings.MIGRATIONS_DATABASE_URL)
    async with engine.begin() as conn:
        for tenant in DEMO_TENANTS:
            await conn.execute(
                text(
                    "INSERT INTO tenants (id, slug, name, webhook_secret) "
                    "VALUES (gen_random_uuid(), :slug, :name, :webhook_secret) "
                    "ON CONFLICT (slug) DO NOTHING"
                ), tenant,
            )
        rows = await conn.execute(text(
            "SELECT slug, id FROM tenants ORDER BY slug"
        ))
        for slug, tenant_id in rows:
            print(f"{slug}: {tenant_id}")
    await engine.dispose()

if __name__ == "__main__":
    asyncio.run(main())