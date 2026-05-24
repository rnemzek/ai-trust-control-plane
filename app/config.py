# Environment variables (Supabase URL, API Keys)
"""Application configuration parsed from the environment via Pydantic Settings."""

from functools import lru_cache

from pydantic import Field, PostgresDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Strongly-typed application settings sourced from environment variables.

    Connection parameters target a Supabase-hosted Postgres instance. Either a
    full ``DATABASE_URL`` may be supplied, or the discrete components below from
    which a DSN is assembled.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    app_name: str = "AI Trust Control Plane"
    environment: str = Field(default="development")
    debug: bool = Field(default=False)

    # Supabase
    supabase_url: str | None = Field(default=None)
    supabase_key: str | None = Field(default=None)

    # Postgres connection components
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432)
    postgres_user: str = Field(default="postgres")
    postgres_password: str = Field(default="")
    postgres_db: str = Field(default="postgres")

    # Optional fully-formed DSN; takes precedence when provided.
    database_url: PostgresDsn | None = Field(default=None)

    @property
    def dsn(self) -> str:
        """Return a usable async Postgres DSN.

        Prefers an explicit ``database_url`` when present, otherwise builds one
        from the discrete connection components.
        """
        if self.database_url is not None:
            return str(self.database_url)
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    """Return a cached singleton of the application settings."""
    return Settings()


settings = get_settings()
