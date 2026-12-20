import os


class Settings:
    database_url: str = os.getenv("DATABASE_URL", "sqlite:///./dead_letter.db")
    api_key: str = os.getenv("API_KEY", "dev-key-change-me")


settings = Settings()
