"""AWS Lambda entrypoint for the FastAPI settlement API using Mangum."""

from mangum import Mangum

from app.main import app

handler = Mangum(app, lifespan="on")
