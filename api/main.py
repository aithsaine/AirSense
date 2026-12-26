
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request

from api.model_loader import load_production_model
from api.prediction import make_prediction
from api.schemas import PredictionInput, PredictionOutput


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Charger le modèle une seule fois au démarrage
    model, metadata = load_production_model()

    app.state.model = model
    app.state.model_metadata = metadata

    logger.info("AirSense API started with model: %s", metadata)

    yield

    logger.info("AirSense API shutting down.")


app = FastAPI(
    title="AirSense Prediction API",
    description="Air quality forecasting API powered by MLflow.",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/")
def root():
    return {
        "message": "Welcome to AirSense Prediction API",
        "docs": "/docs"
    }


@app.get("/health")
def health(request: Request):
    model_loaded = hasattr(request.app.state, "model")

    return {
        "status": "healthy" if model_loaded else "unavailable",
        "model_loaded": model_loaded
    }


@app.get("/model/info")
def model_info(request: Request):
    if not hasattr(request.app.state, "model_metadata"):
        raise HTTPException(
            status_code=503,
            detail="Model is not loaded."
        )

    return request.app.state.model_metadata


@app.post("/predict", response_model=PredictionOutput)
def predict(data: PredictionInput, request: Request):
    if not hasattr(request.app.state, "model"):
        raise HTTPException(
            status_code=503,
            detail="Model is not available."
        )

    try:
        return make_prediction(
            model=request.app.state.model,
            data=data,
            metadata=request.app.state.model_metadata
        )

    except Exception:
        logger.exception("Prediction failed")

        raise HTTPException(
            status_code=500,
            detail="Prediction failed. Check API logs."
        )
