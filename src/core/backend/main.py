import os
import asyncio
from fastapi import FastAPI, Depends, Header, HTTPException, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from jose import JWTError, jwt
from passlib.context import CryptContext
from datetime import datetime, timedelta
from typing import List, Optional
from uuid import uuid4
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.orm import Session
from loguru import logger
from contracts.base_model import Base
from contracts.events import Event, User, EventCreate, EventResponse
from contracts.internal import HealthResponse, PipelineEventIn
from core.backend.database import engine
from core.async_lib.outbox.publisher import OutboxPublisher
from core.async_lib.processor.main import EventProcessor
# services defined in events_service.py
from core.backend.events_service import (
    list_events as list_events_service,
    get_event as get_event_service,
    create_event as create_event_service,
)

INTERNAL_TOKEN = os.getenv("INTERNAL_TOKEN", "")
# Database URL, JWT secret key, algorithm, and token expiry
SECRET_KEY = os.getenv("SECRET_KEY", "supersecretkey")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 30

# Initialize FastAPI
app = FastAPI()
outbox_publisher: OutboxPublisher | None = None
outbox_task: asyncio.Task | None = None


@app.on_event("startup")
async def start_outbox_publisher() -> None:
    global outbox_publisher, outbox_task
    outbox_publisher = OutboxPublisher(EventProcessor().handle)
    outbox_task = asyncio.create_task(outbox_publisher.run_forever())


@app.on_event("shutdown")
async def stop_outbox_publisher() -> None:
    if outbox_publisher is None or outbox_task is None:
        return
    outbox_publisher.stop()
    await outbox_task


@app.get("/health", response_model=HealthResponse)
def health() -> dict[str, str]:
    """Return process health without contacting PostgreSQL."""
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict[str, str]:
    """Report whether the backend can establish a database connection."""
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except Exception as exc:
        logger.bind(pipeline_stage="readiness").warning("Database is not ready: {}", exc)
        raise HTTPException(status_code=503, detail="Database is not ready") from exc
    return {"status": "ok"}


def require_internal_token(
    x_internal_token: str | None = Header(default=None),
) -> None:
    """Authorize calls from trusted pipeline components using a shared secret."""
    if not INTERNAL_TOKEN or x_internal_token != INTERNAL_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid internal token")

def get_db():
    # Dependency: returns a database session and closes it automatically.
    with Session(engine) as session:
        yield session

# Password hashing
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
# OAuth2 scheme
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="token")

def verify_password(plain_password: str, hashed_password: str) -> bool:
    # Verify that the provided password matches the hashed password.
    return pwd_context.verify(plain_password, hashed_password)

def get_user_by_username(db: Session, username: str) -> Optional[User]:
    # Fetch a user from the database by username.
    stmt = select(User).where(User.username == username)
    return db.execute(stmt).scalars().first()

def authenticate_user(db: Session, username: str, password: str) -> Optional[User]:
    # Authenticate a user by username and password.
    user = get_user_by_username(db, username)
    if not user:
        return None
    if not verify_password(password, user.hashed_password):
        return None
    return user

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    # Create a JWT token with an optional expiration.
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(minutes=15))
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)

async def get_current_user(token: str = Depends(oauth2_scheme), db: Session = Depends(get_db)) -> User:
    # Dependency that returns the currently authenticated user from a JWT token.
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
        user = get_user_by_username(db, username)
        if user is None:
            raise credentials_exception
        return user
    except JWTError:
        raise credentials_exception

@app.post("/token")
async def login(form_data: OAuth2PasswordRequestForm = Depends(), db: Session = Depends(get_db)):
    # Authenticate a user and return a JWT token.
    # Request: form data with username and password
    # Response: access_token and token_type
    user = authenticate_user(db, form_data.username, form_data.password)
    if not user:
        raise HTTPException(status_code=400, detail="Incorrect username or password")

    access_token = create_access_token(
        data={"sub": user.username},
        expires_delta=timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES),
    )
    return {"access_token": access_token, "token_type": "bearer"}

@app.get("/v1/events", response_model=List[EventResponse])
def list_events(db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    events = list_events_service(db)
    return events

@app.get("/v1/events/{event_id}", response_model=EventResponse)
def get_event(event_id: str, db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    event = get_event_service(db, event_id)
    if not event:
        raise HTTPException(status_code=404, detail="Event not found")
    return event

@app.post("/v1/events", response_model=EventResponse)
def create_event(payload: EventCreate, db: Session = Depends(get_db), current_user: User = Depends(get_current_user)):
    event = create_event_service(db, payload)
    return event

@app.post("/internal/pipeline/events", dependencies=[Depends(require_internal_token)])
def ingest_pipeline_event(payload: PipelineEventIn, db: Session = Depends(get_db)):
    # Internal endpoint used by async pipeline components to persist events.
    # It maps a minimal event structure into the richer Event model expected
    # by the main database schema.

    now_ms = int(datetime.utcnow().timestamp() * 1000)

    event_id = payload.id or payload.payload.get("id") or str(uuid4())
    app_name = payload.app_name or payload.payload.get("app_name") or "unknown-app"

    event = Event(
        id=event_id,
        severity=payload.severity or payload.payload.get("severity", "info"),
        stack=payload.payload.get("stack"),
        type=payload.type,
        timestamp=payload.timestamp or payload.payload.get("timestamp", now_ms),
        received_at=now_ms,
        resource=payload.resource or payload.payload.get("resource"),
        referrer=payload.referrer or payload.payload.get("referrer"),
        app_name=app_name,
        app_version=payload.payload.get("app_version"),
        app_stage=payload.payload.get("app_stage"),
        tags=payload.payload.get("tags"),
        endpoint_id=payload.payload.get("endpoint_id", "unknown-endpoint"),
        endpoint_language=payload.payload.get("endpoint_language"),
        endpoint_platform=payload.payload.get("endpoint_platform"),
        endpoint_os=payload.payload.get("endpoint_os"),
        endpoint_os_version=payload.payload.get("endpoint_os_version"),
        endpoint_runtime=payload.payload.get("endpoint_runtime"),
        endpoint_runtime_version=payload.payload.get("endpoint_runtime_version"),
        endpoint_country=payload.payload.get("endpoint_country"),
        endpoint_user_agent=payload.payload.get("endpoint_user_agent"),
        endpoint_device_type=payload.payload.get("endpoint_device_type"),
    )

    existing_event = db.get(Event, event_id)
    if existing_event is not None:
        logger.bind(event_id=event_id, app_name=app_name, pipeline_stage="ingestion").info(
            "Duplicate event ignored"
        )
        return existing_event

    db.add(event)
    db.commit()
    db.refresh(event)

    return event



