import os
import time
import threading
from typing import Dict, List, Optional, TypedDict


MAX_CHAT_HISTORY = max(1, int(os.getenv("MAX_CHAT_HISTORY", "5")))
SESSION_TTL_SECS = max(60, int(os.getenv("SESSION_TTL_SECS", "3600")))


class SessionData(TypedDict, total=False):
    chat_history: List[dict]
    created_at: float
    last_accessed_at: float


# In-memory (single-process) store
SESSION_STORE: Dict[str, SessionData] = {}
_STORE_LOCK = threading.RLock()


def _trim_history(history: List[dict]) -> None:
    if len(history) > MAX_CHAT_HISTORY:
        del history[:-MAX_CHAT_HISTORY]


def _prune_expired_sessions_locked(now: float) -> None:
    expired_ids = [
        session_id
        for session_id, session in SESSION_STORE.items()
        if now - float(session.get("last_accessed_at") or session.get("created_at") or now) > SESSION_TTL_SECS
    ]
    for session_id in expired_ids:
        SESSION_STORE.pop(session_id, None)


def create_session(session_id: str) -> SessionData:
    with _STORE_LOCK:
        now = time.time()
        _prune_expired_sessions_locked(now)

        session = SESSION_STORE.get(session_id)
        if not session:
            session = {
                "chat_history": [],
                "created_at": now,
                "last_accessed_at": now,
            }
            SESSION_STORE[session_id] = session
            return session

        session.setdefault("chat_history", [])
        session.setdefault("created_at", now)
        _trim_history(session["chat_history"])
        session["last_accessed_at"] = now
        return session


def get_session(session_id: str) -> Optional[SessionData]:
    with _STORE_LOCK:
        now = time.time()
        _prune_expired_sessions_locked(now)

        session = SESSION_STORE.get(session_id)
        if not session:
            return None

        session.setdefault("chat_history", [])
        _trim_history(session["chat_history"])
        session["last_accessed_at"] = now
        return session


def get_or_create_session(session_id: str) -> SessionData:
    with _STORE_LOCK:
        now = time.time()
        _prune_expired_sessions_locked(now)

        session = SESSION_STORE.get(session_id)
        if not session:
            session = {
                "chat_history": [],
                "created_at": now,
                "last_accessed_at": now,
            }
            SESSION_STORE[session_id] = session
            return session

        session.setdefault("chat_history", [])
        _trim_history(session["chat_history"])
        session["last_accessed_at"] = now
        return session


def append_history(session_id: str, user_text: str, assistant_text: str = "") -> None:
    with _STORE_LOCK:
        now = time.time()
        _prune_expired_sessions_locked(now)

        session = SESSION_STORE.get(session_id)
        if not session:
            session = {
                "chat_history": [],
                "created_at": now,
                "last_accessed_at": now,
            }
            SESSION_STORE[session_id] = session

        session.setdefault("chat_history", [])
        session["chat_history"].append({"user": user_text, "assistant": assistant_text})
        _trim_history(session["chat_history"])
        session["last_accessed_at"] = now
