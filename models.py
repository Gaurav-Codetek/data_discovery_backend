from pydantic import BaseModel
from typing import Optional

class QueryRequest(BaseModel):
    question: str
    session_id: Optional[str] = None

