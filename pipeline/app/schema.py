from datetime import datetime

from pydantic import BaseModel, ConfigDict


class CampaignPostRecord(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    post_type: str
    category: int
    paid: bool
    impressions: int
    reach: int
    engaged_users: int
    total_interactions: int
    updated_at: datetime
