use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

#[derive(Debug,Serialize,Deserialize)]
pub struct ConnectionUnit{
    pub name: String,
    pub last_updated: DateTime<Utc>,
}