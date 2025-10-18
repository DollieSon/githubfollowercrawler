use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

#[derive(Debug,Serialize,Deserialize)]
pub struct ConnectionUser{
    pub uid: u32,
    pub username : String,
    pub following : Vec<ConnectionUnit>,
    pub followers : Vec<ConnectionUnit>,
    pub last_updated : DateTime<Utc>,
    #[serde(rename = "type")]
    pub utype:String, // OrgType
}

#[derive(Debug,Serialize,Deserialize)]
pub struct ExpectedResponse{
    pub login:String, //Username
    pub id:u32, //UID
    #[serde(rename = "type")]
    pub utype:String, // OrgType
}

#[derive(Debug,Serialize,Deserialize)]
pub struct ConnectionUnit{
    pub id: u32,
}

#[derive(Debug,Serialize,Deserialize)]
pub struct QueueItem{
    pub id:u32,
    pub username:String,
    pub utype:String,
}