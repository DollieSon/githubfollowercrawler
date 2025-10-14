use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};

#[derive(Debug,Serialize,Deserialize)]
pub struct ConnectionUser{
    pub uid: u32,
    pub username : String,
    pub following : Vec<ConnectionUser>,
    pub followers : Vec<ConnectionUser>,
    pub last_updated : DateTime<Utc>
}

#[derive(Debug,Serialize,Deserialize)]
pub struct ExpectedResponse{
    pub login:String, //Username
    pub id:u32, //UID
    #[serde(rename = "type")]
    pub utype:String, // OrgType
}