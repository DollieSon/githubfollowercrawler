use std::env;

use dotenvy::dotenv;
use futures::TryStreamExt;
use mongodb::{Collection, bson::{doc}};

use crate::ExLib::model::{ConnectionUser, QueueItem};

// gets all ids of records in db
const DATABASE:&str = "github_linked_db";
const CLC_QUEUE:&str = "Queue";
const CLC_MAIN:&str = "Record";

pub async fn get_all_records() -> Vec<u32>{
    dotenv().ok();
    let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    let client = mongodb::Client::with_uri_str(mongo_uri).await.unwrap();

    let col:Collection<ConnectionUser> = client
    .database(DATABASE)
    .collection(CLC_MAIN);
    let mut holder = Vec::new();
    let mut c = col.find(
        doc! {}
    ).await.unwrap();
    while let Some(val) =  c.try_next().await.unwrap(){
        // println!("{} {}",val.username,val.id);
        holder.push(val.uid);
    }
    return holder;
}
// gets all ids in queue in db
pub async fn get_all_queue() -> Vec<u32> {
    dotenv().ok();
    let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    let client = mongodb::Client::with_uri_str(mongo_uri).await.unwrap();

    let col:Collection<QueueItem> = client
    .database(DATABASE)
    .collection(CLC_QUEUE);
    let mut holder = Vec::new();
    let mut c = col.find(
        doc! {}
    ).await.unwrap();
    while let Some(val) =  c.try_next().await.unwrap(){
        // println!("{} {}",val.username,val.id);
        holder.push(val.id);
    }
    return holder;
}
