/// ________________________
/// |     OLD VERSION      |
/// ________________________
use std::env;
use chrono::Utc;
use dotenvy::dotenv;
use futures::future::join_all;
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions}};
use serde::{Deserialize, Serialize};
use crate::ExLib::model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem};

const DATABASE:&str = "github_linked_db";
const CLC_QUEUE:&str = "Queue";
const CLC_MAIN:&str = "Recorded";

pub async fn upsert_queue(client:&Client,queue: Vec<QueueItem>){
    let col: Collection<QueueItem> = client.database(DATABASE).collection(CLC_QUEUE);
    
    let fut = queue.iter().map(|item| async {
        let filter = doc! {"id":item.id};
        let doc = to_document(item).expect("Erorr on serialization");
        let update = doc! {"$setOnInsert": doc};
        let opts = UpdateOptions::builder().upsert(true).build();
        col.update_one(filter,update).with_options(opts).await.unwrap()
    });
    let result = join_all(fut).await;
}

pub async fn get_topQueue(client:&Client)-> Result<Option<QueueItem>, mongodb::error::Error>{
    let col: Collection<QueueItem> = client.database(DATABASE).collection(CLC_QUEUE);
    let options = FindOneAndDeleteOptions::builder()
    .sort(doc!{"_id": 1 })
    .build();
    let res = col.find_one_and_delete(doc! {}).with_options(options).await;
    return res;
}

pub async fn insert_Connection(client:&Client,user:&ConnectionUser){
    if(is_recorded(client, &user.uid).await){
        println!("{} is already recorded",user.username);
        return;
    }
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_MAIN);
    let res = col.insert_one(user).await.expect("Err, Shit");
}

pub async fn is_recorded(client:&Client,uid:&u32)->bool{
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_MAIN);
    let res = col.find_one(doc! {
        "uid":uid
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}
pub async fn is_queued(client:&Client,uid:&u32)->bool{
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_QUEUE);
    let res = col.find_one(doc! {
        "uid":uid
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}

pub async fn  get_user(username:&String,token:&String)->ExpectedResponse{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}",username);
    println!("{line}");
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .bearer_auth(token)
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: ExpectedResponse = resp.json().await.unwrap();
    return users;
}
// followers , following
pub async fn get_follow(username:&str,token:&String)->(Vec<QueueItem>,Vec<QueueItem>){
    let res = github_fetch(username, "followers",token).await;
    let followers:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone(),
            utype: x.utype.clone()
        }
    }).collect();

    let res = github_fetch(username, "following",token).await;
    let following:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone(),
            utype: x.utype.clone()
        }
    }).collect();


    return (followers,following);
}
// TO ADD: Pagination Handling
// Linker = "followers"/"following"
pub async fn github_fetch(username:&str,linker:&str,token:&String)-> Vec<ExpectedResponse>{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}/{}",username,linker);
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .bearer_auth(token)
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: Vec<ExpectedResponse> = resp.json().await.unwrap();
    let res:Vec<ExpectedResponse> = users.into_iter()
    .filter(|x| !x.utype.contains("Organization"))
    .collect();
    return res;
}