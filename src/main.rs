use std::env;

use chrono::Utc;
use dotenvy::dotenv;
use futures::future::join_all;
use mongodb::{Client, Collection, bson::{doc, to_document}, options::{FindOneAndDeleteOptions, UpdateOptions}};
use serde::{Deserialize, Serialize};

use crate::ExLib::model::{ConnectionUnit, ConnectionUser, ExpectedResponse, QueueItem};

pub mod ExLib;

const DATABASE:&str = "github_linked_db";
const CLC_QUEUE:&str = "Queue";
const CLC_MAIN:&str = "Recorded";

#[derive(Serialize,Deserialize,Debug)]
struct Person{
    name: String,
    age: i32,
    is_dead: bool
}

#[tokio::main]
async fn main() {
    // println!("Hello, world!");
    dotenv().ok();
    let mongo_uri = env::var("MONGO_URI").expect("MONGO URI NOT FOOUND");
    let client = mongodb::Client::with_uri_str(mongo_uri).await.unwrap();
    // get starting node (Assume its not in collection)
    let username = "DollieSon".to_string();
    let info = get_user(&username).await;
    println!("Getting Account Info");
    let mut res = ConnectionUser{
        uid: info.id,
        username:info.login,
        followers:Vec::new(), // temp
        following:Vec::new(), // temp
        last_updated:Utc::now()
    };
    println!("Getting Acc Followers/ing");
    let follow = get_follow(&res.username).await;
    res.followers = follow.0.iter().map(|x|{
        ConnectionUnit{
            id:x.id
        }
    }).collect();
    res.following = follow.1.iter().map(|x|{
        ConnectionUnit{
            id:x.id
        }
    }).collect();
    println!("Parsed Github API");
    insert_Connection(&client, &res).await;
    println!("Sending Followers/ing");
    //check if they already exist in database
    upsert_queue(&client, follow.0).await;
    upsert_queue(&client, follow.1).await;
    let topmost = get_topQueue(&client).await;
    if let Ok(x) = topmost{
        let something = x.unwrap();
        println!("{}",something.id);
    }
}

async fn upsert_queue(client:&Client,queue: Vec<QueueItem>){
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

async fn get_topQueue(client:&Client)-> Result<Option<QueueItem>, mongodb::error::Error>{
    let col: Collection<QueueItem> = client.database(DATABASE).collection(CLC_QUEUE);
    let options = FindOneAndDeleteOptions::builder()
    .sort(doc!{"_id": 1 })
    .build();
    let res = col.find_one_and_delete(doc! {}).with_options(options).await;
    return res;
}

async fn insert_Connection(client:&Client,user:&ConnectionUser){
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_MAIN);
    let res = col.insert_one(user).await.expect("Err, Shit");
}

async fn is_recorded(client:&Client,uid:&u32)->bool{
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_MAIN);
    let res = col.find_one(doc! {
        "uid":uid
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}
async fn is_queued(client:&Client,uid:&u32)->bool{
    let col:Collection<ConnectionUser> = client.database(DATABASE).collection(CLC_QUEUE);
    let res = col.find_one(doc! {
        "uid":uid
    }).await.unwrap();
    if let Some(_) = res{
        return true;
    }
    return false;
}

async fn  get_user(username:&String)->ExpectedResponse{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}",username);
    println!("{line}");
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: ExpectedResponse = resp.json().await.unwrap();
    return users;
}
// followers , following
async fn get_follow(username:&str)->(Vec<QueueItem>,Vec<QueueItem>){
    let res = github_fetch(username, "followers").await;
    let followers:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone()
        }
    }).collect();

    let res = github_fetch(username, "following").await;
    let following:Vec<QueueItem> = res.iter().map(|x|{
        QueueItem{
            id: x.id,
            username: x.login.clone()
        }
    }).collect();


    return (followers,following);
}
// TO ADD: Pagination Handling
// Linker = "followers"/"following"
async fn github_fetch(username:&str,linker:&str)-> Vec<ExpectedResponse>{
    let client = reqwest::Client::builder()
    .timeout(std::time::Duration::from_secs(10))
    .build()
    .expect("error on building shit");
    let line = format!("https://api.github.com/users/{}/{}",username,linker);
    let resp = client
    .request(reqwest::Method::GET, line)
    .header("User-Agent", "DollieSon")
    .send().await
    .expect("Erorr on Sending");

    if !resp.status().is_success(){
        println!("response error");
    }
    let users: Vec<ExpectedResponse> = resp.json().await.unwrap();
    let res:Vec<ExpectedResponse> = users.into_iter()
    .filter(|x| x.utype != "Organization")
    .collect();
    return res;
}